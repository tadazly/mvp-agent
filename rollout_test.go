package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func lifecycle(kind, turn string) string {
	b, _ := json.Marshal(fields{"type": "event_msg", "payload": fields{"type": kind, "turn_id": turn}})
	return string(b) + "\n"
}

func TestRecoveryRequiresAnOrderedPairAndRespectsTheOriginalEnd(t *testing.T) {
	old, next := uuid(), uuid()
	start := lifecycle("task_started", old)
	newStart, newEnd := lifecycle("task_started", next), lifecycle("task_complete", next)
	for _, tc := range []struct{ name, records, want string }{
		{"older", newStart + newEnd + start, "inProgress"},
		{"no original", newStart + newEnd, "inProgress"},
		{"no new start", start + newEnd, "inProgress"},
		{"wrong ID", start + newStart + lifecycle("task_complete", uuid()), "inProgress"},
		{"invalid ID", start + lifecycle("task_started", "") + lifecycle("task_complete", ""), "inProgress"},
		{"wrong type", start + newStart + strings.Replace(newEnd, "event_msg", "response_item", 1), "inProgress"},
		{"nested turn", start + strings.ReplaceAll(newStart+newEnd, `"turn_id":`, `"root_turn_id":"`+old+`","turn_id":`), "inProgress"},
		{"aborted successor", start + newStart + lifecycle("turn_aborted", next), "inProgress"},
		{"partial late stop", start + newStart + newEnd + lifecycle("turn_aborted", old)[:16], "inProgress"},
		{"late stop", start + newStart + newEnd + lifecycle("turn_aborted", old), "interrupted"},
		{"late completion", start + newStart + newEnd + lifecycle("task_complete", old), "completed"},
		{"restored original", start + newStart + newEnd + start, "inProgress"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rolloutCursor{turn: old, path: filepath.Join(t.TempDir(), "events")}
			must(t, os.WriteFile(c.path, []byte(tc.records), 0600))
			got, err := c.readEnd()
			must(t, err)
			if got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestReplacementRolloutDoesNotInheritStartEvidence(t *testing.T) {
	old, next := uuid(), uuid()
	c := rolloutCursor{turn: old, path: filepath.Join(t.TempDir(), "events")}
	must(t, os.WriteFile(c.path, []byte(lifecycle("task_started", old)), 0600))
	_, err := c.readEnd()
	must(t, err)
	must(t, os.Rename(c.path, c.path+".old"))
	must(t, os.WriteFile(c.path, []byte(lifecycle("task_started", uuid())+lifecycle("task_started", next)+lifecycle("task_complete", next)), 0600))
	got, err := c.readEnd()
	must(t, err)
	if got != "inProgress" || c.started {
		t.Fatal("combined lifecycle records from two different files")
	}
}

func queueWire(t *testing.T, handle func(string, fields) fields) *wire {
	t.Helper()
	req, input := io.Pipe()
	out, reply := io.Pipe()
	w := &wire{in: input, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
	go w.read(out)
	go func() {
		defer reply.Close()
		dec, enc := json.NewDecoder(req), json.NewEncoder(reply)
		for {
			var r struct {
				ID     int64
				Method string
				Params fields
			}
			if dec.Decode(&r) != nil || enc.Encode(fields{"id": r.ID, "result": handle(r.Method, r.Params)}) != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { input.Close(); <-w.done })
	return w
}

func TestAdmittedDesktopCrashReleasesBacklogExactlyOnce(t *testing.T) {
	for _, to := range []string{"dispatcher", "origin"} {
		t.Run(to, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			n := testNode(t)
			thread, id, other, old, next := uuid(), uuid(), uuid(), uuid(), uuid()
			path := filepath.Join(n.dir, "events")
			start := lifecycle("task_started", old)
			must(t, os.WriteFile(path, []byte(start), 0600))
			pending := make([]delivery, 22)
			for i := range pending {
				pending[i] = delivery{Thread: thread, Event: envelope{Task: id, ID: uuid(), To: to}}
			}
			pending[0].Attempted, pending[0].Admitted = true, true
			foreign := delivery{Thread: thread, Event: envelope{Task: other, ID: uuid(), To: to}}
			must(t, n.update(func(d *db) error {
				d.Host = hostConfig{Enabled: true, Dispatcher: thread}
				for _, k := range []string{id, other} {
					v := newTask(k, thread, "goal", "running")
					v.Sequence = 1
					if to == "origin" {
						d.Local[k] = v
					} else {
						d.Tasks[k] = assignment{Task: v}
					}
				}
				d.Pending = append(pending, foreign)
				return nil
			}))
			sent := 0
			w := queueWire(t, func(method string, p fields) fields {
				if p["threadId"] != thread {
					t.Errorf("wrong chat in %s", method)
				}
				switch method {
				case "thread/queue/list":
					return fields{"data": []fields{}}
				case "thread/turns/list":
					turn, status := old, "interrupted"
					if sent != 0 {
						turn, status = uuid(), "completed"
					}
					return fields{"data": []fields{{"id": turn, "status": status, "items": []fields{{"type": "userMessage", "clientId": pending[sent].Event.ID}}}}}
				case "thread/read":
					return fields{"thread": fields{"id": thread, "path": path, "status": fields{"type": "notLoaded"}}}
				case "thread/queue/add":
					if sent+1 >= len(pending) || p["clientUserMessageId"] != pending[sent+1].Event.ID {
						t.Error("replayed an old event or reordered the backlog")
					} else {
						sent++
					}
				default:
					t.Errorf("unexpected operation %s", method)
				}
				return fields{}
			})
			reload := func() {
				s, err := openStore(n.dir)
				must(t, err)
				n = &node{store: s, dir: n.dir, runtime: codexClient{current: w}}
			}
			deliverHead := func(want bool) {
				t.Helper()
				d, _ := n.view()
				heads := d.deliveryHeads()
				if len(heads) != 2 || heads[0].Event.Task != id || heads[1].Event.Task != other {
					t.Fatal("another task in the shared chat was blocked or lost")
				}
				done, err := n.deliver(ctx, heads[0])
				must(t, err)
				if done != want {
					t.Fatalf("got done=%v, want %v", done, want)
				}
			}
			reload() // Older persisted heads have no ObservedTurn.
			deliverHead(false)
			must(t, os.WriteFile(path, []byte(start+lifecycle("task_started", next)+lifecycle("task_complete", next)), 0600))
			// Exercise both cold and incremental reads.
			if to == "origin" {
				reload()
			}
			deliverHead(true)
			reload()
			for i := 1; i < len(pending); i++ {
				deliverHead(false)
				deliverHead(true)
			}
			d, _ := n.view()
			v, untouched := d.Local[id], d.Local[other]
			if to == "dispatcher" {
				v, untouched = d.Tasks[id].Task, d.Tasks[other].Task
			}
			if v.State != "running" || v.NotificationsPaused || v.Sequence != 1 || v.LastQueueRecovery == nil ||
				v.LastQueueRecovery.Turn != old || v.LastQueueRecovery.Event != pending[0].Event.ID ||
				untouched.LastQueueRecovery != nil || untouched.NotificationsPaused ||
				len(d.Pending) != 1 || d.Pending[0].Event.ID != foreign.Event.ID || d.Pending[0].Attempted {
				t.Fatal("recovery was lost or mutated unrelated state")
			}
		})
	}
}

func TestDesktopTurnSupersededAfterCrash(t *testing.T) {
	old, next := uuid(), uuid()
	path := filepath.Join(t.TempDir(), "rollout.jsonl")
	cursor := rolloutCursor{turn: old, path: path}
	var records string
	appendAndCheck := func(record, want string) {
		t.Helper()
		records += record
		must(t, os.WriteFile(path, []byte(records), 0600))
		got, err := cursor.readEnd()
		must(t, err)
		if got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	appendAndCheck(lifecycle("task_started", old), "inProgress")
	appendAndCheck(lifecycle("task_started", next), "inProgress")
	end := lifecycle("task_complete", next)
	appendAndCheck(end[:len(end)-1], "inProgress")
	appendAndCheck("\n", "superseded")
}

// A successor proves an old turn is no longer current. It cannot prove
// whether a write with an ambiguous RPC receipt reached that old turn.
func TestSupersededTurnDoesNotReplayUnconfirmedSteer(t *testing.T) {
	n := testNode(t)
	thread, id, old, next := uuid(), uuid(), uuid(), uuid()
	p := delivery{Thread: thread, Event: envelope{ID: uuid(), Task: id, To: "origin", Mode: "steer"},
		Steer: &originAttempt{RemoteID: uuid(), Turn: old, Sent: true}}
	must(t, n.update(func(d *db) error {
		d.Local[id] = newOriginTask(id, thread, "host", "goal", "running")
		d.Pending = []delivery{p}
		return nil
	}))
	path := filepath.Join(n.dir, "events")
	must(t, os.WriteFile(path, []byte(lifecycle("task_started", old)+lifecycle("task_started", next)+lifecycle("task_complete", next)), 0600))
	n.runtime.current = queueWire(t, func(method string, _ fields) fields {
		switch method {
		case "thread/turns/list":
			return fields{"data": []fields{{"id": old, "status": "interrupted"}}}
		case "thread/read":
			return fields{"thread": fields{"id": thread, "path": path}}
		}
		t.Errorf("unexpected %s", method)
		return fields{}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done, err := n.deliver(ctx, p)
	must(t, err)
	d, _ := n.view()
	if done || len(d.Pending) != 1 || d.Pending[0].Steer == nil ||
		d.OriginAcks[receivedKey("host", p.Steer.RemoteID)].Status != "unconfirmed" {
		t.Fatal("missing history was used as negative proof of delivery")
	}
}
