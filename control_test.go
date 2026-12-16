package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestSenderSelectsSilentOrQueuedReturn(t *testing.T) {
	h, c, hub, l := pairTest(t)
	id, origin, worker := uuid(), uuid(), uuid()
	must(t, h.update(func(d *db) error {
		task := newTask(id, origin, "initial task", "running")
		task.Worker = worker
		d.Tasks[id] = assignment{Task: task, Peer: digest(l.Token)}
		return nil
	}))
	must(t, c.update(func(d *db) error {
		d.Local[id] = newOriginTask(id, origin, l.Pin, "initial task", "accepted")
		return nil
	}))
	send := func(sender, text, mode, key string) {
		_, err := h.invoke(context.Background(), "send", sender, args{Task: id, Text: text, Key: key, Mode: mode})
		must(t, err)
	}
	send(worker, "waiting for input", "status_only", "wait")
	send(worker, "input received", "status_only", "got")
	send(worker, "waiting for input", "status_only", "wait")
	d, _ := h.view()
	if len(d.Pending) != 0 || d.Tasks[id].Task.WorkerReport.Text != "input received" {
		t.Fatal("silent progress woke the dispatcher or an old retry replaced the latest report")
	}
	send(worker, "decision requested", "queue", "question")
	send(worker, "details available", "queue", "next")
	send(hub, "input received", "status_only", "progress")
	d, _ = h.view()
	first := d.Pending[2].Event
	must(t, c.receive(l, first))
	send(hub, "confirmation needed", "queue", "ask")
	d, _ = h.view()
	if len(d.Pending) != 3 || d.Pending[0].Thread != hub || d.Pending[1].Thread != hub {
		t.Fatal("explicit queue delivery lost")
	}
	last := d.Pending[2].Event
	must(t, c.receive(l, last))
	// Simulate a late SSE copy with a distinct event ID and the old sequence.
	first.ID = uuid()
	must(t, c.receive(l, first))
	s, err := openStore(c.dir)
	must(t, err)
	client, _ := s.view()
	if len(client.Pending) != 1 || client.Pending[0].Thread != origin || client.Local[id].Last != last.Text {
		t.Fatal("stale silent snapshot woke or rewound the origin")
	}
}

func TestOmittedReturnModeReplaysLegacyQueueReceipt(t *testing.T) {
	host, _, dispatcher, l := pairTest(t)
	taskID := uuid()
	must(t, host.update(func(d *db) error {
		d.Tasks[taskID] = assignment{Task: newTask(taskID, uuid(), "test task", "running"), Peer: digest(l.Token)}
		return nil
	}))
	a := args{Task: taskID, Text: "existing report", Key: "legacy"}
	_, err := host.send(dispatcher, a) // Previously accepted without an explicit mode.
	must(t, err)
	replay := func() {
		t.Helper()
		result, err := host.invoke(context.Background(), "send", dispatcher, a)
		must(t, err)
		d, _ := host.view()
		if result.(controlResult).Status != "queued" || len(d.Pending) != 1 || d.Tasks[taskID].Task.Sequence != 1 {
			t.Fatal("legacy retry changed the original delivery", result)
		}
	}
	replay()
	must(t, host.update(func(d *db) error {
		key := digest(dispatcher + "\x00" + taskID + "\x00" + a.Key)
		d.Receipts[digest(dispatcher+"\x00"+a.Key)] = d.Receipts[key]
		delete(d.Receipts, key)
		return nil
	}))
	replay()
}

// Only the Codex boundary is simulated here. Pairing, HTTPS control, durable
// receipts and sender/worker routing use their normal implementations.
func TestLiveControlPinnedToTaskAndTurn(t *testing.T) {
	h, c, dispatcher, l := pairTest(t)
	id, origin, worker, turn, event := uuid(), uuid(), uuid(), uuid(), uuid()
	must(t, h.update(func(d *db) error {
		v := newTask(id, origin, "waiting for input", "running")
		v.Worker = worker
		d.Tasks[id] = assignment{Task: v, Peer: digest(l.Token)}
		d.Pending = []delivery{{Event: envelope{ID: event, Task: id, To: "worker"}, Thread: worker, Attempted: true, Admitted: true}}
		return nil
	}))
	must(t, c.update(func(d *db) error {
		d.Local[id] = newOriginTask(id, origin, l.Pin, "waiting for input", "running")
		return nil
	}))
	requests, toServer := io.Pipe()
	responses, toClient := io.Pipe()
	w := &wire{in: toServer, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
	h.runtime.current = w
	go w.read(responses)
	var mutations atomic.Int32
	startID := event
	go func() {
		dec, enc := json.NewDecoder(requests), json.NewEncoder(toClient)
		for {
			var r struct {
				ID     int64
				Method string
				Params fields
			}
			if dec.Decode(&r) != nil {
				return
			}
			var out any
			switch r.Method {
			case "thread/read":
				out = fields{"thread": fields{"id": r.Params["threadId"], "status": fields{"type": "active"}}}
			case "thread/turns/list":
				out = fields{"data": []fields{{"id": turn, "status": "inProgress", "items": []fields{{"type": "userMessage", "clientId": startID}}}}}
			case "turn/steer":
				if r.Params["expectedTurnId"] != turn || (r.Params["threadId"] != worker && r.Params["threadId"] != dispatcher) {
					t.Error("steer target changed")
				}
				mutations.Add(1)
				out = fields{"turnId": turn}
			case "turn/interrupt":
				if r.Params["turnId"] != turn || r.Params["threadId"] != worker {
					t.Error("interrupt target changed")
				}
				mutations.Add(1)
				out = fields{}
			default:
				t.Error("unexpected RPC", r.Method)
				return
			}
			if enc.Encode(fields{"id": r.ID, "result": out}) != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { toServer.Close(); toClient.Close(); <-w.done })
	call := func(a args) controlResult {
		t.Helper()
		v, err := c.invoke(context.Background(), "send", origin, a)
		must(t, err)
		r := v.(controlResult)
		if a.Mode != "interrupt" {
			d, _ := c.view()
			for _, m := range d.Outbox {
				if m.RequestID == a.Key {
					must(t, m.submit(context.Background(), l))
				}
			}
			hosted, _ := h.view()
			if rec, ok := hosted.Controls[digest(origin+"\x00"+id+"\x00"+a.Key)]; ok {
				r.Status, r.Turn = rec.Status, rec.Turn
			}
		}
		return r
	}
	a := args{Task: id, Key: "amend", Text: "revised scope", Mode: "steer", To: "worker"}
	if r := call(a); r.Status != "applied" || r.Turn != turn {
		t.Fatal(r)
	}
	if r := call(a); r.Status != "applied" || mutations.Load() != 1 {
		t.Fatal("duplicate steer", r)
	}
	during, _ := h.view()
	updates := during.Tasks[id].Task.OriginUpdates
	if len(updates) != 1 || updates[0].Text != "revised scope" || updates[0].DeliveryStatus != "applied" {
		t.Fatal("dispatcher lost the delegated amendment")
	}
	if _, err := h.send(during.Host.Dispatcher, args{Task: id, State: "done", Key: "stale", Text: "obsolete result"}); err == nil {
		t.Fatal("closed using an obsolete scope")
	}
	a.Key, a.Turn = "old", uuid()
	if r := call(a); r.Status != "queued" {
		t.Fatal("stale turn did not fall back", r)
	}
	a.Key, a.Turn, a.To = "other", "", "dispatcher"
	if r := call(a); r.Status != "applied" {
		t.Fatal("shared dispatcher missed the follow-up", r)
	}
	a.Key, a.Mode, a.To = "stop", "interrupt", "worker"
	if _, err := c.invoke(context.Background(), "send", uuid(), a); !errors.Is(err, errAccess) {
		t.Fatal("foreign origin controlled task")
	}
	if _, err := h.hostControl(context.Background(), digest(secret()), origin, a); !errors.Is(err, errAccess) {
		t.Fatal("foreign peer controlled task")
	}
	if r := call(a); r.Status != "applied" {
		t.Fatal(r)
	}
	s, err := openStore(h.dir)
	must(t, err)
	restarted := &node{store: s}
	r, err := restarted.hostControl(context.Background(), digest(l.Token), origin, a)
	must(t, err)
	if r.Status != "applied" || mutations.Load() != 3 {
		t.Fatal("restart replayed interrupt")
	}
	d, _ := h.view()
	if !d.Tasks[id].WorkerPaused || d.Tasks[id].Task.State != "paused" {
		t.Fatal("worker did not stay paused")
	}
	a.Key, a.Mode, a.Text = "continue", "queue", "continue with new input"
	if r := call(a); r.Status != "submitted" {
		t.Fatal(r)
	}
	d, _ = h.view()
	if d.Tasks[id].WorkerPaused || d.Pending[len(d.Pending)-1].Thread != worker || !d.Pending[len(d.Pending)-1].ResumeWorker {
		t.Fatal("new instruction was not routed to the existing worker")
	}
	resumed := d.Pending[len(d.Pending)-2]
	if resumed.Event.Task != id || resumed.Event.To != "origin" || resumed.Event.Mode != "status_only" || resumed.Event.State != "running" || resumed.Event.Sequence != d.Tasks[id].Task.Sequence {
		t.Fatal("the delegating chat did not receive a silent resume update")
	}
	_, err = h.send(d.Host.Dispatcher, args{Task: id, State: "done", Key: "verified", Text: "updated result", OriginRevision: 4})
	must(t, err)
}

func TestDesktopStopNeedsAnOwningTurnMarker(t *testing.T) {
	file := filepath.Join(t.TempDir(), "rollout.jsonl")
	id := uuid()
	cursor := rolloutCursor{path: file, turn: id}
	rec := func(role, kind, turn string) string {
		b, _ := json.Marshal(fields{"type": role, "payload": fields{"type": kind, "turn_id": turn}})
		return string(b) + "\n"
	}
	stop := rec("event_msg", "turn_aborted", id)
	saved := rec("event_msg", "task_started", id) + rec("event_msg", "turn_aborted", uuid()) + rec("response_item", "turn_aborted", id)
	must(t, os.WriteFile(file, []byte(saved+stop[:20]), 0600))
	status, err := cursor.readEnd()
	must(t, err)
	if status != "inProgress" || cursor.offset != int64(len(saved)) {
		t.Fatal("paused on an unconfirmed, partial or foreign marker")
	}
	must(t, os.WriteFile(file, []byte(saved+stop), 0600))
	status, err = cursor.readEnd()
	must(t, err)
	if status != "interrupted" {
		t.Fatal("missed the real stop")
	}
	cursor.offset = 0
	must(t, os.WriteFile(file, []byte(saved+rec("event_msg", "task_complete", id)), 0600))
	status, err = cursor.readEnd()
	must(t, err)
	if status != "completed" {
		t.Fatal("a completed external turn was treated as interrupted")
	}
}

func TestRestartingAnInterruptedQueueRequiresFreshInput(t *testing.T) {
	stopped := int64(100)
	turn := codexTurn{Status: "interrupted", CompletedAt: &stopped}
	p := delivery{Event: envelope{SentAt: time.Unix(99, 0)}, ResumeWorker: true}
	if p.afterInterrupt(turn) {
		t.Fatal("stale submission resumed a stopped worker")
	}
	p.Event.SentAt = time.Unix(100, 50)
	if !p.afterInterrupt(turn) {
		t.Fatal("explicit same-second resume was lost")
	}
	p.ResumeWorker = false
	if p.afterInterrupt(turn) {
		t.Fatal("ambiguous timestamp resumed a stopped worker")
	}
	p.Event.SentAt = time.Unix(101, 0)
	if !p.afterInterrupt(turn) {
		t.Fatal("a fresh instruction from an older snapshot could not resume")
	}
	turn.Status = "inProgress"
	if p.afterInterrupt(turn) {
		t.Fatal("active turn was interrupted by a queued submission")
	}
}

func TestSharedChatAdmitsDifferentTasksInArrivalOrder(t *testing.T) {
	hub, a, b := uuid(), uuid(), uuid()
	makeDelivery := func(task string) delivery {
		return delivery{Thread: hub, Event: envelope{ID: uuid(), Task: task, To: "dispatcher"}}
	}
	first, next, other := makeDelivery(a), makeDelivery(a), makeDelivery(b)
	first.Admitted = true
	d := db{Host: hostConfig{Enabled: true}, Pending: []delivery{first, next, other}}
	heads := d.deliveryHeads()
	if len(heads) != 2 || heads[0].Event.ID != first.Event.ID || heads[1].Event.ID != other.Event.ID {
		t.Fatal("an outstanding delivery should hold only its own task")
	}
	d.Pending = d.Pending[1:]
	heads = d.deliveryHeads()
	if len(heads) != 2 || heads[0].Event.ID != next.Event.ID || heads[1].Event.ID != other.Event.ID {
		t.Fatal("the next delivery should retain its admission order")
	}
}

func TestManualStopPausesOnlyThisTaskAtThisDestination(t *testing.T) {
	n := testNode(t)
	hub, a, b := uuid(), uuid(), uuid()
	p := delivery{Thread: hub, Event: envelope{ID: uuid(), Task: a, To: "dispatcher"}}
	q := delivery{Thread: hub, Event: envelope{ID: uuid(), Task: b, To: "dispatcher"}}
	must(t, n.update(func(d *db) error {
		d.Host = hostConfig{Dispatcher: hub, Enabled: true}
		for _, id := range []string{a, b} {
			d.Tasks[id] = assignment{Task: newTask(id, uuid(), "task", "running")}
		}
		d.Pending = []delivery{p, q}
		return nil
	}))
	must(t, n.pauseNotifications(p))
	s, err := openStore(n.dir)
	must(t, err)
	d, _ := s.view()
	if !d.paused(p) || d.paused(q) || len(d.Pending) != 1 || d.Pending[0].Event.ID != q.Event.ID {
		t.Fatal("manual stop affected the other task")
	}
	followup := delivery{Thread: hub, Event: envelope{Task: a, From: "origin", To: "dispatcher"}}
	if d.paused(followup) {
		t.Fatal("a paused report prevented a new request from the delegating chat")
	}
	_, err = n.invoke(context.Background(), "status", hub, args{Task: a})
	must(t, err)
	d, _ = n.view()
	if !d.paused(p) {
		t.Fatal("reading status resumed a paused task")
	}
	_, err = n.invoke(context.Background(), "status", hub, args{Task: a, Resume: true})
	must(t, err)
	d, _ = n.view()
	if d.paused(p) {
		t.Fatal("explicit resume ignored")
	}
}
