package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFirstSendSteersBusyDispatcherOrQueuesOnce(t *testing.T) {
	for _, test := range []struct {
		name, mode, status string
		wantSteer          bool
	}{
		{"default while busy", "", "active", true},
		{"explicit steer", "steer", "active", true},
		{"idle dispatcher", "", "idle", false},
		{"inaccessible turn", "", "notLoaded", false},
		{"explicit queue", "queue", "active", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			host, origin, dispatcher, l := pairTest(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			chat, turn := uuid(), uuid()
			a := args{Key: "create", Text: "review the new preview", Mode: test.mode}
			v, err := origin.invoke(ctx, "send", chat, a)
			must(t, err)
			r := v.(controlResult)
			if test.mode == "queue" {
				if r.Mode != "queue" || r.Status != "queued" {
					t.Fatal(r)
				}
			} else {
				if r.Mode != "steer" || r.Status != "submitted" {
					t.Fatal(r)
				}
				a.Mode = "steer"
			}
			retry, err := origin.invoke(ctx, "send", chat, a)
			must(t, err)
			if retry.(controlResult).Task != r.Task {
				t.Fatal("retry changed task")
			}
			d, _ := origin.view()
			if len(d.Outbox) != 1 {
				t.Fatal("duplicate submission")
			}
			m := d.Outbox[0]
			must(t, m.submit(ctx, l))
			must(t, m.submit(ctx, l))
			d, _ = host.view()
			if len(d.Pending) != 1 || d.Pending[0].Thread != dispatcher || d.Pending[0].Event.Task != r.Task {
				t.Fatal("wrong dispatch", d.Pending)
			}
			p := d.Pending[0]
			steers, queues := 0, 0
			owner := queueWire(t, func(method string, params fields) fields {
				if params["threadId"] != dispatcher {
					t.Error("wrong destination", params)
				}
				switch method {
				case "thread/read":
					return fields{"thread": fields{"id": dispatcher, "status": fields{"type": test.status}}}
				case "thread/turns/list":
					return fields{"data": []fields{{"id": turn, "status": "inProgress", "items": []fields{{"type": "userMessage", "clientId": uuid()}}}}}
				case "turn/steer", "thread/queue/add":
					msg := params["input"].([]any)[0].(map[string]any)["text"].(string)
					_, body, _ := strings.Cut(msg, "\n")
					var e envelope
					if json.Unmarshal([]byte(body), &e) != nil || !e.NewTask || e.Task != r.Task || e.Text != a.Text ||
						e.ID != p.Event.ID || params["clientUserMessageId"] != e.ID || !strings.Contains(msg, "新的独立委托") {
						t.Error("wrong native input", msg)
					}
					if method == "turn/steer" {
						steers++
						if params["expectedTurnId"] != turn {
							t.Error("wrong active turn")
						}
						return fields{"turnId": turn}
					}
					queues++
				default:
					t.Error(method)
				}
				return fields{}
			})
			host.runtime.current = owner
			if test.mode == "steer" {
				// A desktop chat can belong to a different local App Server.
				host.runtime.current = queueWire(t, func(method string, params fields) fields {
					if method != "thread/read" || params["threadId"] != dispatcher {
						t.Error("unexpected request on the non-owning runtime", method)
					}
					return fields{"thread": fields{"id": dispatcher, "status": fields{"type": "notLoaded"}}}
				})
				host.ownerRuntime = codexClient{proxy: true, current: owner}
			}
			_, err = host.deliver(ctx, p)
			must(t, err)
			d, _ = host.view()
			if len(d.Pending) != 1 || d.Pending[0].Steer != nil || len(d.OriginAcks) != 0 {
				t.Fatal("wrong dispatch state", d.Pending)
			}
			if test.wantSteer {
				if steers != 1 || queues != 0 || !d.Pending[0].Admitted || d.Pending[0].ObservedTurn != turn {
					t.Fatal("first task missed the running turn")
				}
			} else {
				if !d.Pending[0].Admitted {
					_, err = host.deliver(ctx, d.Pending[0])
					must(t, err)
				}
				if steers != 0 || queues != 1 {
					t.Fatal("first task not queued once", steers, queues)
				}
			}
		})
	}
}

func TestUnconfirmedFirstDispatchKeepsItsOriginalThread(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		host, _, dispatcher, l := pairTest(t)
		ctx := context.Background()
		turn := uuid()
		m := submission{ID: uuid(), Task: uuid(), Origin: uuid(), Text: "review item", New: true, PreferSteer: true}
		must(t, m.submit(ctx, l))
		d, _ := host.view()
		p := d.Pending[0]
		steers := 0
		finished := false
		w := queueWire(t, func(method string, params fields) fields {
			if params["threadId"] != dispatcher {
				t.Error("uncertain input moved to a different chat")
			}
			switch method {
			case "thread/read":
				return fields{"thread": fields{"id": dispatcher, "status": fields{"type": "active"}}}
			case "thread/turns/list":
				status := "inProgress"
				var items []fields
				if finished {
					status = "completed"
					if accepted {
						items = append(items, fields{"type": "userMessage", "clientId": p.Event.ID})
					}
				}
				return fields{"data": []fields{{"id": turn, "status": status, "items": items}}}
			case "turn/steer":
				steers++
				return fields{"turnId": uuid()} // Ambiguous reply after the write.
			default:
				t.Error(method)
				return nil
			}
		})
		host.runtime.current = w
		_, err := host.deliver(ctx, p)
		must(t, err)
		_, err = host.host(ctx, dispatcher, args{Stop: true})
		must(t, err)
		next := uuid()
		_, err = host.host(ctx, next, args{Workspace: host.dir, Listen: "127.0.0.1:0"})
		must(t, err)
		s, err := openStore(host.dir)
		must(t, err)
		restarted := &node{store: s, dir: host.dir, runtime: codexClient{current: w}}
		for _, terminal := range []bool{false, true} {
			finished = terminal
			d, _ = restarted.view()
			if len(d.Pending) != 1 || d.Pending[0].Steer == nil || !d.Pending[0].Steer.Sent || d.Pending[0].Thread != dispatcher {
				t.Fatal("unconfirmed attempt lost its original dispatcher", d.Pending)
			}
			_, err = restarted.deliver(ctx, d.Pending[0])
			must(t, err)
		}
		d, _ = restarted.view()
		result := d.Pending[0]
		if steers != 1 || result.Steer != nil || result.Event.ID != p.Event.ID || result.Admitted != accepted {
			t.Fatal("ambiguous input replayed", result)
		}
		if accepted && result.Thread != dispatcher || !accepted && (result.Thread != next || result.Event.Mode != "queue") {
			t.Fatal("wrong dispatcher after reconciliation", result)
		}
	}
}

func TestFirstSteerStillReachesLegacyHost(t *testing.T) {
	// The released host strictly decodes this body and ignores URL options.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var legacy struct {
			ID     string `json:"messageId"`
			Task   string `json:"taskId"`
			Origin string `json:"originThreadId"`
			Text   string `json:"text"`
			New    bool   `json:"newTask"`
		}
		if r.URL.Path != "/v1/send" || r.URL.Query().Get("mode") != "steer" || !incoming(w, r, &legacy) {
			t.Error("legacy wire format changed")
			return
		}
		if !legacy.New || legacy.Text != "new task" {
			t.Error("lost new task")
		}
		response(w, fields{"accepted": true})
	}))
	defer srv.Close()
	l := link{URL: srv.URL, Pin: digest(string(srv.Certificate().Raw)), Token: secret()}
	m := submission{ID: uuid(), Task: uuid(), Origin: uuid(), Text: "new task", New: true, PreferSteer: true}
	must(t, m.submit(context.Background(), l))
}

func TestFirstSendRetryAfterUpgradeKeepsPreviouslyQueuedTask(t *testing.T) {
	host, origin, _, l := pairTest(t)
	chat := uuid()
	a := args{Key: "upgrade", Text: "existing job"}
	for _, key := range []string{digest(chat + "\x00\x00" + a.Key), digest(chat + "\x00" + a.Key)} {
		id := uuid()
		must(t, origin.update(func(d *db) error {
			d.Receipts = map[string]receipt{key: {Task: id, Fingerprint: signature(a)}}
			d.Local[id] = newOriginTask(id, chat, l.Pin, a.Text, "queued")
			return nil
		}))
		r, err := origin.invoke(context.Background(), "send", chat, a)
		must(t, err)
		if v := r.(controlResult); v.Task != id || v.Mode != "queue" || v.Status != "queued" {
			t.Fatal("reinterpreted a legacy receipt", v)
		}
	}
	m := submission{ID: uuid(), Task: uuid(), Origin: chat, Text: a.Text, New: true}
	must(t, host.accept(digest(l.Token), m))
	m.PreferSteer = true
	must(t, m.submit(context.Background(), l))
	d, _ := host.view()
	if len(d.Pending) != 1 || d.Pending[0].Steer != nil {
		t.Fatal("retry of admitted wire message changed its delivery")
	}
}
