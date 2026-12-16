package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDefaultSendUsesLiveDeliveryForEveryHostedTarget(t *testing.T) {
	for _, status := range []string{"active", "idle"} {
		for _, direction := range []string{"origin-dispatcher", "origin-worker", "dispatcher-worker", "worker-dispatcher"} {
			t.Run(direction+"/"+status, func(t *testing.T) {
				host, origin, dispatcher, l := pairTest(t)
				id, chat, worker, turn := uuid(), uuid(), uuid(), uuid()
				source, target, sender := host, dispatcher, worker
				_, targetRole, _ := strings.Cut(direction, "-")
				a := args{Task: id, Key: "message", Text: "independent task update"}
				switch direction {
				case "origin-dispatcher":
					source, sender = origin, chat
				case "origin-worker":
					source, sender, target, a.To = origin, chat, worker, "worker"
				case "dispatcher-worker":
					sender, target, a.To = dispatcher, worker, "worker"
				}
				must(t, host.update(func(d *db) error {
					v := newTask(id, chat, "original task", "running")
					v.Worker = worker
					d.Tasks[id] = assignment{Task: v, Peer: digest(l.Token)}
					// Earlier input is still running in the target chat.
					d.Pending = []delivery{{Thread: target, Attempted: true, Admitted: true,
						Event: envelope{ID: uuid(), Task: id, To: targetRole}}}
					return nil
				}))
				must(t, origin.update(func(d *db) error {
					d.Local[id] = newOriginTask(id, chat, l.Pin, "original task", "running")
					return nil
				}))
				steers, queues := 0, 0
				var delivered string
				host.runtime.current = queueWire(t, func(method string, p fields) fields {
					if p["threadId"] != target {
						t.Error("wrong destination", p)
					}
					switch method {
					case "thread/read":
						return fields{"thread": fields{"id": target, "status": fields{"type": status}}}
					case "thread/turns/list":
						return fields{"data": []fields{{"id": turn, "status": "inProgress", "items": []fields{{"type": "userMessage", "clientId": uuid()}}}}}
					case "turn/steer":
						steers++
						delivered = p["clientUserMessageId"].(string)
						if p["expectedTurnId"] != turn {
							t.Error("wrong pinned turn")
						}
						return fields{"turnId": turn}
					case "thread/queue/add":
						queues++
						delivered = p["clientUserMessageId"].(string)
						return fields{}
					default:
						t.Error(method)
						return fields{}
					}
				})
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				send := func() {
					t.Helper()
					r, err := source.invoke(ctx, "send", sender, a)
					must(t, err)
					if r.(controlResult).Mode != "steer" {
						t.Fatal("send lost its uniform default", r)
					}
					if source == origin {
						d, _ := origin.view()
						if len(d.Outbox) != 1 {
							t.Fatal("duplicate outbox message")
						}
						must(t, d.Outbox[0].submit(ctx, l))
					}
				}
				send()
				send()
				d, _ := host.view()
				if len(d.Pending) != 2 {
					t.Fatal("lost or duplicated input", d.Pending)
				}
				p := d.Pending[1]
				if status == "active" {
					if steers != 1 || queues != 0 || !p.Admitted || p.ObservedTurn != turn || delivered != p.Event.ID {
						t.Fatal("default send waited for the previous input")
					}
				} else {
					if steers != 0 || p.Steer != nil || p.Event.Mode != "queue" {
						t.Fatal("idle target did not fall back")
					}
					_, err := host.deliver(ctx, p)
					must(t, err)
					if queues != 1 || delivered != p.Event.ID {
						t.Fatal("fallback changed or duplicated input")
					}
				}
			})
		}
	}
}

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
				if r.Mode != "queue" || r.Status != "submitted" {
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

func TestConcurrentSteerAdmissionUsesOneNativeInput(t *testing.T) {
	host, _, dispatcher, l := pairTest(t)
	m := submission{ID: uuid(), Task: uuid(), Origin: uuid(), Text: "new task", New: true, PreferSteer: true}
	must(t, host.accept(digest(l.Token), m))
	d, _ := host.view()
	p, turn := d.Pending[0], uuid()
	var steers atomic.Int32
	host.runtime.current = queueWire(t, func(method string, params fields) fields {
		switch method {
		case "thread/read":
			return fields{"thread": fields{"id": dispatcher, "status": fields{"type": "active"}}}
		case "thread/turns/list":
			return fields{"data": []fields{{"id": turn, "status": "inProgress"}}}
		case "turn/steer":
			steers.Add(1)
			return fields{"turnId": turn}
		default:
			t.Error("duplicate or unexpected native operation", method)
			return fields{}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := host.deliver(ctx, p)
			done <- err
		}()
	}
	for range 2 {
		must(t, <-done)
	}
	d, _ = host.view()
	if steers.Load() != 1 || len(d.Pending) != 1 || !d.Pending[0].Admitted {
		t.Fatal("concurrent tool and background delivery repeated the input")
	}
}

func TestExistingSendFallsBackOnlyAfterDefiniteLegacyRejection(t *testing.T) {
	for _, to := range []string{"dispatcher", "worker"} {
		for _, attempted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/attempted=%v", to, attempted), func(t *testing.T) {
				m := submission{ID: uuid(), Task: uuid(), Origin: uuid(), Text: "task update", To: to,
					RequestID: "update", PreferSteer: true, ExpectedTurn: uuid()}
				if to == "dispatcher" {
					m.To = "" // The legacy submission defaults to the dispatcher.
				}
				queued := map[string]string{}
				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v1/send" {
						var legacy struct {
							ID     string `json:"messageId"`
							Task   string `json:"taskId"`
							Origin string `json:"originThreadId"`
							Text   string `json:"text"`
						}
						if to != "dispatcher" || !incoming(w, r, &legacy) || legacy.ID != m.ID || legacy.Task != m.Task || legacy.Origin != m.Origin || legacy.Text != m.Text {
							t.Error("legacy queue route changed")
							return
						}
						queued[legacy.ID] = legacy.Text
						response(w, fields{"accepted": true})
						return
					}
					var request controlRequest
					if r.URL.Path != "/v1/control" || !incoming(w, r, &request) {
						t.Error("legacy control route changed")
						return
					}
					a := request.Args
					if request.Origin != m.Origin || a.Task != m.Task || a.To != to || a.Text != m.Text {
						t.Error("changed task or target", request)
					}
					result := controlResult{Task: m.Task, Mode: a.Mode}
					if a.Mode == "steer" {
						if a.Key != m.RequestID || a.Turn != m.ExpectedTurn {
							t.Error("changed original request identity")
						}
						result.Status = "unavailable"
						if attempted {
							result.Turn = m.ExpectedTurn
						}
					} else {
						if to != "worker" || a.Mode != "queue" || a.Key == m.RequestID || a.Turn != "" {
							t.Error("unsafe fallback", a)
						}
						queued[a.Key] = a.Text
						result.Status = "queued"
					}
					response(w, result)
				}))
				defer srv.Close()
				l := link{URL: srv.URL, Pin: digest(string(srv.Certificate().Raw)), Token: secret()}
				for range 2 {
					err := m.submit(context.Background(), l)
					if (err != nil) != attempted {
						t.Fatal("lost ambiguous request or rejected safe fallback", err)
					}
				}
				want := 1
				if attempted {
					want = 0
				}
				if len(queued) != want {
					t.Fatal("fallback lost or duplicated a message", queued)
				}
			})
		}
	}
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
