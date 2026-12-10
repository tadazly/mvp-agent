package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Only Codex is substituted. The two nodes use TLS pairing, the real event
// stream, attachment verification, and the sender's normal send entry point.
func TestOriginSteerReport(t *testing.T) {
	host, origin, dispatcher, l := pairTest(t)
	taskID, chat, worker, turn := uuid(), uuid(), uuid(), uuid()
	peer := digest(l.Token)
	must(t, host.update(func(d *db) error {
		v := newTask(taskID, chat, "check preview", "running")
		v.Worker = worker
		v.addOriginUpdate("include preview", "queued")
		d.Tasks[taskID] = assignment{Task: v, Peer: peer}
		return nil
	}))
	must(t, origin.update(func(d *db) error {
		d.Local[taskID] = newOriginTask(taskID, chat, l.Pin, "check preview", "accepted")
		return nil
	}))
	body := []byte("verified preview")
	ref := fileRef{ID: uuid(), Name: "preview.txt", Size: int64(len(body)), SHA256: digest(string(body))}
	path := host.filePath(taskID, ref)
	must(t, os.MkdirAll(filepath.Dir(path), 0700))
	must(t, os.WriteFile(path, body, 0600))
	_, err := host.sendPrepared(worker, args{Task: taskID, Key: "preview", Text: "preview ready", Mode: "status_only"}, taskID, []fileRef{ref})
	must(t, err)

	var status, bound, current atomic.Value
	status.Store("active")
	bound.Store(taskID)
	current.Store(turn)
	var delivered atomic.Int32
	var queued []fields
	var replaceTurn atomic.Bool
	in, writer := io.Pipe()
	out, replies := io.Pipe()
	w := &wire{in: writer, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
	origin.runtime.current = w
	go w.read(out)
	go func() {
		dec, enc := json.NewDecoder(in), json.NewEncoder(replies)
		for {
			var req struct {
				ID     int64
				Method string
				Params fields
			}
			if dec.Decode(&req) != nil {
				return
			}
			var v any
			switch req.Method {
			case "thread/read":
				v = fields{"thread": fields{"id": req.Params["threadId"], "status": fields{"type": status.Load()}}}
			case "thread/turns/list":
				id := current.Load()
				v = fields{"data": []fields{{"id": id, "status": "inProgress", "items": []fields{{"type": "mcpToolCall", "server": "mvp-agent", "tool": "status", "status": "completed", "arguments": fields{"taskId": bound.Load()}}}}}}
				if replaceTurn.Swap(false) {
					current.Store(uuid())
				}
			case "turn/steer":
				if req.Params["expectedTurnId"] != current.Load() {
					if enc.Encode(fields{"id": req.ID, "error": fields{"code": -32600, "message": "expected turn ended"}}) != nil {
						return
					}
					continue
				}
				if req.Params["threadId"] != chat || req.Params["expectedTurnId"] != turn {
					t.Error("wrong native turn")
				}
				msg := req.Params["input"].([]any)[0].(map[string]any)["text"].(string)
				e, err := origin.readReport(chat, reportRef(req.Params["clientUserMessageId"].(string)))
				if err != nil || !strings.Contains(msg, "preview needs review") || strings.Contains(msg, "check the preview") ||
					e.Task != taskID || e.State != "needs_input" || e.Text != "check the preview" || len(e.Files) != 1 || e.Files[0].Path != origin.filePath(taskID, ref) {
					t.Error("wrong steered report", e)
				}
				if err := verifyFile(origin.filePath(taskID, ref), ref); err != nil {
					t.Error(err)
				}
				delivered.Add(1)
				v = fields{"turnId": turn}
			case "thread/queue/add":
				if req.Params["threadId"] != chat {
					t.Error("queued into the wrong chat")
				}
				queued = append(queued, fields{"id": uuid(), "clientUserMessageId": req.Params["clientUserMessageId"]})
				v = fields{}
			case "thread/queue/list":
				v = fields{"data": queued}
			default:
				t.Error(req.Method)
				return
			}
			if enc.Encode(fields{"id": req.ID, "result": v}) != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { writer.Close(); replies.Close(); <-w.done })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	var wg sync.WaitGroup
	for _, fn := range []func(context.Context){origin.events, origin.transferFiles, origin.outgoing, origin.deliveries} {
		wg.Add(1)
		go func() { defer wg.Done(); fn(ctx) }()
	}
	defer func() { cancel(); wg.Wait() }()
	for {
		d, _ := host.view()
		if d.FilePeers[peer] {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	a := args{Task: taskID, Key: "return", Text: "check the preview", Summary: "preview needs review", Mode: "steer", To: "origin", State: "needs_input", AttachmentIDs: []string{ref.ID}}
	implicit := a
	implicit.Mode, implicit.To = "", ""
	call := func(a args, want string) controlResult {
		t.Helper()
		v, err := host.invoke(ctx, "send", dispatcher, a)
		must(t, err)
		r := v.(controlResult)
		if r.Status != want {
			t.Fatalf("wanted %s: %+v", want, r)
		}
		return r
	}
	if _, err := host.invoke(ctx, "send", worker, a); !errors.Is(err, errAccess) {
		t.Fatal("worker addressed origin directly", err)
	}
	stale := a
	stale.State = "done"
	if _, err := host.invoke(ctx, "send", dispatcher, stale); err == nil {
		t.Fatal("accepted stale terminal revision")
	}
	r := call(implicit, "applied")
	if r.Turn != turn || len(r.AttachmentIDs) != 1 || r.AttachmentIDs[0] != ref.ID {
		t.Fatal(r)
	}
	call(a, "applied")
	implicit.To = "origin"
	call(implicit, "applied")
	cp := a
	cp.Text = "different"
	if _, err := host.invoke(ctx, "send", dispatcher, cp); !errors.Is(err, errRequest) {
		t.Fatal("conflicting retry", err)
	}
	d, _ := origin.view()
	if d.Local[taskID].State != "needs_input" || len(d.Pending) != 0 || delivered.Load() != 1 {
		t.Fatal("state, duplicate or queued return")
	}
	reopened, err := openStore(host.dir)
	must(t, err)
	restarted := &node{store: reopened}
	replay, err := restarted.invoke(ctx, "send", dispatcher, implicit)
	must(t, err)
	if replay.(controlResult).Status != "applied" {
		t.Fatal("lost durable receipt", replay)
	}

	bound.Store(uuid())
	a.Key = "unrelated"
	call(a, "queued")
	call(a, "queued")
	a.AttachmentIDs = nil
	bound.Store(taskID)
	status.Store("idle")
	a.Key = "idle"
	a.Mode = ""
	call(a, "queued")
	status.Store("active")
	replaceTurn.Store(true)
	a.Key = "replaced"
	call(a, "queued")
	current.Store(turn)
	a.Key = "old-turn"
	a.Turn = uuid()
	call(a, "queued")
	must(t, origin.update(func(d *db) error { v := d.Local[taskID]; v.NotificationsPaused = true; d.Local[taskID] = v; return nil }))
	a.Key = "paused"
	a.Turn = ""
	call(a, "queued")
	cancel()
	wg.Wait()
	a.Key = "offline"
	a.State = "done"
	a.OriginRevision = 1
	call(a, "pending")
	d, _ = host.view()
	if delivered.Load() != 1 || d.Tasks[taskID].Task.State != "done" {
		t.Fatal("offline state or extra native steer")
	}
	for _, p := range d.Pending {
		if p.Thread != "" || p.Event.Mode != "steer" || p.ReturnKey == "" {
			t.Fatal("offline report lost its delivery intent", p)
		}
	}
	d, _ = origin.view()
	if len(d.Pending) != 5 || !d.Local[taskID].NotificationsPaused {
		t.Fatal("fallbacks were lost or resumed a paused task", d.Pending)
	}
	first := d.Pending[0]
	if first.Thread != chat || first.Event.Task != taskID || first.Event.Mode != "queue" || len(first.Event.Files) != 1 || first.Event.Files[0].ID != ref.ID || first.Event.Text != a.Text {
		t.Fatal("fallback changed the original report or attachment", first)
	}
}

func TestOriginTurnRequiresTaskEvidence(t *testing.T) {
	a, b, chat, other := uuid(), uuid(), uuid(), uuid()
	n := testNode(t)
	d := &n.data
	d.Local[a] = newOriginTask(a, chat, "h", "A", "running")
	d.Local[b] = newOriginTask(b, chat, "h", "B", "running")
	d.Receipts[digest(chat+"\x00\x00start")] = receipt{Task: a}
	check := func(want bool, items ...turnItem) {
		t.Helper()
		if n.ownsOriginTurn(chat, a, codexTurn{Items: items}) != want {
			t.Fatalf("turn ownership wanted %v", want)
		}
	}
	send := turnItem{Type: "mcpToolCall", Server: "mvp-agent", Tool: "send", Status: "completed", Arguments: json.RawMessage(`{"requestId":"start"}`)}
	check(true, send)
	status := turnItem{Type: "mcpToolCall", Server: "mvp-agent", Tool: "status", Status: "completed", Arguments: json.RawMessage(`{"taskId":"` + b + `"}`)}
	check(false, status)
	check(false, send, status)
	status.Server = "another-plugin"
	check(false, status)
	event := uuid()
	d.Pending = []delivery{{Thread: chat, Attempted: true, Event: envelope{ID: event, Task: a, To: "origin"}}}
	check(true, turnItem{Type: "userMessage", ClientID: event})
	check(false, turnItem{Type: "userMessage", Content: json.RawMessage(`[{"type":"text","text":"` + a + `"}]`)})
	if n.ownsOriginTurn(other, a, codexTurn{Items: []turnItem{send}}) {
		t.Fatal("other chat associated")
	}
}

func TestOriginReceiptSurvivesReconnectAndChecksPeer(t *testing.T) {
	host, origin, dispatcher, l := pairTest(t)
	peer, chat, id, turn := digest(l.Token), uuid(), uuid(), uuid()
	must(t, host.update(func(d *db) error {
		d.Tasks[id] = assignment{Task: newTask(id, chat, "preview", "running"), Peer: peer}
		return nil
	}))
	must(t, origin.update(func(d *db) error { d.Local[id] = newOriginTask(id, chat, l.Pin, "preview", "running"); return nil }))
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Return the offline receipt immediately after the durable commit.
	a := args{Task: id, Mode: "steer", To: "origin", Turn: turn, Key: "answer", Text: "ready"}
	value, err := host.invoke(ctx, "send", dispatcher, a)
	must(t, err)
	if value.(controlResult).Status != "pending" {
		t.Fatal(value)
	}
	d, _ := host.view()
	p := d.Pending[0]
	ack := originAck{ID: p.Event.ID, Status: "applied", Turn: turn}
	must(t, host.acknowledgeDelivery("other-peer", ack))
	wrong := ack
	wrong.Turn = uuid()
	if host.acknowledgeDelivery(peer, wrong) == nil {
		t.Fatal("accepted a receipt for another turn")
	}
	d, _ = host.view()
	if len(d.Pending) != 1 || d.Controls[p.ReturnKey].Status != "pending" {
		t.Fatal("foreign receipt changed the task")
	}
	// A legacy receiver reconnects without the new capability. It gets a
	// normal queue event over the real TLS stream, using the original wire ID.
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	req, err := http.NewRequestWithContext(ctx, "GET", l.URL+"/v1/events", nil)
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+l.Token)
	res, err := pinned(l).Do(req)
	must(t, err)
	defer res.Body.Close()
	scan := bufio.NewScanner(res.Body)
	var e envelope
	for scan.Scan() {
		if raw, ok := strings.CutPrefix(scan.Text(), "data: "); ok {
			must(t, json.Unmarshal([]byte(raw), &e))
			break
		}
	}
	if e.Mode != "queue" || e.ID != p.Event.ID || e.ExpectedTurn != "" {
		t.Fatal("legacy origin cannot accept report", e)
	}
	must(t, origin.receive(l, e))
	must(t, origin.receive(l, e))
	must(t, origin.receive(l, p.Event)) // Upgrade after accepting the queue, before sending the ack.
	if origin.originDecisionOutstanding(l, e.ID) {
		t.Fatal("upgraded receiver withheld its existing queue acknowledgement")
	}
	local, _ := origin.view()
	if len(local.Pending) != 1 || local.Pending[0].Thread != chat {
		t.Fatal("reconnect duplicated or misrouted the report")
	}
	must(t, post(ctx, pinned(l), l.URL, "/v1/ack", l.Token, originAck{ID: e.ID}, nil))
	value, err = host.invoke(ctx, "send", dispatcher, a)
	must(t, err)
	d, _ = host.view()
	if value.(controlResult).Status != "queued" || len(d.Pending) != 0 || d.Tasks[id].Task.Sequence != 1 {
		t.Fatal("lost legacy receipt or repeated report", value)
	}
}

func TestOriginUncertainSteerReconcilesSameEventAfterRestart(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(fmt.Sprintf("accepted=%t", accepted), func(t *testing.T) {
			n := testNode(t)
			chat, id, turn := uuid(), uuid(), uuid()
			l := link{Pin: "host"}
			must(t, n.update(func(d *db) error {
				d.Hosts[l.Pin] = pairedHost{Link: l}
				d.Local[id] = newOriginTask(id, chat, l.Pin, "preview", "running")
				return nil
			}))
			e := envelope{ID: uuid(), Task: id, From: "dispatcher", To: "origin", Mode: "steer", ExpectedTurn: turn, State: "running", Text: "one report", Sequence: 1}
			must(t, n.receive(l, e))
			d, _ := n.view()
			localID := d.Pending[0].Event.ID
			var terminal atomic.Bool
			var sends atomic.Int32
			req, input := io.Pipe()
			out, reply := io.Pipe()
			w := &wire{in: input, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
			n.runtime.current = w
			go w.read(out)
			go func() {
				dec, enc := json.NewDecoder(req), json.NewEncoder(reply)
				for {
					var r struct {
						ID     int64
						Method string
						Params fields
					}
					if dec.Decode(&r) != nil {
						return
					}
					var result fields
					switch r.Method {
					case "thread/read":
						result = fields{"thread": fields{"id": chat, "status": fields{"type": "active"}}}
					case "thread/turns/list":
						items := []fields{{"type": "mcpToolCall", "server": "mvp-agent", "tool": "status", "status": "completed", "arguments": fields{"taskId": id}}}
						status := "inProgress"
						if terminal.Load() {
							status = "completed"
							if accepted {
								items = append(items, fields{"type": "userMessage", "clientId": localID})
							}
						}
						result = fields{"data": []fields{{"id": turn, "status": status, "items": items}}}
					case "turn/steer":
						if r.Params["clientUserMessageId"] != localID {
							t.Error("native ID changed")
						}
						sends.Add(1)
						if accepted {
							if enc.Encode(fields{"id": r.ID, "error": fields{"code": -32603, "message": "internal error"}}) != nil {
								return
							}
							continue
						}
						result = fields{"turnId": uuid()} // Ambiguous response after the write.
					default:
						t.Error("unexpected RPC", r.Method)
						return
					}
					if enc.Encode(fields{"id": r.ID, "result": result}) != nil {
						return
					}
				}
			}()
			defer func() { input.Close(); reply.Close(); <-w.done }()
			ctx, stop := context.WithTimeout(context.Background(), 4*time.Second)
			defer stop()
			_, err := n.deliver(ctx, d.Pending[0])
			must(t, err)
			s, err := openStore(n.dir)
			must(t, err)
			restarted := &node{store: s, dir: n.dir, runtime: codexClient{current: w}}
			must(t, restarted.receive(l, e))
			d, _ = restarted.view()
			if len(d.Pending) != 1 || d.OriginAcks[receivedKey(l.Pin, e.ID)].Status != "unconfirmed" {
				t.Fatal("lost uncertain receipt")
			}
			_, err = restarted.deliver(ctx, d.Pending[0])
			must(t, err)
			d, _ = restarted.view()
			if d.Pending[0].Steer == nil || d.Pending[0].Event.ID != localID {
				t.Fatal("uncertain event entered queue")
			}
			terminal.Store(true)
			_, err = restarted.deliver(ctx, d.Pending[0])
			must(t, err)
			must(t, restarted.receive(l, e))
			d, _ = restarted.view()
			ack := d.OriginAcks[receivedKey(l.Pin, e.ID)]
			if sends.Load() != 1 || d.Local[id].Sequence != 1 {
				t.Fatal("replayed native call or report")
			}
			if accepted {
				if len(d.Pending) != 0 || ack.Status != "applied" {
					t.Fatal("applied and queued", ack)
				}
			} else if len(d.Pending) != 1 || d.Pending[0].Event.ID != localID || d.Pending[0].Thread != chat || d.Pending[0].Event.Mode != "queue" || ack.Status != "queued" {
				t.Fatal("failed to recover the same report", ack)
			}
		})
	}
}

func TestReportWaitReadsOnlyItsTaskAndVerifiedFiles(t *testing.T) {
	n := testNode(t)
	chat, id, other := uuid(), uuid(), uuid()
	f := fileRef{ID: uuid(), Name: "preview.png", Size: 1, SHA256: digest("x")}
	must(t, n.update(func(d *db) error {
		v := newOriginTask(id, chat, "host", "preview", "running")
		v.Sequence, v.ReportFiles = 2, []string{f.ID}
		if err := v.registerFiles([]fileRef{f}, false, false, true); err != nil {
			return err
		}
		d.Local[id], d.Local[other] = v, newOriginTask(other, chat, "host", "other", "accepted")
		return nil
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	after := uint64(1)
	a := args{Task: id, WaitSeconds: 1, AfterSequence: &after}
	if _, err := n.invoke(ctx, "status", uuid(), a); !errors.Is(err, errAccess) {
		t.Fatal("other chat could wait for this task", err)
	}
	out := make(chan reportWaitResult, 1)
	go func() {
		r, _ := n.waitForReport(ctx, chat, a)
		out <- r
	}()
	must(t, n.update(func(d *db) error { v := d.Local[other]; v.Sequence++; d.Local[other] = v; return nil }))
	select {
	case <-out:
		t.Fatal("returned an unrelated update or unverified attachment")
	case <-time.After(20 * time.Millisecond):
	}
	must(t, n.update(func(d *db) error {
		v := d.Local[id]
		v.Attachments[0].Ready = true
		d.Local[id] = v
		return nil
	}))
	if r := <-out; r.WaitStatus != "updated" || r.ID != id || r.Attachments[0].Path != n.filePath(id, f) {
		t.Fatal("missing same-task result or local file", r)
	}
	after = 2
	v, err := n.invoke(ctx, "status", chat, a)
	must(t, err)
	if v.(reportWaitResult).WaitStatus != "timeout" {
		t.Fatal("old report returned as new", v)
	}
	after = 3
	if _, err = n.invoke(ctx, "status", chat, a); err == nil {
		t.Fatal("accepted a future cursor")
	}
}

func TestMCPWaitCanBeCancelledWithoutBlockingOtherRequests(t *testing.T) {
	n := testNode(t)
	chat, id, token := uuid(), uuid(), secret()
	must(t, n.update(func(d *db) error {
		d.Local[id] = newOriginTask(id, chat, "host", "preview", "running")
		return nil
	}))
	called := make(chan struct{})
	handler := n.serveLocal(token, func() {})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/call" {
			close(called)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	must(t, saveJSON(filepath.Join(n.dir, "service.json"), endpoint{server.URL, token, 1}))
	input, requests := io.Pipe()
	output, replies := io.Pipe()
	finished := make(chan error, 1)
	go func() { finished <- mcp(n.dir, input, replies); replies.Close() }()
	defer func() { requests.Close(); output.Close(); <-finished }()
	enc, dec := json.NewEncoder(requests), json.NewDecoder(output)
	encode := func(v fields) { t.Helper(); must(t, enc.Encode(v)) }
	encode(fields{"id": 1, "method": "tools/call", "params": fields{"name": "status", "_meta": fields{"threadId": chat}, "arguments": fields{"taskId": id, "waitSeconds": 30}}})
	select {
	case <-called:
	case <-time.After(3 * time.Second):
		t.Fatal("status wait did not start")
	}
	encode(fields{"id": 2, "method": "ping"})
	var ping struct{ ID int }
	must(t, dec.Decode(&ping))
	if ping.ID != 2 {
		t.Fatal("pending wait blocked ping")
	}
	encode(fields{"method": "notifications/cancelled", "params": fields{"requestId": 1}})
	var wait struct {
		ID     int
		Result struct{ IsError bool }
	}
	must(t, dec.Decode(&wait))
	if wait.ID != 1 || !wait.Result.IsError {
		t.Fatal("cancelled wait returned a report", wait)
	}
}
