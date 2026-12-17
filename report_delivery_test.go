package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func reportPair(t *testing.T) (*node, *node, string, link, string) {
	t.Helper()
	host, origin, dispatcher, l := pairTest(t)
	id, chat := uuid(), uuid()
	must(t, host.update(func(d *db) error {
		v := newTask(id, chat, "test task", "running")
		v.Worker = uuid()
		d.Tasks[id] = assignment{Task: v, Peer: digest(l.Token)}
		return nil
	}))
	must(t, origin.update(func(d *db) error {
		d.Local[id] = newOriginTask(id, chat, l.Pin, "test task", "running")
		return nil
	}))
	return host, origin, dispatcher, l, id
}

// Read the durable result without waiting for the simulated remote client.
func reportSend(t *testing.T, h *node, dispatcher string, a args) controlResult {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	v, err := h.invoke(ctx, "send", dispatcher, a)
	must(t, err)
	return v.(controlResult)
}

func TestImportantReportsWakeChat(t *testing.T) {
	h, _, hub, _, id := reportPair(t)
	for _, tc := range []struct {
		state, kind, text, summary string
		requested, notify          bool
	}{
		{"running", "progress", "正在编译", "", false, false},
		{"running", "", "已接单", "", false, false},
		{"done", "", "result", "", false, true},
		{"failed", "", "result", "", false, true},
		{"needs_input", "", "result", "", false, true},
		{"paused", "", "result", "", false, true},
		{"running", "completed", "result", "", false, true},
		{"running", "submitted", "result", "", false, true},
		{"running", "blocked", "result", "", false, true},
		{"running", "needs_input", "result", "", false, true},
		{"running", "", "代码已提交", "", false, true},
		{"running", "", "details", "预览可复验", false, true},
		{"running", "", "请确认下一步", "", false, true},
		{"running", "", "出现阻塞", "", false, true},
		{"done", "", "任务完成", "", true, false},
		{"running", "submitted", "代码已推送", "", true, false},
	} {
		a := args{Task: id, Key: uuid(), State: tc.state, Mode: "status_only", ReportKind: tc.kind, Text: tc.text, Summary: tc.summary, SilentByRequest: tc.requested}
		before, _ := h.view()
		for range 2 {
			got := reportSend(t, h, hub, a)
			if tc.notify && (got.Mode != "steer" || got.Status != "pending" || got.Report == nil) ||
				!tc.notify && (got.Mode != "status_only" || got.Status != "recorded" || got.Report != nil) {
				t.Fatalf("%+v: %+v", tc, got)
			}
		}
		d, _ := h.view()
		if d.Tasks[id].Task.Sequence != before.Tasks[id].Task.Sequence+1 || (d.Pending[len(d.Pending)-1].Event.Mode == "steer") != tc.notify {
			t.Fatal("lost protection or duplicate report", tc)
		}
	}
	for _, a := range []args{{Task: id, Text: "demo", Key: uuid(), SilentByRequest: true}, {Task: id, Text: "demo", Key: uuid(), ReportKind: "unknown"}} {
		if _, err := h.invoke(t.Context(), "send", hub, a); err == nil {
			t.Fatal("accepted invalid report flags")
		}
	}
	d, _ := h.view()
	worker := d.Tasks[id].Task.Worker
	_, err := h.send(worker, args{Task: id, Text: "blocked", ReportKind: "blocked", Mode: "status_only", Key: uuid()})
	must(t, err)
	d, _ = h.view()
	if p := d.Pending[len(d.Pending)-1]; p.Thread != hub || p.Steer == nil {
		t.Fatal("worker blocker did not alert dispatcher")
	}
}

func disconnectedRPC(t *testing.T, method string) *wire {
	t.Helper()
	req, in := io.Pipe()
	out, resp := io.Pipe()
	w := &wire{in: in, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
	go w.read(out)
	go func() {
		defer req.Close()
		defer resp.Close()
		var call struct{ Method string }
		if err := json.NewDecoder(req).Decode(&call); err != nil || call.Method != method {
			t.Errorf("expected %s got %s err=%v", method, call.Method, err)
		}
	}()
	t.Cleanup(func() { in.Close(); <-w.done })
	return w
}

func TestReportDisconnectedRecovery(t *testing.T) {
	host, origin, dispatcher, l, id := reportPair(t)
	a := args{Task: id, Key: uuid(), State: "done", Mode: "status_only", Text: "result"}
	start := reportSend(t, host, dispatcher, a)
	hd, _ := host.view()
	e := hd.Pending[0].Event
	if start.Report.Event != e.ID {
		t.Fatal("wire id mismatch")
	}
	must(t, origin.receiveReport(l, e, true))
	must(t, origin.receiveReport(l, e, true))
	key := receivedKey(l.Pin, e.ID)
	flush := func(stage string) {
		t.Helper()
		d, _ := origin.view()
		ack := d.OriginAcks[key]
		if ack.Status != stage || !ack.Tracked {
			t.Fatal(ack)
		}
		must(t, origin.sendOriginAck(t.Context(), l, key, ack))
	}
	check := func(stage string) reportDelivery {
		t.Helper()
		r := reportSend(t, host, dispatcher, a)
		if r.Status != stage || r.Mode != "steer" || r.Report == nil || r.Report.Stage != stage || r.Report.Sequence != 1 {
			t.Fatal("wrong stage", stage, r)
		}
		v, err := host.invoke(t.Context(), "status", dispatcher, args{Task: id})
		must(t, err)
		if h := v.(task).ReportDeliveries; len(h) != 1 || h[0] != *r.Report {
			t.Fatal("inconsistent history", h)
		}
		return *r.Report
	}
	flush("received")
	check("received")
	origin.runtime.current = disconnectedRPC(t, "thread/read")
	d, _ := origin.view()
	_, err := origin.deliver(t.Context(), d.deliveryHeads()[0])
	must(t, err)
	flush("queued")
	if r := check("queued"); r.Reason != "disconnected" {
		t.Fatal(r)
	}
	origin.runtime.current = disconnectedRPC(t, "thread/queue/add")
	d, _ = origin.view()
	p := d.deliveryHeads()[0]
	_, err = origin.deliver(t.Context(), p)
	if !errors.Is(err, errAppServerDisconnected) {
		t.Fatal(err)
	}
	must(t, origin.reportQueueError(p, err))
	flush("delayed")
	r := check("delayed")
	if r.Reason != "disconnected" {
		t.Fatal(r)
	}
	must(t, host.acknowledgeDelivery("stranger", originAck{ID: e.ID, Status: "admitted", Tracked: true}))
	check("delayed")
	must(t, host.alertReports(r.UpdatedAt.Add(reportAlertDelay-time.Second)))
	hd, _ = host.view()
	if len(hd.Pending) != 0 {
		t.Fatal("premature alert")
	}
	must(t, host.alertReports(r.UpdatedAt.Add(reportAlertDelay)))
	s, err := openStore(host.dir)
	must(t, err)
	restarted := &node{store: s, dir: host.dir}
	must(t, restarted.alertReports(r.UpdatedAt.Add(time.Hour)))
	hd, _ = restarted.view()
	if len(hd.Pending) != 1 || hd.Pending[0].Thread != dispatcher || hd.Pending[0].Event.From != "delivery" || !strings.Contains(hd.Pending[0].Event.Text, "断开") || hd.Tasks[id].Task.Sequence != 1 {
		t.Fatal("missing or duplicated warning")
	}
	s, err = openStore(origin.dir)
	must(t, err)
	origin = &node{store: s, dir: origin.dir}
	origin.runtime.current = queueWire(t, func(method string, params fields) fields {
		switch method {
		case "thread/queue/list", "thread/turns/list":
			return fields{"data": []fields{}}
		case "thread/queue/add":
			if params["clientUserMessageId"] != p.Event.ID {
				t.Error("changed queue identity")
			}
		default:
			t.Error(method)
		}
		return fields{}
	})
	d, _ = origin.view()
	_, err = origin.deliver(t.Context(), d.deliveryHeads()[0])
	must(t, err)
	flush("admitted")
	must(t, host.acknowledgeDelivery(digest(l.Token), originAck{ID: e.ID, Tracked: true, Status: "delayed", Reason: "queue_error"}))
	if r = check("admitted"); r.Reason != "" || r.AlertedAt.IsZero() {
		t.Fatal(r)
	}
	hd, _ = host.view()
	if len(hd.OpenReports) != 0 || len(hd.Pending) != 0 {
		t.Fatal("settled report still tracked or stale alert still queued")
	}
}

func TestReportAlertsRespectPausesAndGroupOutstanding(t *testing.T) {
	h, _, hub, l, id := reportPair(t)
	peer := digest(l.Token)
	now := time.Now().UTC().Add(time.Hour)
	send := func() string {
		r := reportSend(t, h, hub, args{Task: id, Key: uuid(), Mode: "queue", Text: "test"})
		return r.Report.Event
	}
	first, second := send(), send()
	paused := send()
	must(t, h.acknowledgeDelivery(peer, originAck{ID: paused, Tracked: true, Status: "queued", Detail: "此任务已暂停通知，恢复后处理"}))
	must(t, h.update(func(d *db) error {
		job := d.Tasks[id]
		job.Task.NotificationsPaused = true
		d.Tasks[id] = job
		return nil
	}))
	must(t, h.alertReports(now))
	d, _ := h.view()
	if len(d.Pending) != 2 {
		t.Fatal("alert during manual pause")
	}
	must(t, h.resumeNotifications(hub, id))
	must(t, h.alertReports(now))
	d, _ = h.view()
	if len(d.Pending) != 3 || !strings.Contains(d.Pending[2].Event.Text, "2 条回报") {
		t.Fatal("failed to group alerts")
	}
	later := send()
	must(t, h.alertReports(now))
	d, _ = h.view()
	if len(d.Pending) != 4 {
		t.Fatal("warned repeatedly for a single outage")
	}
	for _, event := range []string{first, second, later} {
		must(t, h.acknowledgeDelivery(peer, originAck{ID: event, Tracked: true, Status: "admitted"}))
	}
	must(t, h.alertReports(now))
	d, _ = h.view()
	if len(d.Pending) != 0 || len(d.OpenReports) != 1 {
		t.Fatal("late alert for paused or recovered report")
	}
}

func TestReportQueueAdmissionAndLegacy(t *testing.T) {
	h, c, hub, l, id := reportPair(t)
	for _, tracked := range []bool{false, true} {
		a := args{Task: id, Key: uuid(), Text: "demo", Mode: "queue"}
		r := reportSend(t, h, hub, a)
		d, _ := h.view()
		e := d.Pending[0].Event
		must(t, c.receiveReport(l, e, tracked))
		if !tracked {
			must(t, h.acknowledgeDelivery(digest(l.Token), originAck{ID: e.ID}))
			if r = reportSend(t, h, hub, a); r.Status != "queued" || r.Report.Stage != "legacy_queued" || r.Notification == "" {
				t.Fatal(r)
			}
			continue
		}
		d, _ = c.view()
		p := d.Pending[len(d.Pending)-1]
		key := receivedKey(l.Pin, e.ID)
		early := d.OriginAcks[key]
		must(t, c.markEvent(p.Event.ID, true))
		must(t, c.sendOriginAck(t.Context(), l, key, early))
		d, _ = c.view()
		if d.OriginAcks[key].Status != "admitted" {
			t.Fatal("in-flight ack lost admission")
		}
		must(t, c.sendOriginAck(t.Context(), l, key, d.OriginAcks[key]))
		if r = reportSend(t, h, hub, a); r.Status != "admitted" {
			t.Fatal(r)
		}
	}
}
