package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDispatchPolicyBindingAndReview(t *testing.T) {
	h, _, hub, l := pairTest(t)
	ctx := context.Background()
	id, chat := uuid(), uuid()
	peer := digest(l.Token)
	_, err := h.invoke(ctx, "host", hub, args{DispatchMode: workerRequired})
	must(t, err)
	if _, err = h.invoke(ctx, "host", chat, args{DispatchMode: "manual"}); err == nil {
		t.Fatal("foreign policy change")
	}
	_, err = h.invoke(ctx, "host", hub, args{})
	must(t, err)
	s, err := openStore(h.dir)
	must(t, err)
	d, _ := s.view()
	if d.Host.DispatchMode != workerRequired {
		t.Fatal("lost policy on reissue")
	}
	must(t, h.accept(peer, submission{ID: uuid(), Origin: chat, Task: id, New: true, Text: "task", PreferSteer: true}))
	worker := uuid()
	h.runtime.current = queueWire(t, func(method string, p fields) fields {
		switch method {
		case "thread/read":
			return fields{"thread": fields{"id": hub, "status": fields{"type": "idle"}}}
		case "thread/start":
			return fields{"thread": fields{"id": worker}}
		case "thread/name/set":
		case "thread/queue/add":
			text := p["input"].([]any)[0].(map[string]any)["text"].(string)
			if !strings.Contains(text, "独立派工模式") {
				t.Error("missing dispatch policy")
			}
		default:
			t.Error(method)
		}
		return fields{}
	})
	d, _ = h.view()
	_, err = h.deliver(ctx, d.Pending[0])
	must(t, err)
	d, _ = h.view()
	if r := d.Tasks[id].Deliveries[0]; r.Stage != "pending" || r.Reason != "idle" {
		t.Fatal(r)
	}
	_, err = h.deliver(ctx, d.Pending[0])
	must(t, err)
	for _, state := range []string{"running", "done"} {
		if _, err = h.invoke(ctx, "send", hub, args{Key: uuid(), Task: id, Text: "busy", State: state, Mode: "status_only"}); err == nil {
			t.Fatal("unbound task", state)
		}
	}
	for i := 1; i <= 4; i++ {
		_, err = h.hostControl(ctx, peer, chat, args{Task: id, Text: "scope", Key: uuid(), To: "dispatcher", Mode: "steer"})
		must(t, err)
	}
	must(t, h.accept(peer, submission{ID: uuid(), Origin: chat, Task: id, Text: "separate turn"}))
	d, _ = h.view()
	if len(d.Tasks[id].Deliveries) != 6 || d.Tasks[id].Deliveries[0].Stage != "admitted" || d.Tasks[id].Task.OriginUpdates[1].DeliveryStatus != "pending" {
		t.Fatal("wrong delivery stages")
	}
	if _, err = h.invoke(ctx, "work", hub, args{Task: id}); err == nil {
		t.Fatal("stale revision")
	}
	for range 2 {
		v, err := h.invoke(ctx, "work", hub, args{Task: id, OriginRevision: 5})
		must(t, err)
		if v.(fields)["workerThreadId"] != worker {
			t.Fatal("lost worker")
		}
	}
	must(t, h.update(func(d *db) error {
		d.Pending[1].Attempted = true
		d.Pending[2].Event.Files = []fileRef{{ID: uuid()}}
		return nil
	}))
	if _, err = h.invoke(ctx, "status", chat, args{Task: id, ReviewedRevision: 5}); !errors.Is(err, errAccess) {
		t.Fatal("foreign review")
	}
	_, err = h.invoke(ctx, "status", hub, args{Task: id, ReviewedRevision: 3})
	must(t, err)
	d, _ = h.view()
	if len(d.Pending) != 7 || d.Tasks[id].Task.OriginUpdates[2].DeliveryStatus != "reviewed" {
		t.Fatal("partial review lost messages")
	}
	_, err = h.invoke(ctx, "send", hub, args{Key: uuid(), Task: id, Text: "ok", State: "done", OriginRevision: 5, Mode: "status_only"})
	must(t, err)
	d, _ = h.view()
	snap := d.queueSnapshot(d.Tasks[id].Task, true)
	if snap.ReviewedRevision != 5 || !*snap.WorkerBound || snap.Dispatcher.Count != 4 || !snap.validHost(id) || snap.Deliveries[4].Stage != "reviewed" || snap.Deliveries[5].Mode != "queue" {
		t.Fatal("unsafe review", snap)
	}
}

func TestPermanentRejectionDoesNotBlockNextMessage(t *testing.T) {
	h, c, _, l := pairTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id, chat := uuid(), uuid()
	must(t, h.accept(digest(l.Token), submission{ID: uuid(), Origin: chat, Task: id, New: true, Text: "task"}))
	must(t, c.update(func(d *db) error { d.Local[id] = newOriginTask(id, chat, l.Pin, "task", "accepted"); return nil }))
	a := args{Task: id, Text: "worker only", Key: "one", To: "worker"}
	_, err := c.invoke(ctx, "send", chat, a)
	must(t, err)
	_, err = c.invoke(ctx, "send", chat, args{Task: id, Text: "to dispatcher", Key: "two", Mode: "queue"})
	must(t, err)
	done := make(chan struct{})
	go func() { defer close(done); c.sendOutbox(ctx, l) }()
	d := waitState(t, c, func(d db) bool { return len(d.Outbox) == 0 })
	cancel()
	<-done
	hd, _ := h.view()
	if len(d.Rejected) != 1 || d.Local[id].Rejected[0].Reason != "worker_unbound" || len(hd.Pending) != 2 || hd.Pending[1].Event.Text != "to dispatcher" {
		t.Fatal("wrong rejection or blocked delivery")
	}
	s, err := openStore(c.dir)
	must(t, err)
	v, err := (&node{store: s}).invoke(context.Background(), "send", chat, a)
	must(t, err)
	if v.(controlResult).Status != "rejected" {
		t.Fatal("false retry success", v)
	}
	for _, e := range []error{context.DeadlineExceeded, &httpFailure{http.StatusServiceUnavailable, "offline"}, &httpFailure{http.StatusTooManyRequests, "slow"}} {
		if rejectionReason(submission{}, e) != "" {
			t.Fatal("transient failure dropped", e)
		}
	}
}

func TestRecentErrorsExcludeOldDisconnects(t *testing.T) {
	dir := t.TempDir()
	log := time.Now().Add(-2*time.Hour).Format("2006/01/02 15:04:05") + " old\n" + time.Now().Format("2006/01/02 15:04:05") + " new\n"
	must(t, os.WriteFile(filepath.Join(dir, "service.log"), []byte(log), 0600))
	v, err := serviceInfo(dir)
	must(t, err)
	if r := v.(fields)["recentErrors"].([]string); len(r) != 1 || !strings.HasSuffix(r[0], "new") {
		t.Fatal(r)
	}
}
