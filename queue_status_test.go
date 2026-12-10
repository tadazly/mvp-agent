package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQueueInspectionIsReadOnlyAndBoundToOriginalPeerChatAndTask(t *testing.T) {
	h, c, hub, l := pairTest(t)
	peer := digest(l.Token)
	a, b := uuid(), uuid()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, chat := range []string{a, b} {
		_, err := c.send(chat, args{Text: "review", Key: "review", Mode: "queue"})
		must(t, err)
	}
	client, _ := c.view()
	for _, m := range client.Outbox {
		must(t, h.accept(peer, m))
	}
	id := client.Outbox[0].Task
	must(t, h.update(func(d *db) error {
		v := d.Tasks[id]
		v.Task.LastQueueRecovery = &queueRecovery{Event: uuid(), Turn: uuid(), To: "dispatcher", At: time.Now().UTC()}
		d.Tasks[id] = v
		d.Pending[0].Attempted, d.Pending[0].Admitted = true, true
		d.Pending[0].ObservedTurn = uuid()
		d.emit(v, "worker", "dispatcher", "another", "")
		return nil
	}))
	d, changed := h.view()
	_, localChanged := c.view()
	query := args{Task: id, InspectQueue: true}
	value, err := c.invoke(ctx, "status", a, query)
	must(t, err)
	r := value.(queueResult)
	if r.Host == nil || r.HostError != "" || r.Host.ID != id || r.Host.Dispatcher == nil ||
		r.Host.Dispatcher.Count != 2 || r.Host.Dispatcher.Event != d.Pending[0].Event.ID ||
		r.Host.Dispatcher.Stage != "awaiting_turn_end" || r.Local.Dispatcher != nil ||
		r.Host.Recovery == nil || r.Host.Recovery.Turn != "" {
		t.Fatal("incorrect or overexposed queue diagnostics", r)
	}
	v, err := h.invoke(ctx, "status", hub, query)
	must(t, err)
	if v.(queueResult).Local.Recovery.Turn == "" {
		t.Fatal("redaction mutated local task")
	}
	if _, err := c.invoke(ctx, "status", b, query); !errors.Is(err, errAccess) {
		t.Fatal("another local chat read the task")
	}
	if err := post(ctx, pinned(l), l.URL, "/v1/queue/status", l.Token, queueQuery{id, b}, nil); err == nil {
		t.Fatal("forged origin")
	}
	if _, err := h.hostQueue(digest(secret()), queueQuery{id, a}); !errors.Is(err, errAccess) {
		t.Fatal("foreign peer")
	}
	if _, err := c.invoke(ctx, "status", a, args{Task: id, InspectQueue: true, Resume: true}); err == nil {
		t.Fatal("mutating inspection")
	}
	select {
	case <-changed:
		t.Fatal("inspection changed host state")
	case <-localChanged:
		t.Fatal("inspection changed origin state")
	default:
	}
	must(t, h.lan.server.Close())
	v, err = c.invoke(ctx, "status", a, query)
	must(t, err)
	if result := v.(queueResult); result.Host != nil || result.HostError == "" || result.ID != id {
		t.Fatal("host failure confused with an empty queue")
	}
}
