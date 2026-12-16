package main

import (
	"context"
	"net/http"
	"testing"
)

func TestReenrollRotatesOnlyRevokedHostCredential(t *testing.T) {
	ctx := context.Background()
	h, c, hub, first := pairTest(t)
	thread := uuid()
	issue := func() args {
		v, err := h.host(ctx, hub, args{})
		must(t, err)
		return args{Code: v.(fields)["code"].(string)}
	}
	before := issue()
	old := digest(first.Token)
	job := uuid()
	must(t, h.accept(old, submission{ID: uuid(), New: true, Task: job, Origin: thread, Text: "private task"}))
	_, err := h.host(ctx, hub, args{RevokePeerID: old})
	must(t, err)
	if _, err = c.pair(ctx, thread, before); err == nil {
		t.Fatal("pre-revocation invitation renewed device")
	}
	next := issue()
	out, err := c.pair(ctx, thread, next)
	must(t, err)
	fresh := out.(fields)["peerId"].(string)
	if fresh == old {
		t.Fatal("re-enabled revoked credential")
	}
	if err = post(ctx, pinned(first), first.URL, "/v1/files", first.Token, struct{}{}, nil); err == nil {
		t.Fatal("old bearer still authorized")
	}
	if _, err = h.hostQueue(fresh, queueQuery{job, thread}); err == nil {
		t.Fatal("re-enrollment inherited old tasks")
	}
	if _, err = testNode(t).pair(ctx, uuid(), next); err == nil {
		t.Fatal("invitation replay by another device")
	}
	must(t, c.update(func(d *db) error { d.Hosts[first.Pin] = pairedHost{Link: first}; return nil }))
	for _, code := range []args{next, issue()} {
		v, err := c.pair(ctx, thread, code)
		must(t, err)
		if v.(fields)["peerId"] != fresh {
			t.Fatal("retry lost new binding")
		}
	}
	snap, _ := h.view()
	if snap.Peers[old] || !snap.Peers[fresh] {
		t.Fatal("wrong revocation state")
	}
	if rejectionReason(submission{}, &httpFailure{http.StatusConflict, rotateCredential}) != "" {
		t.Fatal("unexpected send failure classification")
	}
}
