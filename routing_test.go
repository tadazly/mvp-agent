package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func testNode(t testing.TB) *node {
	t.Helper()
	dir := t.TempDir()
	s, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = atomicFile(filepath.Join(dir, "device.key"), []byte(secret())); err != nil {
		t.Fatal(err)
	}
	return &node{store: s, dir: dir}
}
func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func pairTest(t testing.TB) (*node, *node, string, link) {
	t.Helper()
	// The test dispatcher is a fresh identity, never the operator's live one.
	t.Setenv(inheritFromEnv, "")
	host, client := testNode(t), testNode(t)
	hub := uuid()
	out, err := host.host(context.Background(), hub, args{Listen: "127.0.0.1:0", Workspace: host.dir})
	must(t, err)
	t.Cleanup(func() {
		if host.lan != nil {
			host.lan.server.Close()
		}
	})
	code := out.(fields)["code"].(string)
	thread := uuid()
	_, err = client.pair(context.Background(), thread, args{Code: code})
	must(t, err)
	_, err = client.pair(context.Background(), thread, args{Code: code})
	must(t, err)
	_, err = testNode(t).pair(context.Background(), uuid(), args{Code: code})
	if err == nil {
		t.Fatal("second device reused invitation")
	}
	d, _ := client.view()
	return host, client, hub, d.Hosts[d.defaultHost(thread)].Link
}

func TestTwoOriginsOnOnePairedDevice(t *testing.T) {
	h, c, hub, l := pairTest(t)
	peer := digest(l.Token)
	a, b := uuid(), uuid()
	requests := []struct{ thread, goal string }{{a, "alpha"}, {b, "bravo"}}
	var wg sync.WaitGroup
	for _, v := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.send(v.thread, args{Text: v.goal, Key: "same-key"})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	snap, _ := c.view()
	if len(snap.Outbox) != 2 {
		t.Fatal("concurrent request lost")
	}
	taskByOrigin := map[string]string{}
	for _, m := range snap.Outbox {
		taskByOrigin[m.Origin] = m.Task
		must(t, h.accept(peer, m))
		must(t, h.accept(peer, m))
		before := m
		m.Text = "changed"
		if !errors.Is(h.accept(peer, m), errRequest) {
			t.Fatal("changed request reused its ID")
		}
		_, err := c.send(before.Origin, args{Text: before.Text, Key: "same-key"})
		must(t, err)
	}
	aid, bid := taskByOrigin[a], taskByOrigin[b]
	if aid == bid {
		t.Fatal("origins share a task")
	}
	hd, _ := h.view()
	if len(hd.Pending) != 2 || len(hd.Tasks) != 2 {
		t.Fatal("duplicate task or delivery")
	}
	for _, p := range hd.Pending {
		if p.Thread != hub {
			t.Fatal("dispatch did not converge")
		}
	}
	if _, err := c.invoke(context.Background(), "status", b, args{Task: aid}); !errors.Is(err, errAccess) {
		t.Fatal("foreign status")
	}
	if _, err := c.send(b, args{Task: aid, Text: "cross", Key: "wrong"}); !errors.Is(err, errAccess) {
		t.Fatal("foreign follow-up")
	}
	if err := h.accept(peer, submission{ID: uuid(), Origin: b, Task: aid, Text: "cross"}); !errors.Is(err, errAccess) {
		t.Fatal("forged origin")
	}
	if err := h.accept(digest(secret()), submission{ID: uuid(), Origin: a, Task: aid, Text: "cross"}); !errors.Is(err, errAccess) {
		t.Fatal("foreign peer")
	}
	wa, wb := uuid(), uuid()
	must(t, h.update(func(d *db) error {
		for id, work := range map[string]string{aid: wa, bid: wb} {
			v := d.Tasks[id]
			v.Task.Worker = work
			d.Tasks[id] = v
		}
		return nil
	}))
	if _, err := h.send(wb, args{Task: aid, Text: "wrong worker", Key: "wrong"}); err == nil {
		t.Fatal("foreign worker published result")
	}
	for _, id := range []string{bid, aid} {
		_, err := h.send(hub, args{Task: id, Text: "result " + id, Key: "result", State: "done"})
		must(t, err)
	}
	hd, _ = h.view()
	for _, p := range hd.Pending {
		if p.Peer == "" {
			continue
		}
		must(t, c.receive(l, p.Event))
		must(t, c.receive(l, p.Event))
		must(t, h.removeDelivery(p.Event.ID, digest(secret())))
		data, _ := h.view()
		if len(data.Pending) != 4 {
			t.Fatal("foreign acknowledgment consumed another device's event")
		}
	}
	reloaded, err := openStore(c.dir)
	must(t, err)
	cc, _ := reloaded.view()
	if len(cc.Pending) != 2 {
		t.Fatalf("got %d returns after restart", len(cc.Pending))
	}
	for _, p := range cc.Pending {
		if taskByOrigin[p.Thread] != p.Event.Task || p.Event.Text != "result "+p.Event.Task || cc.Local[p.Event.Task].State != "done" {
			t.Fatal("misdirected replay")
		}
	}
	orphan := envelope{ID: uuid(), Task: uuid(), From: "dispatcher", To: "origin", State: "done", Text: "unexpected"}
	if !errors.Is(c.receive(l, orphan), errAccess) {
		t.Fatal("injected unregistered task")
	}
}

func TestSSEOfflineReplayAndPin(t *testing.T) {
	h, c, hub, l := pairTest(t)
	origin := uuid()
	_, err := c.send(origin, args{Text: "example", Key: "new"})
	must(t, err)
	cd, _ := c.view()
	m := cd.Outbox[0]
	wrong := l
	wrong.Pin = digest("incorrect")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if post(ctx, pinned(wrong), wrong.URL, "/v1/send", wrong.Token, m, nil) == nil {
		t.Fatal("accepted incorrect host fingerprint")
	}
	must(t, post(ctx, pinned(l), l.URL, "/v1/send", l.Token, m, nil))
	_, err = h.send(hub, args{Task: m.Task, Text: "offline result", State: "done", Key: "response"})
	must(t, err)
	// Restart the receiver before opening its event stream.
	s, err := openStore(c.dir)
	must(t, err)
	receiver := &node{dir: c.dir, store: s}
	sub, cancelSub := context.WithCancel(ctx)
	defer cancelSub()
	done := make(chan error, 1)
	go func() { done <- receiver.subscribe(sub, l) }()
	for {
		hd, ch := h.view()
		acked := true
		for _, p := range hd.Pending {
			if p.Peer != "" {
				acked = false
			}
		}
		if acked {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("missing SSE acknowledgment")
		case <-ch:
		}
	}
	cancelSub()
	<-done
	cd, _ = receiver.view()
	if len(cd.Pending) != 1 || cd.Pending[0].Thread != origin || cd.Local[m.Task].Last != "offline result" {
		t.Fatal("offline return not persisted on original chat")
	}
}
func TestOnlyDispatcherCanForkInsideWorkspace(t *testing.T) {
	h, _, hub, _ := pairTest(t)
	if _, err := h.invoke(context.Background(), "history", uuid(), args{}); err == nil {
		t.Fatal("foreign history access")
	}
	outside := t.TempDir()
	if _, err := h.invoke(context.Background(), "history", hub, args{Workspace: outside}); err == nil {
		t.Fatal("history outside configured workspace")
	}
	if _, err := h.invoke(context.Background(), "work", hub, args{Workspace: outside, Task: uuid()}); err == nil {
		t.Fatal("worker escaped workspace")
	}
	link := filepath.Join(h.dir, "outside")
	if os.Symlink(outside, link) == nil {
		if _, err := allowedDir(h.dir, link); err == nil {
			t.Fatal("symlink escaped scope")
		}
	}
	if _, err := h.host(context.Background(), uuid(), args{Stop: true}); err == nil {
		t.Fatal("foreign dispatcher stop")
	}
	if _, err := h.host(context.Background(), uuid(), args{Workspace: h.dir}); err == nil {
		t.Fatal("implicit dispatcher replacement")
	}
}
func TestMCPRejectsSpoofedIdentity(t *testing.T) {
	call := func(raw string) error {
		_, err := mcpTool(context.Background(), t.TempDir(), json.RawMessage(raw))
		return err
	}
	if call(`{"name":"status","arguments":{"threadId":"00000000-0000-4000-a000-000000000000"}}`) == nil {
		t.Fatal("accepted identity in tool arguments")
	}
	if call(`{"name":"status","_meta":{"threadId":"00000000-0000-4000-a000-000000000000"},"arguments":{"threadId":"00000000-0000-4000-a000-111111111111"}}`) == nil {
		t.Fatal("caller could override its identity")
	}
}

func TestInterruptedWorkerReturnsOnceToItsDispatcher(t *testing.T) {
	n := testNode(t)
	hub, worker, id := uuid(), uuid(), uuid()
	original := delivery{Thread: worker, Event: envelope{ID: uuid(), Task: id, To: "worker"}}
	must(t, n.update(func(d *db) error {
		d.Host.Dispatcher = hub
		d.Tasks[id] = assignment{Task: task{ID: id, Worker: worker, State: "running"}, Peer: digest(secret())}
		d.Pending = []delivery{original}
		return nil
	}))
	must(t, n.interruptedWork(original, "interrupted"))
	must(t, n.interruptedWork(original, "interrupted"))
	reopened, err := openStore(n.dir)
	must(t, err)
	d, _ := reopened.view()
	if len(d.Pending) != 2 || d.Pending[0].Event.Mode != "status_only" || d.Pending[1].Thread != hub || d.Pending[1].Event.Task != id || d.Tasks[id].Task.Worker != worker || !d.Tasks[id].WorkerPaused {
		t.Fatal("interrupted work lost its binding or generated duplicate reports")
	}
}

func TestStopAfterServiceProcessAlreadyExited(t *testing.T) {
	n := testNode(t)
	path := filepath.Join(n.dir, "service.json")
	must(t, saveJSON(path, endpoint{"http://127.0.0.1:0", secret(), 1}))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	must(t, stopNode(ctx, n.dir))
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale endpoint not cleared")
	}
	must(t, stopNode(ctx, n.dir))
}
