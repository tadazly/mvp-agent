package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func waitState(t *testing.T, n *node, check func(db) bool) db {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		d, changed := n.view()
		if check(d) {
			return d
		}
		select {
		case <-changed:
		case <-timeout:
			t.Fatal("timed out waiting for routed task")
		}
	}
}

func TestSimultaneousHostRoutes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	first, client, hubA, a := pairTest(t)
	second := testNode(t)
	hubB, origin, other := uuid(), uuid(), uuid()
	send := func(thread string, args args) controlResult {
		t.Helper()
		r, err := client.invoke(ctx, "send", thread, args)
		must(t, err)
		return r.(controlResult)
	}
	start := args{Text: "first order", Key: "first"}
	old := send(origin, start)
	v, err := second.host(ctx, hubB, args{Workspace: second.dir, Listen: "127.0.0.1:0"})
	must(t, err)
	t.Cleanup(func() { second.lan.server.Close() })
	_, err = client.pair(ctx, other, args{Code: v.(fields)["code"].(string), Name: "second"})
	must(t, err)
	d, _ := client.view()
	b := d.Hosts[d.ChatHosts[other]].Link
	if old.HostID != a.Pin || d.defaultHost(origin) != a.Pin || b.Pin == a.Pin {
		t.Fatal("another chat switched origin")
	}
	if _, err = client.send(uuid(), args{Text: "ambiguous", Key: "ambiguous"}); err == nil {
		t.Fatal("guessed a target for an unbound chat")
	}
	selected, err := client.pair(ctx, origin, args{HostID: b.Pin})
	must(t, err)
	if selected.(fields)["hostId"] != b.Pin {
		t.Fatal("wrong selected host")
	}
	if replay := send(origin, start); replay.Task != old.Task || replay.HostID != a.Pin {
		t.Fatal("retry moved original order")
	}
	newB := send(origin, args{Text: "second order", Key: "second"})
	explicitA := send(origin, args{Text: "one-off order", Key: "third", HostID: a.Pin})
	otherB := send(other, args{Text: "separate chat", Key: "second"})
	if newB.HostID != b.Pin || explicitA.HostID != a.Pin || otherB.HostID != b.Pin {
		t.Fatal("explicit or default host ignored")
	}
	if _, err = client.invoke(ctx, "send", origin, args{Task: old.Task, HostID: b.Pin, Text: "move it", Key: "move"}); err == nil {
		t.Fatal("old task was retargetable")
	}
	reopened, err := openStore(client.dir)
	must(t, err)
	client = &node{store: reopened, dir: client.dir}
	var wg sync.WaitGroup
	for _, run := range []func(context.Context){client.outgoing, client.events, client.transferFiles} {
		wg.Add(1)
		go func() { defer wg.Done(); run(ctx) }()
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	waitState(t, first, func(d db) bool { return len(d.Tasks) == 2 })
	waitState(t, second, func(d db) bool { return len(d.Tasks) == 2 })
	wa := uuid()
	must(t, first.update(func(d *db) error { v := d.Tasks[old.Task]; v.Task.Worker = wa; d.Tasks[old.Task] = v; return nil }))
	send(origin, args{Task: old.Task, Text: "one more detail", Key: "followup", To: "worker", Mode: "queue"})
	waitState(t, first, func(d db) bool { return len(d.Tasks[old.Task].Task.OriginUpdates) == 1 })
	// Both hosts can independently issue the same wire event ID. Reject a cross-host
	// return before deduplication, and give each local queue item its own identity.
	event := envelope{ID: uuid(), Task: old.Task, From: "dispatcher", To: "origin", Text: "first reply", State: "running"}
	if !errors.Is(client.receive(b, event), errAccess) {
		t.Fatal("foreign host updated first task")
	}
	must(t, client.receive(a, event))
	must(t, client.receive(a, event))
	event.Task, event.Text = newB.Task, "second reply"
	must(t, client.receive(b, event))
	d, _ = client.view()
	if len(d.Pending) != 2 || d.Pending[0].Event.ID == d.Pending[1].Event.ID {
		t.Fatal("two hosts shared a local event identity")
	}
	for _, p := range d.Pending {
		if p.Thread != origin {
			t.Fatal("reply escaped original chat")
		}
	}
	// Make one host unavailable; the other still delivers its result over SSE.
	_, err = first.host(ctx, hubA, args{Stop: true})
	must(t, err)
	send(origin, args{Task: old.Task, Text: "waiting offline", Key: "offline"})
	send(other, args{Task: otherB.Task, Text: "deliver now", Key: "online"})
	waitState(t, second, func(d db) bool {
		return d.Tasks[otherB.Task].Task.Last == "deliver now" || len(d.Tasks[otherB.Task].Task.OriginUpdates) > 0
	})
	_, err = second.send(hubB, args{Task: otherB.Task, Text: "online reply", Key: "reply", State: "done", OriginRevision: 1})
	must(t, err)
	d = waitState(t, client, func(d db) bool { return d.Local[otherB.Task].State == "done" })
	if d.Local[old.Task].Last != "first reply" || d.Local[otherB.Task].Origin != other {
		t.Fatal("incorrect offline routing")
	}
	// A changed address for the same certificate preserves the old task binding.
	v, err = first.host(ctx, hubA, args{Workspace: first.dir, Listen: "127.0.0.1:0"})
	must(t, err)
	_, err = client.pair(ctx, other, args{Code: v.(fields)["code"].(string)})
	must(t, err)
	waitState(t, first, func(d db) bool { return len(d.Tasks[old.Task].Task.OriginUpdates) == 2 })
	waitState(t, client, func(d db) bool { return len(d.Outbox) == 0 })
	d, _ = client.view()
	if len(d.Hosts) != 2 || d.defaultHost(origin) != b.Pin || d.Local[old.Task].HostID != a.Pin {
		t.Fatal("re-pair damaged bindings")
	}
}

func TestMigrateSingleHostWithoutLosingQueues(t *testing.T) {
	dir := t.TempDir()
	l := link{URL: "https://127.0.0.1:43210", Pin: digest("certificate"), Token: secret()}
	origin, id, event := uuid(), uuid(), uuid()
	old := fields{"Link": l, "HostFiles": true, "Local": map[string]task{id: newTask(id, origin, "existing", "queued")},
		"Received": map[string]bool{event: true}, "Outbox": []submission{{ID: uuid(), Origin: origin, Task: id, New: true, Text: "existing"}},
		"Pending": []delivery{{Event: envelope{ID: event, Task: id}, Thread: origin, Admitted: true}}}
	must(t, saveJSON(filepath.Join(dir, "state.json"), old))
	s, err := openStore(dir)
	must(t, err)
	must(t, s.update(func(d *db) error { return nil }))
	s, err = openStore(dir)
	must(t, err)
	d, _ := s.view()
	if d.Link != nil || !d.Hosts[l.Pin].Files || d.Hosts[l.Pin].Link != l || d.defaultHost(origin) != l.Pin || d.Local[id].HostID != l.Pin ||
		!d.Received[receivedKey(l.Pin, event)] || d.Received[event] || len(d.Outbox) != 1 || d.Pending[0].Event.ID != event || !d.Pending[0].Admitted {
		t.Fatal("incomplete migration")
	}
	public, _ := json.Marshal(d.listHosts(origin))
	if strings.Contains(string(public), l.Token) {
		t.Fatal("host discovery exposed credential")
	}
	onDisk, err := os.ReadFile(filepath.Join(dir, "state.json"))
	must(t, err)
	var fields map[string]json.RawMessage
	must(t, json.Unmarshal(onDisk, &fields))
	if fields["Link"] != nil || fields["HostFiles"] != nil {
		t.Fatal("legacy flags remained authoritative")
	}
}

func TestAttachmentStagingKeepsChosenHost(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first, c, _, a := pairTest(t)
	second := testNode(t)
	thread := uuid()
	v, err := second.host(ctx, uuid(), args{Workspace: second.dir, Listen: "127.0.0.1:0"})
	must(t, err)
	t.Cleanup(func() { second.lan.server.Close() })
	r, err := c.pair(ctx, thread, args{Code: v.(fields)["code"].(string)})
	must(t, err)
	d, _ := c.view()
	b := d.Hosts[r.(fields)["hostId"].(string)].Link
	must(t, c.checkFilePeer(ctx, a))
	d, _ = c.view()
	if !d.Hosts[a.Pin].Files || d.Hosts[b.Pin].Files {
		t.Fatal("file capability leaked across hosts")
	}
	must(t, c.checkFilePeer(ctx, b))
	project := snapshotWorkspace(t)
	const name = "report.txt"
	var wg sync.WaitGroup
	for _, loop := range []func(context.Context){c.outgoing, c.transferFiles} {
		wg.Add(1)
		go func() { defer wg.Done(); loop(ctx) }()
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	for i, host := range []link{a, b} {
		id := uuid()
		content := "first file"
		if i == 1 {
			content = "second file"
		}
		must(t, os.WriteFile(filepath.Join(project, name), []byte(content), 0600))
		ref, err := c.snapshot(ctx, project, id, name, maxFileSize)
		must(t, err)
		// The other chat selection may change while copying a large file.
		other := b
		target, nonTarget := first, second
		if i == 1 {
			other = a
			target, nonTarget = second, first
		}
		_, err = c.pair(ctx, thread, args{HostID: other.Pin})
		must(t, err)
		_, err = c.sendPrepared(thread, args{Text: content, Key: id, Files: []string{name}, resolvedHost: host.Pin}, id, []fileRef{ref})
		must(t, err)
		waitState(t, c, func(d db) bool { return d.Local[id].Attachments[0].PeerReceived })
		state, _ := target.view()
		if !state.Tasks[id].Task.Attachments[0].Ready {
			t.Fatal("destination missing verified file")
		}
		must(t, verifyFile(target.filePath(id, ref), ref))
		foreign, _ := nonTarget.view()
		if _, ok := foreign.Tasks[id]; ok {
			t.Fatal("file metadata reached the other host")
		}
		local, _ := c.view()
		if local.Local[id].HostID != host.Pin || local.defaultHost(thread) != other.Pin {
			t.Fatal("staging changed task or chat binding")
		}
	}
}
