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
)

func watchLine(kind string, payload fields) string {
	b, _ := json.Marshal(fields{"type": kind, "payload": payload})
	return string(b) + "\n"
}

func childMeta(id, hub, path string) string {
	return watchLine("session_meta", fields{"id": id, "source": fields{"subagent": fields{
		"thread_spawn": fields{"parent_thread_id": hub, "agent_path": path},
	}}})
}

func childStart(turn, parent string) string {
	return watchLine("event_msg", fields{"type": "task_started", "turn_id": turn,
		"turn_attribution": fields{"parent_turn_id": parent}})
}

func activity(hub, parent, id, path, kind string) string {
	return watchLine("event_msg", fields{"type": "item_completed", "thread_id": hub, "turn_id": parent,
		"item": fields{"type": "SubAgentActivity", "agent_thread_id": id, "agent_path": path, "kind": kind}})
}

type watchFixture struct {
	*node
	t                                     *testing.T
	hub, parent, child, turn, peer, other string
	a                                     args
}

func (f *watchFixture) append(id, text string) {
	f.t.Helper()
	file, err := os.OpenFile(filepath.Join(f.dir, id), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	must(f.t, err)
	_, err = file.WriteString(text)
	must(f.t, err)
	must(f.t, file.Close())
}

func watchTest(t *testing.T) *watchFixture {
	f := &watchFixture{node: testNode(t), t: t, hub: uuid(), parent: uuid(), child: uuid(), turn: uuid(), peer: digest(secret()), other: uuid(),
		a: args{Task: uuid(), Key: "one", AgentPath: "/root/review", Mode: "queue"}}
	must(t, f.update(func(d *db) error {
		d.Host = hostConfig{Enabled: true, Dispatcher: f.hub}
		d.Peers[f.peer] = true
		for _, id := range []string{f.a.Task, f.other} {
			job := newTask(id, uuid(), "goal", "running")
			job.Worker = uuid()
			d.Tasks[id] = assignment{Task: job, Peer: f.peer}
		}
		return nil
	}))
	dir := f.dir
	f.runtime.current = queueWire(t, func(method string, p fields) fields {
		if method != "thread/read" {
			t.Errorf("unexpected operation %s", method)
			return nil
		}
		id := p["threadId"].(string)
		return fields{"thread": fields{"id": id, "path": filepath.Join(dir, id)}}
	})
	f.append(f.hub, lifecycle("task_started", f.parent)+activity(f.hub, f.parent, f.child, f.a.AgentPath, "started"))
	f.append(f.child, childMeta(f.child, f.hub, f.a.AgentPath)+childStart(f.turn, f.parent))
	return f
}

func (f *watchFixture) invokeWatch(a args) watchRecord {
	f.t.Helper()
	out, err := f.invoke(context.Background(), "watch", f.hub, a)
	must(f.t, err)
	d, _ := f.view()
	return d.Watches[out.(subagentWatch).Turn]
}

func TestWatchSharedDispatcherAndRestart(t *testing.T) {
	f := watchTest(t)
	ctx := t.Context()
	b := f.a
	b.Task, b.AgentPath = f.other, "/root/check"
	child, turn := uuid(), uuid()
	f.append(f.hub, activity(f.hub, f.parent, child, b.AgentPath, "started"))
	f.append(child, childMeta(child, f.hub, b.AgentPath)+childStart(turn, f.parent))
	var g sync.WaitGroup
	for _, a := range []args{b, f.a, b, f.a} {
		g.Go(func() {
			if _, err := f.watch(ctx, f.hub, a); err != nil {
				t.Error(err)
			}
		})
	}
	g.Wait()
	one, two := f.invokeWatch(f.a), f.invokeWatch(b)
	if one.Turn != f.turn || two.Turn != turn {
		t.Fatal("crossed bindings")
	}
	f.append(f.hub, lifecycle("task_complete", f.parent))
	f.append(child, lifecycle("task_complete", turn))
	f.append(f.child, lifecycle("task_complete", uuid()))
	must(t, f.pollWatch(ctx, two, &watchProgress{}))
	must(t, f.pollWatch(ctx, one, &watchProgress{}))
	d, _ := f.view()
	if len(d.Pending) != 1 || d.Pending[0].Event.Task != b.Task || d.Watches[one.Turn].Status != "watching" {
		t.Fatal("wrong completion")
	}
	before := signature(d.Tasks)
	f.append(f.child, watchLine("event_msg", fields{"type": "task_complete", "turn_id": one.Turn, "last_agent_message": "private-body"}))
	s, err := openStore(f.dir)
	must(t, err)
	f.store = s
	for range 2 {
		must(t, f.pollWatch(ctx, one, &watchProgress{}))
	}
	d, _ = f.view()
	if len(d.Pending) != 2 || len(d.Watches) != 2 || signature(d.Tasks) != before || len(d.Outbox) != 0 {
		t.Fatal("duplicate or side effect")
	}
	for i, w := range []watchRecord{two, one} {
		p := d.Pending[i]
		e := p.Event
		if p.Thread != f.hub || p.Peer != "" || e.From != "subagent" || e.To != "dispatcher" || e.State != "" || e.Task != w.Task ||
			e.Subagent == nil || *e.Subagent != w.subagentRound || d.Watches[w.Turn].EventID != e.ID || strings.Contains(e.message(), "private-body") {
			t.Fatal("invalid local notification", p)
		}
	}
	for _, caller := range []string{f.hub, d.Tasks[one.Task].Task.Worker} {
		out, err := f.invoke(ctx, "status", caller, args{Task: one.Task})
		must(t, err)
		w := out.(task).Watches
		if caller == f.hub && (len(w) != 1 || w[0].Turn != one.Turn) || caller != f.hub && len(w) != 0 {
			t.Fatal("status scope")
		}
	}
}

func TestWatchReusedAgentAndPartialCompletion(t *testing.T) {
	f := watchTest(t)
	ctx := t.Context()
	f.append(f.child, lifecycle("task_complete", f.turn)) // Finished before registration.
	old := f.invokeWatch(f.a)
	must(t, f.pollWatch(ctx, old, &watchProgress{}))
	d, _ := f.view()
	if len(d.Pending) != 0 {
		t.Fatal("woke active parent")
	}
	f.invokeWatch(args{Task: f.a.Task, Key: f.a.Key, Action: "handled"})
	f.append(f.hub, lifecycle("task_complete", f.parent))
	must(t, f.pollWatch(ctx, old, &watchProgress{})) // Stale poll after acknowledgement.
	parent, turn := uuid(), uuid()
	f.append(f.hub, lifecycle("task_started", parent)+activity(f.hub, parent, f.child, f.a.AgentPath, "interacted"))
	b := f.a
	b.Key = "two"
	if _, err := f.watch(ctx, f.hub, b); err == nil {
		t.Fatal("reused the previous turn before follow-up started")
	}
	f.append(f.child, childStart(turn, parent))
	if f.invokeWatch(f.a).Turn != f.turn {
		t.Fatal("retry retargeted")
	}
	w := f.invokeWatch(b)
	f.append(f.hub, lifecycle("task_complete", parent))
	end := lifecycle("task_complete", turn)
	f.append(f.child, end[:12])
	var p watchProgress
	must(t, f.pollWatch(ctx, w, &p))
	d, _ = f.view()
	if len(d.Pending) != 0 || d.Watches[f.turn].Status != "handled" {
		t.Fatal("premature wake")
	}
	f.append(f.child, end[12:])
	must(t, f.pollWatch(ctx, w, &p))
	d, _ = f.view()
	if len(d.Pending) != 1 || d.Pending[0].Event.Subagent.Turn != turn {
		t.Fatal("missed follow-up")
	}
}

func TestWatchOwnershipAndExplicitMode(t *testing.T) {
	f := watchTest(t)
	ctx := t.Context()
	d, _ := f.view()
	for _, caller := range []string{uuid(), f.child, d.Tasks[f.a.Task].Task.Worker, d.Tasks[f.a.Task].Task.Origin} {
		if _, err := f.watch(ctx, caller, f.a); !errors.Is(err, errAccess) {
			t.Fatal("wrong caller allowed")
		}
	}
	for _, edit := range []func(*args){
		func(a *args) { a.Mode = "" }, func(a *args) { a.Mode = "steer" }, func(a *args) { a.Key = "" },
		func(a *args) { a.AgentPath = "/root/a/b" }, func(a *args) { a.Turn = uuid() }, func(a *args) { a.ParentTurn = uuid() },
	} {
		a := f.a
		edit(&a)
		if _, err := f.watch(ctx, f.hub, a); err == nil {
			t.Fatal("accepted invalid registration", a)
		}
	}
	f.append(f.hub, activity(f.hub, f.parent, f.child, f.a.AgentPath, "interacted"))
	if _, err := f.watch(ctx, f.hub, f.a); err == nil {
		t.Fatal("ambiguous round")
	}
	f.a.Turn = f.turn
	f.invokeWatch(f.a)
	a := f.a
	a.Task = f.other
	if _, err := f.watch(ctx, f.hub, a); err == nil {
		t.Fatal("one child turn bound to two tasks")
	}
	a = f.a
	a.Mode = "status_only"
	if _, err := f.watch(ctx, f.hub, a); !errors.Is(err, errRequest) {
		t.Fatal("changed an existing registration")
	}
}

func TestWatchRejectsUnverifiedEvidence(t *testing.T) {
	for _, which := range []string{"message", "foreign activity", "foreign parent", "old turn", "ended parent", "wrong thread", "unconfirmed metadata"} {
		t.Run(which, func(t *testing.T) {
			f := watchTest(t)
			replace := func(id, body string) { must(t, os.WriteFile(filepath.Join(f.dir, id), []byte(body), 0600)) }
			switch which {
			case "message":
				replace(f.hub, lifecycle("task_started", f.parent)+watchLine("event_msg", fields{"type": "user_message", "message": activity(f.hub, f.parent, f.child, f.a.AgentPath, "started")}))
			case "foreign activity":
				replace(f.hub, lifecycle("task_started", f.parent)+activity(uuid(), f.parent, f.child, f.a.AgentPath, "started"))
			case "foreign parent":
				replace(f.child, childMeta(f.child, uuid(), f.a.AgentPath)+childStart(f.turn, f.parent))
			case "old turn":
				f.append(f.hub, lifecycle("task_started", uuid()))
			case "ended parent":
				f.append(f.hub, lifecycle("task_complete", f.parent))
			case "wrong thread":
				replace(f.child, childMeta(uuid(), f.hub, f.a.AgentPath)+childStart(f.turn, f.parent))
			case "unconfirmed metadata":
				replace(f.child, childStart(f.turn, f.parent))
			}
			if _, err := f.watch(t.Context(), f.hub, f.a); err == nil {
				t.Fatal("accepted unverified round")
			}
		})
	}
}

func TestWatchSilentOrStopped(t *testing.T) {
	for _, tc := range []struct{ mode, parent, child, want string }{
		{"status_only", "task_complete", "task_complete", "completed"},
		{"queue", "turn_aborted", "task_complete", "parent_interrupted"},
		{"queue", "task_complete", "turn_aborted", "interrupted"},
		{"queue", "lost", "task_complete", "unconfirmed"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			f := watchTest(t)
			f.a.Mode = tc.mode
			w := f.invokeWatch(f.a)
			before, _ := f.view()
			if tc.parent == "lost" {
				next := uuid()
				f.append(f.hub, lifecycle("task_started", next)+lifecycle("task_complete", next))
			} else {
				f.append(f.hub, lifecycle(tc.parent, f.parent))
			}
			f.append(f.child, lifecycle(tc.child, f.turn))
			must(t, f.pollWatch(t.Context(), w, &watchProgress{}))
			d, _ := f.view()
			if d.Watches[w.Turn].Status != tc.want || len(d.Pending) != 0 || signature(d.Tasks) != signature(before.Tasks) {
				t.Fatal("changed a task or scheduled an unwanted notification")
			}
		})
	}
}

func TestWatchPauseAndCancelBeforeAdmission(t *testing.T) {
	f := watchTest(t)
	w := f.invokeWatch(f.a)
	must(t, f.update(func(d *db) error {
		task := d.Tasks[f.a.Task]
		task.Task.NotificationsPaused = true
		d.Tasks[f.a.Task] = task
		return nil
	}))
	f.append(f.hub, lifecycle("task_complete", f.parent))
	f.append(f.child, lifecycle("task_complete", f.turn))
	must(t, f.pollWatch(t.Context(), w, &watchProgress{}))
	d, _ := f.view()
	if len(d.Pending) != 1 || len(d.deliveryHeads()) != 0 {
		t.Fatal("ignored pause")
	}
	must(t, f.resumeNotifications(f.hub, w.Task))
	d, _ = f.view()
	if len(d.deliveryHeads()) != 1 {
		t.Fatal("resume did not release notification")
	}
	p := d.Pending[0]
	for range 2 {
		f.invokeWatch(args{Task: w.Task, Key: w.Key, Action: "cancel"})
	}
	_, err := f.deliver(t.Context(), p) // stale delivery snapshot must not enqueue
	must(t, err)
	d, _ = f.view()
	if len(d.Pending) != 0 || d.Watches[w.Turn].Status != "cancelled" || d.Watches[w.Turn].EventID != "" {
		t.Fatal("not cancelled")
	}
}

func TestWatchRetirement(t *testing.T) {
	for _, which := range []string{"terminal", "revoked", "rebound"} {
		t.Run(which, func(t *testing.T) {
			f := watchTest(t)
			w := f.invokeWatch(f.a)
			must(t, f.finishWatch(w, "completed"))
			switch which {
			case "terminal":
				_, err := f.send(f.hub, args{Task: w.Task, Key: "report", To: "origin", Text: "end", State: "done", Mode: "status_only"})
				must(t, err)
			case "revoked":
				_, err := f.host(t.Context(), f.hub, args{RevokePeerID: f.peer})
				must(t, err)
			case "rebound":
				must(t, f.update(func(d *db) error {
					d.Host.Dispatcher = uuid()
					d.retireWatches()
					return nil
				}))
			}
			must(t, f.finishWatch(w, "completed"))
			d, _ := f.view()
			if d.Watches[w.Turn].Status != "cancelled" || d.Watches[w.Turn].EventID != "" {
				t.Fatal("registration not retired")
			}
			for _, p := range d.Pending {
				if p.Event.Subagent != nil {
					t.Fatal("stale local notification")
				}
			}
		})
	}
}

func TestWatchSharingStopsDuringCompletion(t *testing.T) {
	f := watchTest(t)
	w := f.invokeWatch(f.a)
	f.append(f.hub, lifecycle("task_complete", f.parent))
	f.append(f.child, lifecycle("task_complete", f.turn))
	var progress watchProgress
	for _, enabled := range []bool{false, true} {
		must(t, f.update(func(d *db) error { d.Host.Enabled = enabled; return nil }))
		must(t, f.pollWatch(t.Context(), w, &progress))
		d, _ := f.view()
		if !enabled && (d.Watches[w.Turn].Status != "watching" || len(d.Pending) != 0) ||
			enabled && (d.Watches[w.Turn].Status != "completed" || len(d.Pending) != 1) {
			t.Fatal("lost or prematurely delivered a paused completion")
		}
	}
}
