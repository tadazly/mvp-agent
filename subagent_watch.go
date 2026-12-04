package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

// A watch covers one child turn, never an agent's future turns. Only the
// dispatcher assigns a task and chooses whether it wants a new queue item.
type subagentRound struct {
	Key        string `json:"requestId"`
	Path       string `json:"agentPath"`
	Thread     string `json:"threadId"`
	Turn       string `json:"turnId"`
	ParentTurn string `json:"parentTurnId"`
}

type subagentWatch struct {
	subagentRound
	Task       string `json:"taskId"`
	Dispatcher string `json:"dispatcherThreadId"`
	Mode       string `json:"mode"`
	Status     string `json:"status"`
	EventID    string `json:"eventId,omitempty"`
}

type watchRecord struct {
	subagentWatch
	ParentStart, ChildStart int64 // Seek hints only. Require the matching start and end.
}

func (d *db) taskWatches(dispatcher, task string) []subagentWatch {
	var out []subagentWatch
	for _, w := range d.Watches {
		if w.Dispatcher == dispatcher && w.Task == task {
			out = append(out, w.subagentWatch)
		}
	}
	slices.SortFunc(out, func(a, b subagentWatch) int { return strings.Compare(a.Turn, b.Turn) })
	return out
}

func (d *db) ownsWatch(dispatcher, task string) bool {
	t, ok := d.Tasks[task]
	return ok && d.Host.Dispatcher == dispatcher && d.Peers[t.Peer] && t.Task.State != "done" && t.Task.State != "failed"
}

// Called in the transaction that changes the binding, credential or task.
// Reopening a task or switching back must not resurrect old registrations.
func (d *db) retireWatches() {
	if len(d.Watches) == 0 {
		return
	}
	for id, w := range d.Watches {
		if w.Status == "watching" && !d.ownsWatch(w.Dispatcher, w.Task) {
			w.Status = "cancelled"
			d.Watches[id] = w
		}
	}
	d.Pending = slices.DeleteFunc(d.Pending, func(p delivery) bool {
		if p.Event.Subagent == nil || d.ownsWatch(p.Thread, p.Event.Task) {
			return false
		}
		if !p.Attempted {
			w := d.Watches[p.Event.Subagent.Turn]
			w.EventID, w.Status = "", "cancelled"
			d.Watches[w.Turn] = w
		}
		return true
	})
}

func (d *db) findWatch(thread string, a args) (watchRecord, bool) {
	for _, w := range d.Watches {
		if w.Dispatcher == thread && w.Task == a.Task && w.Key == a.Key {
			return w, true
		}
	}
	return watchRecord{}, false
}

func (w subagentWatch) retry(a args) error {
	if w.Path != a.AgentPath || w.Mode != a.Mode || a.Turn != "" && w.Turn != a.Turn {
		return errRequest
	}
	return nil
}

func (n *node) watch(ctx context.Context, thread string, a args) (any, error) {
	d, _ := n.view()
	t, ok := d.Tasks[a.Task]
	if !ok || !d.Host.Enabled || thread != d.Host.Dispatcher || !d.Peers[t.Peer] {
		return nil, errAccess
	}
	if strings.TrimSpace(a.Key) == "" || len(a.Key) > 160 {
		return nil, errors.New("watch 需要稳定的 requestId（最多 160 字节）")
	}
	if a.Action != "" {
		if (a.Action != "handled" && a.Action != "cancel") || a.Mode != "" || a.AgentPath != "" || a.Turn != "" {
			return nil, errors.New("handled 或 cancel 仅需 taskId 和登记时的 requestId")
		}
		return n.closeWatch(thread, a)
	}
	if !directAgentPath(a.AgentPath) || (a.Mode != "queue" && a.Mode != "status_only") || (a.Turn != "" && !validID(a.Turn)) {
		return nil, errors.New("登记需要直属 agentPath 和明确的 mode（queue 或 status_only），可指定 expectedTurnId")
	}
	if old, found := d.findWatch(thread, a); found {
		return old.subagentWatch, old.retry(a)
	}
	if !d.ownsWatch(thread, a.Task) {
		return nil, errors.New("任务已结束")
	}
	w, err := n.resolveWatch(ctx, thread, a)
	if err != nil {
		return nil, err
	}
	err = n.update(func(d *db) error {
		if !d.Host.Enabled || !d.ownsWatch(thread, a.Task) {
			return errAccess
		}
		if old, found := d.findWatch(thread, a); found {
			w = old
			return old.retry(a)
		}
		if _, bound := d.Watches[w.Turn]; bound {
			return errors.New("该子回合已有登记，不能重复绑定")
		}
		if d.Watches == nil {
			d.Watches = map[string]watchRecord{}
		}
		d.Watches[w.Turn] = w
		return nil
	})
	return w.subagentWatch, err
}

func (n *node) closeWatch(thread string, a args) (any, error) {
	var result subagentWatch
	err := n.update(func(d *db) error {
		w, found := d.findWatch(thread, a)
		if !found || !d.Host.Enabled || thread != d.Host.Dispatcher || !d.Peers[d.Tasks[a.Task].Peer] {
			return errAccess
		}
		if w.Status != "handled" && w.Status != "cancelled" {
			w.Status = "handled"
			if a.Action == "cancel" {
				w.Status = "cancelled"
			}
			// Once an attempt starts Codex may already own the message.
			// Keep its ID visible, never retract a native user input.
			d.Pending = slices.DeleteFunc(d.Pending, func(p delivery) bool {
				if w.EventID == "" || p.Event.ID != w.EventID || p.Admitted {
					return false
				}
				if !p.Attempted {
					w.EventID = ""
				}
				return true
			})
			d.Watches[w.Turn] = w
		}
		result = w.subagentWatch
		return nil
	})
	return result, err
}

type watchProgress struct {
	parent, child rolloutCursor
	parentDone    bool
	retry
}

func (n *node) watchEnd(ctx context.Context, c *rolloutCursor, thread, turn string, start int64) (string, error) {
	if c.path == "" {
		info, err := n.runtime.info(ctx, thread)
		if err != nil {
			return "", err
		}
		*c = rolloutCursor{thread: thread, turn: turn, path: info.Path, offset: start}
	}
	status, err := c.readEnd()
	if err == nil && !c.started && start > 0 {
		// A compacted or replaced rollout may invalidate our seek hint.
		c.offset = 0
		status, err = c.readEnd()
	}
	if err != nil {
		*c = rolloutCursor{}
		return "", err
	}
	if !c.started {
		return "", errors.New("未找到已登记回合的开始记录")
	}
	// If sharing stops during the subsequent commit or the snapshot
	// fails to persist, the next poll must still see this exact end.
	if status != "inProgress" {
		*c = rolloutCursor{}
	}
	return status, nil
}

func (n *node) pollWatch(ctx context.Context, w watchRecord, progress *watchProgress) error {
	// Let the registering agent consume a native result and mark it handled
	// before scheduling a new turn. An explicit stop never starts a new turn.
	if w.Mode == "queue" && !progress.parentDone {
		status, err := n.watchEnd(ctx, &progress.parent, w.Dispatcher, w.ParentTurn, w.ParentStart)
		if err != nil || status == "inProgress" {
			return err
		}
		switch status {
		case "interrupted":
			return n.finishWatch(w, "parent_interrupted")
		case "completed":
			progress.parentDone = true
		default:
			return n.finishWatch(w, "unconfirmed")
		}
	}
	status, err := n.watchEnd(ctx, &progress.child, w.Thread, w.Turn, w.ChildStart)
	if err != nil || status == "inProgress" {
		return err
	}
	if status != "completed" && status != "interrupted" {
		status = "unconfirmed"
	}
	return n.finishWatch(w, status)
}

func (n *node) finishWatch(w watchRecord, status string) error {
	return n.update(func(d *db) error {
		if !d.Host.Enabled || !d.ownsWatch(w.Dispatcher, w.Task) || d.Watches[w.Turn] != w || w.Status != "watching" {
			return nil
		}
		w.Status = status
		if status == "completed" && w.Mode == "queue" {
			p := d.emitMode(d.Tasks[w.Task], "subagent", "dispatcher", "已登记的子回合结束。此事件不含验收结论。", "", w.Mode)
			p.Event.Subagent = &w.subagentRound
			w.EventID = p.Event.ID
		}
		d.Watches[w.Turn] = w
		return nil
	})
}

// No polling, native calls or file reads without an active registration.
func (n *node) watchSubagents(ctx context.Context) {
	active := map[string]*watchProgress{}
	for ctx.Err() == nil {
		d, changed := n.view()
		for id := range active {
			if !d.Host.Enabled || d.Watches[id].Status != "watching" {
				delete(active, id)
			}
		}
		for id, w := range d.Watches {
			if !d.Host.Enabled || w.Status != "watching" || !d.ownsWatch(w.Dispatcher, w.Task) {
				continue
			}
			p := active[id]
			if p == nil {
				p = &watchProgress{}
				active[id] = p
			}
			if ctx.Err() != nil || time.Now().Before(p.next) {
				continue
			}
			c, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := n.pollWatch(c, w, p)
			cancel()
			p.retry = p.after(id, err, 2*time.Second)
		}
		if len(active) == 0 {
			select {
			case <-changed:
			case <-ctx.Done():
			}
		} else {
			waitChange(ctx, changed, time.Second)
		}
	}
}
