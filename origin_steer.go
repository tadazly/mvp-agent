package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Match the plugin's actual send/status calls, including a new send whose
// task ID only exists in the local receipt. User-authored text is not proof.
func (n *node) ownsOriginTurn(thread, id string, turn codexTurn) bool {
	d, _ := n.view()
	var bound string
	for _, item := range turn.Items {
		var candidate string
		switch item.Type {
		case "userMessage":
			if event := item.eventID(); event != "" {
				for _, p := range d.Pending {
					if p.Attempted && p.Thread == thread && p.Event.To == "origin" && (p.Event.ID == event || p.Event.ID == item.ClientID) {
						candidate = p.Event.Task
						break
					}
				}
			}
		case "mcpToolCall":
			if item.Server != "mvp-agent" || (item.Tool != "status" && item.Tool != "send") || item.Status != "completed" || (len(item.Error) > 0 && string(item.Error) != "null") {
				continue
			}
			var a struct {
				Task      string `json:"taskId"`
				Key       string `json:"requestId"`
				ReportRef string `json:"reportRef"`
			}
			if json.Unmarshal(item.Arguments, &a) != nil {
				continue
			}
			candidate = a.Task
			if strings.HasPrefix(candidate, "#") || item.Tool == "status" && a.ReportRef != "" {
				ref := candidate
				if a.ReportRef != "" {
					ref = a.ReportRef
				}
				if e, err := n.readReport(thread, ref); err == nil {
					candidate = e.Task
				}
			}
			if candidate == "" && item.Tool == "send" && a.Key != "" {
				candidate = d.Receipts[digest(thread+"\x00\x00"+a.Key)].Task
			}
		}
		if candidate == "" || d.Local[candidate].Origin != thread {
			continue
		}
		if bound != "" && bound != candidate {
			return false
		}
		bound = candidate
	}
	return bound == id
}

func (n *node) deliveryTurn(ctx context.Context, p delivery, expected string) (*codexClient, string, error) {
	lookup := func(client *codexClient) (string, error) {
		if p.Event.NewTask && p.Event.To == "dispatcher" {
			// The designated dispatcher accepts new tasks even while its
			// current turn is working on a different task.
			turn, err := client.activeTurn(ctx, p.Thread, expected)
			return turn.ID, err
		}
		return n.taskTurn(ctx, client, p.Thread, p.Event.Task, expected, true)
	}
	turn, err := lookup(&n.runtime)
	if err == nil {
		return &n.runtime, turn, nil
	}
	if n.ownerRuntime.proxy {
		if _, connectErr := n.ownerRuntime.connect(ctx); connectErr == nil {
			turn, err = lookup(&n.ownerRuntime)
			return &n.ownerRuntime, turn, err
		}
	}
	return nil, "", err
}

// A native attempt is pinned on the receiving computer. A crash after Sent is
// committed must reconcile the original event before admitting it to the queue.
type steerAttempt struct {
	RemoteID string `json:",omitempty"` // Only a report to the origin needs a remote acknowledgement.
	Turn     string `json:",omitempty"`
	Sent     bool   `json:",omitempty"`
	Owner    bool   `json:",omitempty"`
	Reported bool   `json:",omitempty"`
}

func (n *node) steerOrigin(ctx context.Context, caller string, a args) (any, error) {
	d, _ := n.view()
	t, ok := d.Tasks[a.Task]
	if !ok || !d.Host.Enabled || d.Host.Dispatcher != caller || !d.Peers[t.Peer] {
		return nil, errAccess
	}
	if !validID(a.Task) || !validText(a.Text) || a.Key == "" || len(a.Key) > 160 || (a.Turn != "" && !validID(a.Turn)) || a.Resume {
		return nil, errors.New("引导委托聊天需要有效的任务、正文、requestId 和回合")
	}
	key, fp := digest(caller+"\x00"+a.Task+"\x00"+a.Key), signature(a)
	if old, exists := d.Receipts[key]; exists {
		if old.Fingerprint != fp {
			return nil, errRequest
		}
	} else {
		var err error
		if len(a.Files)+len(a.AttachmentIDs) > 0 {
			_, err = n.sendAttachments(ctx, caller, a)
		} else {
			_, err = n.send(caller, a)
		}
		if err != nil {
			return nil, err
		}
	}
	// A caller can leave while the receiver is offline or downloading a file.
	// Polling the same requestId reads the original receipt.
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		d, changed := n.view()
		s, ok := d.Controls[key]
		if !ok || s.Fingerprint != fp {
			return nil, errRequest
		}
		r := controlResult{Task: a.Task, Mode: "steer", Status: s.Status, Turn: s.Turn, Detail: s.Detail, AttachmentIDs: d.Receipts[key].Files,
			Notification: "回报已按任务保存。委托端自动处理引导或排队，可用相同 requestId 查询投递结果。"}
		if s.Status != "pending" || wait.Err() != nil {
			return r, nil
		}
		select {
		case <-wait.Done():
		case <-changed:
		}
	}
}

func (d *db) steerTarget(p delivery) (task, bool) {
	if p.Event.To == "dispatcher" {
		job, ok := d.Tasks[p.Event.Task]
		return job.Task, ok && p.Event.NewTask && d.Host.Enabled && d.Host.Dispatcher == p.Thread
	}
	t, ok := d.Local[p.Event.Task]
	return t, ok && t.Origin == p.Thread
}

func (n *node) deliverSteer(ctx context.Context, p delivery) (bool, error) {
	if p.Steer.Sent {
		return n.reconcileSteer(ctx, p)
	}
	d, _ := n.view()
	t, ok := d.steerTarget(p)
	if !ok {
		return false, nil
	}
	if d.paused(p) {
		return n.finishSteer(p, "queued", "此任务已暂停通知，恢复后处理")
	}
	if p.Event.To == "origin" && p.Event.Sequence < t.Sequence {
		return n.finishSteer(p, "queued", "已有更新的回报，请按任务最新状态处理")
	}
	expected := p.Steer.Turn
	if expected == "" {
		expected = p.Event.ExpectedTurn
	}
	client, turn, err := n.deliveryTurn(ctx, p, expected)
	if err != nil {
		// No native input has been submitted, including when a lookup fails.
		return n.finishSteer(p, "queued", err.Error())
	}
	ready := t.filesReady(p.Event.Files)
	if ready {
		p.Event.Files = n.localFileRefs(t.ID, p.Event.Files)
		if p.Event.NewTask && len(t.OriginUpdates) > 0 {
			p.Event.LatestOriginUpdate = &t.OriginUpdates[len(t.OriginUpdates)-1]
		}
		if err := n.prepareReport(p.Thread, &p.Event); err != nil {
			return false, err
		}
	}
	var send bool
	err = n.update(func(d *db) error {
		i := d.pendingIndex(p.Event.ID, "")
		if i < 0 {
			return nil
		}
		v := &d.Pending[i]
		t, ok := d.steerTarget(*v)
		if !ok || v.Thread != p.Thread || v.Steer == nil || v.Steer.Sent || d.paused(*v) ||
			(v.Event.To == "origin" && v.Event.Sequence < t.Sequence) || (v.Steer.Turn != "" && v.Steer.Turn != turn) {
			return nil
		}
		send = ready && t.filesReady(v.Event.Files)
		v.Steer.Turn, v.Steer.Owner, v.Steer.Sent = turn, client == &n.ownerRuntime, send
		return nil
	})
	if err != nil || !send {
		return false, err
	}
	err = client.steer(ctx, p.Thread, turn, p.Event)
	if err == nil {
		return n.finishSteer(p, "applied", "")
	}
	var rejected *rpcFailure
	// Invalid request, unknown method and invalid params reject the request
	// before admission. An internal server error can follow a successful write.
	if errors.As(err, &rejected) && (rejected.code == -32600 || rejected.code == -32601 || rejected.code == -32602) {
		return n.finishSteer(p, "queued", err.Error())
	}
	return n.finishSteer(p, "unconfirmed", "正在按原消息和回合核对 Codex 回执")
}

// Only a user input carrying this event proves acceptance. Absence is
// conclusive only in the complete history of the finished, pinned turn.
func (n *node) reconcileSteer(ctx context.Context, p delivery) (bool, error) {
	client := &n.runtime
	if p.Steer.Owner {
		client = &n.ownerRuntime
	}
	turn, err := client.readTurn(ctx, p.Thread, p.Steer.Turn)
	if err != nil && p.Steer.Owner {
		turn, err = n.runtime.readTurn(ctx, p.Thread, p.Steer.Turn)
	}
	if err == nil && turn.Status == "interrupted" {
		if turn.containsEvent(p.Event.ID) {
			return n.finishSteer(p, "applied", "已在原回合核实引导")
		}
		// An independent reader can synthesize this status while the owner
		// is still running. Re-read items after the real lifecycle ends.
		status, checkErr := n.confirmDesktopTurn(ctx, p, p.Steer.Turn)
		// A later completed turn cannot prove that an unconfirmed steer
		// was absent from the original turn's incomplete history.
		if checkErr == nil && (status == "completed" || status == "interrupted") {
			turn, err = n.runtime.readTurn(ctx, p.Thread, p.Steer.Turn)
		} else {
			turn.Status = "inProgress"
		}
	}
	if err == nil {
		if turn.containsEvent(p.Event.ID) {
			return n.finishSteer(p, "applied", "已在原回合核实引导")
		}
		switch turn.Status {
		case "completed", "failed", "interrupted":
			return n.finishSteer(p, "queued", "已核实原回合结束且未收到此引导")
		}
	}
	if !p.Steer.Reported {
		return n.finishSteer(p, "unconfirmed", "等待原回合的完整记录")
	}
	return false, err
}

func (n *node) finishSteer(p delivery, status, detail string) (bool, error) {
	err := n.update(func(d *db) error {
		i := d.pendingIndex(p.Event.ID, "")
		if i < 0 || d.Pending[i].Steer == nil || d.Pending[i].Thread != p.Thread {
			return nil
		}
		v := &d.Pending[i]
		if v.Event.To == "origin" {
			ack := originAck{ID: v.Steer.RemoteID, Turn: v.Steer.Turn, Status: status, Detail: fmt.Sprintf("%.380s", detail)}
			key := receivedKey(d.Local[v.Event.Task].HostID, ack.ID)
			if d.OriginAcks == nil {
				d.OriginAcks = map[string]originAck{}
			}
			d.OriginAcks[key] = ack
		}
		switch status {
		case "queued":
			v.Event.Mode, v.Event.ExpectedTurn, v.Steer = "queue", "", nil
			if v.Event.NewTask {
				v.Thread = d.Host.Dispatcher
			}
		case "applied":
			if v.Event.NewTask {
				// Preserve ordering of later updates for the same task.
				v.Attempted, v.Admitted, v.ObservedTurn, v.Steer = true, true, v.Steer.Turn, nil
			} else {
				d.Pending = append(d.Pending[:i], d.Pending[i+1:]...)
			}
		case "unconfirmed":
			v.Steer.Reported = true
		}
		return nil
	})
	return status != "unconfirmed", err
}
