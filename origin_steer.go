package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (n *node) deliveryTurn(ctx context.Context, p delivery, expected string) (*codexClient, string, error) {
	lookup := func(client *codexClient) (string, error) {
		turn, err := client.activeTurn(ctx, p.Thread, expected)
		return turn.ID, err
	}
	turn, err := lookup(&n.runtime)
	if err == nil {
		return &n.runtime, turn, nil
	}
	if n.ownerRuntime.proxy {
		if _, connectErr := n.ownerRuntime.connect(ctx); connectErr == nil {
			turn, err = lookup(&n.ownerRuntime)
			return &n.ownerRuntime, turn, err
		} else if p.Event.To == "dispatcher" {
			return nil, "", fmt.Errorf("%w。%v", errOwnerUnavailable, err)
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

// All ordinary sends persist their payload before attempting native delivery.
// The same receipt survives fallback, retries and an offline origin.
func (n *node) sendMessage(ctx context.Context, caller string, a args) (any, error) {
	key := digest(caller + "\x00" + a.Task + "\x00" + a.Key)
	var value any
	var err error
	if len(a.Files)+len(a.AttachmentIDs) > 0 {
		value, err = n.sendAttachments(ctx, caller, a)
	} else {
		value, err = n.send(caller, a)
	}
	if err != nil {
		return nil, err
	}
	result := value.(controlResult)
	if result.Mode != "steer" || result.Status != "pending" && result.Status != "received" {
		if result.Status == "queued" && result.Mode == "steer" {
			d, _ := n.view()
			result = d.nativeReceipt(key, result)
		}
		return result, nil
	}
	d, _ := n.view()
	for _, p := range d.deliveryHeads() {
		if p.ReturnKey == key && p.Thread != "" && p.Steer != nil && !p.Steer.Sent {
			// Background delivery can race this call. The durable Sent flag
			// allows only one of them to issue the native steer.
			if _, err := n.deliver(ctx, p); err != nil {
				return result, nil // The saved event remains eligible for retry.
			}
			break
		}
	}
	wait, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		d, changed := n.view()
		s := d.Controls[key]
		result.Status, result.Turn, result.Detail = s.Status, s.Turn, s.Detail
		if s.Status != "pending" || wait.Err() != nil {
			return d.nativeReceipt(key, result), nil
		}
		select {
		case <-wait.Done():
		case <-changed:
		}
	}
}

// The legacy wire receipt "queued" selects a delivery path. Do not display
// native admission locally until Codex has actually acknowledged the input.
func (d *db) nativeReceipt(key string, result controlResult) controlResult {
	if d.Receipts[key].Report != nil {
		return d.withReport(key, result)
	}
	if result.Status == "queued" {
		for _, p := range d.Pending {
			if p.Thread != "" && p.ReturnKey == key && !p.Admitted {
				result.Status = "pending"
				break
			}
		}
	}
	return result
}

func (d *db) steerTarget(p delivery) (task, bool) {
	if p.Event.To == "origin" {
		t, ok := d.Local[p.Event.Task]
		return t, ok && t.Origin == p.Thread
	}
	job, ok := d.Tasks[p.Event.Task]
	target := d.Host.Dispatcher
	if p.Event.To == "worker" {
		target = job.Task.Worker
	}
	return job.Task, ok && d.Host.Enabled && target == p.Thread
}

func (n *node) deliverSteer(ctx context.Context, p delivery) (bool, error) {
	// A tool call and the delivery loop can discover the same pending input.
	// Serialize admission with interruption and re-read after taking the lock.
	n.controlMu.Lock()
	defer n.controlMu.Unlock()
	d, _ := n.view()
	i := d.pendingIndex(p.Event.ID, "")
	if i < 0 || d.Pending[i].Thread != p.Thread || d.Pending[i].Steer == nil {
		return false, nil
	}
	if d.Pending[i].Steer.Sent {
		if !p.Steer.Sent {
			return false, nil // Only the delivery loop reconciles sent attempts.
		}
		return n.reconcileSteer(ctx, d.Pending[i])
	}
	p = d.Pending[i]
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
		p.Event.requireWorker = d.Host.DispatchMode == workerRequired
		p.Event.Files = n.localFileRefs(t.ID, p.Event.Files)
		if p.Event.To == "dispatcher" && len(t.OriginUpdates) > 0 {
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
			ack.Tracked = v.RemoteReport != ""
			d.putOriginAck(d.Local[v.Event.Task].HostID, ack)
		} else {
			if v.Event.From == "origin" {
				d.finishDelivery(*v, status, detail)
			}
			if v.ReturnKey != "" {
				rec := d.Controls[v.ReturnKey]
				rec.Status, rec.Turn, rec.Detail = status, v.Steer.Turn, detail
				d.Controls[v.ReturnKey] = rec
			}
		}
		switch status {
		case "queued":
			v.Event.Mode, v.Event.ExpectedTurn, v.Steer = "queue", "", nil
			if v.Event.To == "dispatcher" {
				v.Thread = d.Host.Dispatcher
			}
		case "applied":
			if v.Event.To != "origin" {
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
