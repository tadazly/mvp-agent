package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type controlRequest struct {
	Origin string `json:"originThreadId"`
	Args   args   `json:"args"`
}

type controlResult struct {
	Report        *reportDelivery `json:"reportDelivery,omitempty"`
	Task          string          `json:"taskId"`
	HostID        string          `json:"hostId,omitempty"`
	Mode          string          `json:"mode"`
	Status        string          `json:"deliveryStatus"`
	Turn          string          `json:"turnId,omitempty"`
	Detail        string          `json:"detail,omitempty"`
	Notification  string          `json:"notification,omitempty"`
	AttachmentIDs []string        `json:"attachmentIds,omitempty"`
}

func (n *node) control(ctx context.Context, caller string, a args) (any, error) {
	if !validID(a.Task) {
		return nil, errors.New("工作控制需要有效的 taskId")
	}
	d, _ := n.view()
	if _, reserved := d.FileSteers[digest(caller+"\x00"+a.Task+"\x00"+a.Key)]; reserved && !a.fileSteer {
		return nil, errRequest
	}
	if t, ok := d.Tasks[a.Task]; ok && (caller == d.Host.Dispatcher || caller == t.Task.Worker) {
		return n.hostControl(ctx, "", caller, a)
	}
	h, err := d.originHost(caller, a.Task, "")
	if err != nil {
		return nil, err
	}
	var result controlResult
	err = post(ctx, pinned(h.Link), h.Link.URL, "/v1/control", h.Link.Token, controlRequest{caller, a}, &result)
	if err == nil && result.Status == "applied" && result.Mode == "steer" {
		result.Notification = returnNotice
	}
	return result, err
}

func (d db) controlTarget(peer, caller string, a args) (from, to, thread string, err error) {
	t, ok := d.Tasks[a.Task]
	if !ok || !d.Host.Enabled {
		return "", "", "", errAccess
	}
	from, to = "dispatcher", a.To
	switch {
	case peer != "":
		if !d.Peers[peer] || t.Peer != peer || t.Task.Origin != caller {
			return "", "", "", errAccess
		}
		from = "origin"
	case caller == d.Host.Dispatcher:
	case caller == t.Task.Worker:
		from = "worker"
	default:
		return "", "", "", errAccess
	}
	if to == "" {
		to = "worker"
		if from == "worker" {
			to = "dispatcher"
		}
	}
	thread = t.Task.Worker
	if to == "dispatcher" {
		thread = d.Host.Dispatcher
	}
	if to != "worker" && to != "dispatcher" || to == from || from == "worker" && to != "dispatcher" {
		return "", "", "", errAccess
	}
	if thread == "" {
		return "", "", "", errors.New("任务尚未绑定工作会话")
	}
	return from, to, thread, nil
}

// The legacy endpoint still accepts controls from older clients. Ordinary
// messages share the durable send path, while interrupt remains a live action.
func (n *node) hostControl(ctx context.Context, peer, caller string, a args) (controlResult, error) {
	result := controlResult{Task: a.Task, Mode: a.Mode}
	if result.Mode == "" {
		result.Mode = "queue"
	}
	if !validID(a.Task) || !validID(caller) || len(a.Files) != 0 || len(a.AttachmentIDs) > maxSendFiles || !validFileIDs(a.AttachmentIDs) || len(a.Key) == 0 || len(a.Key) > 160 || a.State != "" || a.Resume ||
		(a.Turn != "" && !validID(a.Turn)) || (result.Mode != "queue" && result.Mode != "steer" && result.Mode != "interrupt") ||
		(result.Mode == "interrupt" && (len(a.Text) > 32*1024 || a.Summary != "" || len(a.AttachmentIDs) != 0) || result.Mode != "interrupt" && !validText(a.Text)) {
		return result, errors.New("工作控制需要有效的任务、requestId、目标和投递方式")
	}
	d, _ := n.view()
	_, to, thread, err := d.controlTarget(peer, caller, a)
	if err != nil {
		return result, err
	}
	if result.Mode != "interrupt" {
		a.peer, a.control = peer, true
		v, err := n.sendMessage(ctx, caller, a)
		if err != nil {
			return result, err
		}
		return v.(controlResult), nil
	}
	n.controlMu.Lock()
	defer n.controlMu.Unlock()
	d, _ = n.view()
	key := digest(caller + "\x00" + a.Task + "\x00" + a.Key)
	fp := signature(a)
	if old, ok := d.Controls[key]; ok {
		if old.Fingerprint != fp {
			return result, errRequest
		}
		result.Status, result.Turn, result.Detail = old.Status, old.Turn, old.Detail
		return result, nil
	}
	turn, err := n.activeTaskTurn(ctx, thread, a.Task, a.Turn)
	if err != nil {
		result.Status, result.Detail = "unavailable", err.Error()
		return result, n.update(func(s *db) error {
			if _, used := s.Receipts[key]; used {
				return errRequest
			}
			s.rememberControl(key, fp, result)
			return nil
		})
	}
	result.Turn, result.Status = turn, "unconfirmed"
	result.Detail = "请核对任务状态，相同 requestId 不会再次执行控制。"
	err = n.update(func(s *db) error {
		_, _, target, err := s.controlTarget(peer, caller, a)
		if err != nil || target != thread {
			return errAccess
		}
		if _, used := s.Receipts[key]; used {
			return errRequest
		}
		s.rememberControl(key, fp, result)
		return nil
	})
	if err != nil {
		return result, err
	}
	err = n.runtime.call(ctx, "turn/interrupt", fields{"threadId": thread, "turnId": turn}, nil)
	result.Detail = ""
	if err == nil {
		result.Status = "applied"
	} else {
		var rejected *rpcFailure
		if errors.As(err, &rejected) {
			result.Status = "unavailable"
		}
		result.Detail = err.Error()
	}
	return result, n.update(func(s *db) error {
		s.Controls[key] = controlReceipt{fp, turn, result.Status, result.Detail}
		if result.Status == "applied" && to == "worker" {
			s.pauseWorker(s.Tasks[a.Task])
		}
		return nil
	})
}

func (d *db) rememberControl(key, fp string, r controlResult) {
	if d.Controls == nil {
		d.Controls = map[string]controlReceipt{}
	}
	d.Controls[key] = controlReceipt{fp, r.Turn, r.Status, r.Detail}
	d.Receipts[key] = receipt{Task: r.Task, Fingerprint: fp}
}

func (d *db) pauseWorker(t assignment) {
	t.WorkerPaused = true
	now := time.Now().UTC()
	note := "当前工作回合已中断，等待新的工作指示。"
	t.Task.WorkerReport = &report{Text: note, Updated: now}
	if t.Task.State != "done" && t.Task.State != "failed" {
		d.reportWorkerState(&t, "paused", note, now)
	}
	d.Tasks[t.Task.ID] = t
}

func (client *codexClient) activeTurn(ctx context.Context, thread, expected string) (codexTurn, error) {
	info, err := client.info(ctx, thread)
	if err != nil {
		return codexTurn{}, err
	}
	if info.Status.Type != "active" {
		return codexTurn{}, fmt.Errorf("当前连接未持有该聊天的活动回合（%s）", info.Status.Type)
	}
	page, _, err := client.turns(ctx, thread, "", 1)
	if err != nil {
		return codexTurn{}, err
	}
	if len(page) != 1 || page[0].Status != "inProgress" || !validID(page[0].ID) || expected != "" && page[0].ID != expected {
		return codexTurn{}, errors.New("指定的工作回合已结束或已变更")
	}
	return page[0], nil
}

func (n *node) activeTaskTurn(ctx context.Context, thread, taskID, expected string) (string, error) {
	turn, err := n.runtime.activeTurn(ctx, thread, expected)
	if err != nil {
		return "", err
	}
	d, _ := n.view()
	for _, item := range turn.Items {
		if item.Type != "userMessage" {
			continue
		}
		id := item.eventID()
		for _, p := range d.Pending {
			if p.Attempted && p.Thread == thread && p.Event.Task == taskID && (p.Event.ID == id || p.Event.ID == item.ClientID) {
				return turn.ID, nil
			}
		}
		break // The input that started the turn establishes task ownership.
	}
	return "", errors.New("活动回合并非由此任务发起")
}
