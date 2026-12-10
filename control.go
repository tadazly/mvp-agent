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
	Task          string   `json:"taskId"`
	HostID        string   `json:"hostId,omitempty"`
	Mode          string   `json:"mode"`
	Status        string   `json:"deliveryStatus"`
	Turn          string   `json:"turnId,omitempty"`
	Detail        string   `json:"detail,omitempty"`
	Notification  string   `json:"notification,omitempty"`
	AttachmentIDs []string `json:"attachmentIds,omitempty"`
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

// A live request is applied by the host now. It never enters an offline retry queue.
func (n *node) hostControl(ctx context.Context, peer, caller string, a args) (controlResult, error) {
	result := controlResult{Task: a.Task, Mode: a.Mode}
	if result.Mode == "" {
		result.Mode = "queue"
	}
	if !validID(a.Task) || !validID(caller) || len(a.Files) != 0 || len(a.AttachmentIDs) > maxSendFiles || !validFileIDs(a.AttachmentIDs) || (result.Mode == "interrupt" && len(a.AttachmentIDs) != 0) || len(a.Key) == 0 || len(a.Key) > 160 || a.State != "" || a.Resume ||
		(a.Turn != "" && !validID(a.Turn)) || (result.Mode != "queue" && result.Mode != "steer" && result.Mode != "interrupt") ||
		(result.Mode == "interrupt" && len(a.Text) > 32*1024 || result.Mode != "interrupt" && !validText(a.Text)) {
		return result, errors.New("工作控制需要有效的 taskId、requestId 和投递方式，引导或排队还需要正文")
	}
	n.controlMu.Lock()
	defer n.controlMu.Unlock()
	d, _ := n.view()
	from, to, thread, err := d.controlTarget(peer, caller, a)
	if err != nil {
		return result, err
	}
	if a.Summary != "" && (from != "worker" || to != "dispatcher" || result.Mode != "steer" || !validSummary(a.Summary)) {
		return result, errors.New("工作控制仅允许工作方向主调度引导时附一行回报摘要")
	}
	t := d.Tasks[a.Task]
	key := digest(caller + "\x00" + a.Task + "\x00" + a.Key)
	fp := signature(a)
	if old, ok := d.Controls[key]; ok {
		if old.Fingerprint != fp {
			return result, errRequest
		}
		result.Status, result.Turn, result.Detail = old.Status, old.Turn, old.Detail
		return result, nil
	}
	if result.Mode == "queue" {
		if to != "worker" || a.Turn != "" {
			return result, errors.New("排队的工作指示需要指定 worker，并省略 expectedTurnId")
		}
	}
	if old, ok := d.Receipts[key]; ok {
		if old.Fingerprint != fp {
			return result, errRequest
		}
		result.Status = "queued"
		return result, nil
	}
	files, err := t.Task.selectFiles(a.AttachmentIDs, peer != "")
	if err != nil {
		return result, err
	}
	if result.Mode == "queue" {
		err := n.update(func(s *db) error {
			t := s.Tasks[a.Task]
			if !s.Host.Enabled || (peer != "" && !s.Peers[peer]) || s.Host.Dispatcher != d.Host.Dispatcher || t.Task.Worker != thread {
				return errAccess
			}
			resumeWorker := t.WorkerPaused
			t.WorkerPaused = false
			if from == "origin" {
				t.Task.addOriginUpdate(a.Text, "queued")
			}
			if t.Task.State == "paused" {
				s.reportWorkerState(&t, "running", "工作会话已收到新的工作指示。", time.Now().UTC())
			}
			s.Tasks[a.Task] = t
			p := s.emit(t, from, to, a.Text, t.Task.State)
			p.ResumeWorker, p.Event.Files = resumeWorker, files
			s.Receipts[key] = receipt{Task: a.Task, Fingerprint: fp}
			return nil
		})
		result.Status = "queued"
		return result, err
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
	result.Turn = turn
	var e envelope
	if result.Mode == "steer" {
		e = envelope{ID: uuid(), Task: a.Task, From: from, To: to, Text: a.Text, Summary: a.Summary, State: t.Task.State, Mode: "steer", SentAt: time.Now().UTC()}
		e.Files = n.localFileRefs(a.Task, files)
		if err := n.prepareReport(thread, &e); err != nil {
			return result, err
		}
	}
	// Persist the pinned turn before calling Codex. After an ambiguous transport
	// failure or process exit, replay returns this receipt without issuing a second control.
	result.Status = "unconfirmed"
	result.Detail = "请核对任务状态；相同 requestId 不会再次执行控制。"
	var revision int
	err = n.update(func(s *db) error {
		if !s.Host.Enabled || (peer != "" && !s.Peers[peer]) || s.Host.Dispatcher != d.Host.Dispatcher || s.Tasks[a.Task].Task.Worker != t.Task.Worker {
			return errAccess
		}
		if _, used := s.Receipts[key]; used {
			return errRequest
		}
		s.rememberControl(key, fp, result)
		if from == "origin" && result.Mode == "steer" {
			t := s.Tasks[a.Task]
			revision = t.Task.addOriginUpdate(a.Text, "unconfirmed")
			t.Task.Updated = time.Now().UTC()
			s.Tasks[a.Task] = t
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	if result.Mode == "steer" {
		err = n.runtime.steer(ctx, thread, turn, e)
	} else {
		err = n.runtime.call(ctx, "turn/interrupt", fields{"threadId": thread, "turnId": turn}, nil)
	}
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
		if revision > 0 {
			t := s.Tasks[a.Task]
			t.Task.OriginUpdates[revision-1].DeliveryStatus = result.Status
			s.Tasks[a.Task] = t
		}
		if result.Mode == "interrupt" && result.Status == "applied" && to == "worker" {
			t := s.Tasks[a.Task]
			s.pauseWorker(t)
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

func (n *node) activeTaskTurn(ctx context.Context, thread, taskID, expected string) (string, error) {
	return n.taskTurn(ctx, &n.runtime, thread, taskID, expected, false)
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

func (n *node) taskTurn(ctx context.Context, client *codexClient, thread, taskID, expected string, origin bool) (string, error) {
	turn, err := client.activeTurn(ctx, thread, expected)
	if err != nil {
		return "", err
	}
	if origin {
		if n.ownsOriginTurn(thread, taskID, turn) {
			return turn.ID, nil
		}
		return "", errors.New("当前回合未明确处理这一项委托")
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
