package main

import (
	"context"
	"errors"
	"time"
)

type queueRecovery struct {
	Event string    `json:"eventId"`
	Turn  string    `json:"turnId,omitempty"`
	To    string    `json:"to"`
	At    time.Time `json:"recoveredAt"`
}

type queueHead struct {
	Reason string    `json:"reason,omitempty"`
	Count  int       `json:"pendingCount"`
	Event  string    `json:"headEventId"`
	Stage  string    `json:"headStage"`
	Sent   time.Time `json:"sentAt,omitzero"`
}

// Return only queue metadata for this task. The shared dispatcher's
// conversation, other tasks, file paths and report bodies stay private.
type queueSnapshot struct {
	Deliveries       []deliveryReceipt `json:"recentDeliveries,omitempty"`
	WorkerBound      *bool             `json:"workerBound,omitempty"`
	ReviewedRevision int               `json:"reviewedRevision,omitempty"`
	ID               string            `json:"taskId"`
	Origin           *queueHead        `json:"origin,omitempty"`
	Dispatcher       *queueHead        `json:"dispatcher,omitempty"`
	Worker           *queueHead        `json:"worker,omitempty"`
	Recovery         *queueRecovery    `json:"lastQueueRecovery,omitempty"`
}

// Keep peer-supplied strings out of the status result except for IDs
// and the documented stages. A missing/invalid reply is never an empty queue.
func (s queueSnapshot) validHost(id string) bool {
	if len(s.Deliveries) > receiptLimit || s.ReviewedRevision < 0 {
		return false
	}
	for _, r := range s.Deliveries {
		if !r.valid() {
			return false
		}
	}
	if s.ID != id || s.Origin != nil {
		return false
	}
	if r := s.Recovery; r != nil && (!validID(r.Event) || r.Turn != "" || r.To != "dispatcher" || r.At.IsZero()) {
		return false
	}
	for _, h := range []*queueHead{s.Dispatcher, s.Worker} {
		if h == nil {
			continue
		}
		if h.Count < 1 || !validID(h.Event) || h.Reason != "" {
			return false
		}
		switch h.Stage {
		case "pending", "paused", "waiting_files", "attempted", "admitted", "awaiting_turn_end":
		default:
			return false
		}
	}
	return true
}

func (d db) queueSnapshot(t task, hosted bool) queueSnapshot {
	s := queueSnapshot{ID: t.ID, Recovery: t.LastQueueRecovery}
	if hosted {
		bound := t.Worker != ""
		s.WorkerBound = &bound
		s.Deliveries = d.Tasks[t.ID].Deliveries
		s.ReviewedRevision = t.ReviewedRevision
	}
	for _, p := range d.Pending {
		if p.Event.Task != t.ID || p.Thread == "" || p.Peer != "" || p.Steer != nil {
			continue
		}
		var target **queueHead
		switch {
		case hosted && p.Event.To == "dispatcher":
			target = &s.Dispatcher
		case hosted && p.Event.To == "worker":
			target = &s.Worker
		case !hosted && p.Event.To == "origin":
			target = &s.Origin
		default:
			continue
		}
		if *target == nil {
			stage := "pending"
			switch {
			case p.ObservedTurn != "":
				stage = "awaiting_turn_end"
			case p.Admitted:
				stage = "admitted"
			case d.paused(p):
				stage = "paused"
			case !t.filesReady(p.Event.Files):
				stage = "waiting_files"
			case p.Attempted:
				stage = "attempted"
			}
			*target = &queueHead{Event: p.Event.ID, Stage: stage, Sent: p.Event.SentAt, Reason: p.DeliveryError}
		}
		(*target).Count++
	}
	return s
}

type queueQuery struct {
	Task   string `json:"taskId"`
	Origin string `json:"originThreadId"`
}

func (n *node) hostQueue(peer string, q queueQuery) (queueSnapshot, error) {
	d, _ := n.view()
	t, ok := d.Tasks[q.Task]
	if !ok || !d.Host.Enabled || !d.Peers[peer] || t.Peer != peer || t.Task.Origin != q.Origin {
		return queueSnapshot{}, errAccess
	}
	s := d.queueSnapshot(t.Task, true)
	if s.Recovery != nil {
		r := *s.Recovery
		r.Turn = ""
		s.Recovery = &r
	}
	return s, nil
}

type queueResult struct {
	task
	Local     queueSnapshot  `json:"localQueue"`
	Host      *queueSnapshot `json:"hostQueue,omitempty"`
	HostError string         `json:"hostQueueError,omitempty"`
}

func (n *node) inspectQueue(ctx context.Context, thread string, a args) (queueResult, error) {
	if !validID(a.Task) || a.Resume || a.WaitSeconds != 0 || a.AfterSequence != nil {
		return queueResult{}, errors.New("inspectQueue 需要指定 taskId，不能同时恢复通知或等待回报")
	}
	d, _ := n.view()
	if t, ok := d.Local[a.Task]; ok && t.Origin == thread {
		result := queueResult{task: n.fileStatus(t), Local: d.queueSnapshot(t, false)}
		h, err := d.originHost(thread, t.ID, "")
		if err != nil {
			result.HostError = err.Error()
			return result, nil
		}
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		var host queueSnapshot
		err = post(ctx, pinned(h.Link), h.Link.URL, "/v1/queue/status", h.Link.Token, queueQuery{t.ID, thread}, &host)
		if err != nil || !host.validHost(t.ID) {
			result.HostError = "无法核实该任务的主机队列，请确认主机在线、已接单且支持队列查询"
		} else {
			result.Host = &host
		}
		return result, nil
	}
	if t, ok := d.Tasks[a.Task]; ok && (thread == d.Host.Dispatcher || thread == t.Task.Worker) {
		t.Task.DispatchMode = d.Host.DispatchMode
		if thread == d.Host.Dispatcher {
			t.Task.Watches = d.taskWatches(thread, a.Task)
			t.Task.ReportDeliveries = d.reportHistory(a.Task)
		}
		return queueResult{task: n.fileStatus(t.Task), Local: d.queueSnapshot(t.Task, true)}, nil
	}
	return queueResult{}, errAccess
}
