package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

const workerRequired = "worker_required"

var errOwnerUnavailable = errors.New("主调度控制连接不可用，请检查共享 App Server 和当前会话的启动方式")

func dispatcherRuntime(ctx context.Context, c *codexClient, id string) string {
	if !c.proxy {
		return "unknown"
	}
	if _, err := c.connect(ctx); err != nil {
		return "owner_unreachable"
	}
	info, err := c.info(ctx, id)
	if err != nil {
		return "unknown"
	}
	return info.Status.Type
}

// These receipts cross the LAN. Keep them separate from local RPC errors,
// conversation IDs, and the user's task text.
type deliveryReceipt struct {
	Event    string    `json:"eventId"`
	Revision int       `json:"originRevision"`
	Target   string    `json:"to"`
	Mode     string    `json:"requestedMode"`
	Stage    string    `json:"stage"`
	Reason   string    `json:"reason,omitempty"`
	SentAt   time.Time `json:"sentAt"`
}

const receiptLimit = 16

func (r deliveryReceipt) valid() bool {
	return validID(r.Event) && r.Revision >= 0 && (r.Target == "worker" || r.Target == "dispatcher") &&
		(r.Mode == "queue" || r.Mode == "steer") && !r.SentAt.IsZero() &&
		slices.Contains([]string{"pending", "applied", "unconfirmed", "admitted", "reviewed"}, r.Stage) &&
		slices.Contains([]string{"", "owner_unreachable", "not_loaded", "idle", "paused", "turn_unavailable", "queue_requested"}, r.Reason)
}

func (j *assignment) recordDelivery(p delivery) {
	r := deliveryReceipt{Event: p.Event.ID, Revision: p.OriginRevision, Target: p.Event.To, Mode: "steer", Stage: "pending", SentAt: p.Event.SentAt}
	if p.Event.Mode != "steer" {
		r.Mode = "queue"
		r.Reason = "queue_requested"
	}
	j.Deliveries = append(j.Deliveries, r)
	if len(j.Deliveries) > receiptLimit {
		j.Deliveries = j.Deliveries[len(j.Deliveries)-receiptLimit:]
	}
}

func (j *assignment) advance(p delivery, stage, detail string) {
	if stage == "queued" {
		stage = "pending"
	}
	if rev := p.OriginRevision; rev > 0 && rev <= len(j.Task.OriginUpdates) {
		j.Task.OriginUpdates[rev-1].DeliveryStatus = stage
	}
	for i := range j.Deliveries {
		r := &j.Deliveries[i]
		if r.Event != p.Event.ID {
			continue
		}
		r.Stage = stage
		if stage == "pending" && r.Mode == "steer" {
			switch {
			case strings.HasPrefix(detail, errOwnerUnavailable.Error()):
				r.Reason = "owner_unreachable"
			case strings.Contains(detail, "（idle）"):
				r.Reason = "idle"
			case strings.Contains(detail, "（notLoaded）"):
				r.Reason = "not_loaded"
			case strings.Contains(detail, "暂停通知"):
				r.Reason = "paused"
			default:
				r.Reason = "turn_unavailable"
			}
		}
		break
	}
}

func (d *db) finishDelivery(p delivery, stage, detail string) {
	if p.Event.From != "origin" {
		return
	}
	j := d.Tasks[p.Event.Task]
	j.advance(p, stage, detail)
	d.Tasks[p.Event.Task] = j
}

// Never retract a native submission. In older snapshots a ReturnKey plus
// a fallback receipt identifies a steer even without delivery metadata.
func (d *db) reviewUpdates(j *assignment, rev int) {
	j.Task.ReviewedRevision = max(j.Task.ReviewedRevision, rev)
	d.Pending = slices.DeleteFunc(d.Pending, func(p delivery) bool {
		if p.Event.Task != j.Task.ID || p.Event.From != "origin" || p.Event.To != "dispatcher" || p.OriginRevision <= 0 ||
			p.OriginRevision > rev || len(p.Event.Files) > 0 || p.Attempted || p.Admitted || p.Steer != nil || p.Event.Mode != "queue" {
			return false
		}
		if p.ReturnKey == "" || d.Controls[p.ReturnKey].Status != "queued" {
			return false
		}
		j.advance(p, "reviewed", "")
		rec := d.Controls[p.ReturnKey]
		rec.Status, rec.Detail = "reviewed", "调度已核对这条补充，未再次唤醒会话"
		d.Controls[p.ReturnKey] = rec
		return true
	})
}

func (n *node) reviewUpdates(thread, id string, rev int) error {
	return n.update(func(d *db) error {
		j, ok := d.Tasks[id]
		if !ok || !d.Host.Enabled || thread != d.Host.Dispatcher {
			return errAccess
		}
		if rev < 1 || rev > len(j.Task.OriginUpdates) || rev < j.Task.ReviewedRevision {
			return errors.New("请核对已处理的补充版本")
		}
		d.reviewUpdates(&j, rev)
		d.Tasks[id] = j
		return nil
	})
}
