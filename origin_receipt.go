package main

import (
	"context"
	"errors"
	"time"
)

const originSteerHeader = "Mvp-Agent-Origin-Steer"
const originSteerProtocol = "2"

type originAck struct {
	Tracked bool   `json:"tracked,omitempty"`
	Reason  string `json:"reason,omitempty"`
	ID      string `json:"eventId"`
	Status  string `json:"deliveryStatus,omitempty"`
	Turn    string `json:"turnId,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

func (a originAck) valid() bool {
	if !validID(a.ID) || a.Turn != "" && !validID(a.Turn) || len(a.Detail) > 2048 {
		return false
	}
	if a.Status == "delayed" {
		return a.Tracked && a.Turn == "" && a.Detail == "" && (a.Reason == "disconnected" || a.Reason == "queue_error")
	}
	if a.Reason != "" {
		return false
	}
	switch a.Status {
	case "":
		return !a.Tracked && a.Turn == "" && a.Detail == ""
	case "admitted", "received":
		return a.Tracked && a.Turn == "" && a.Detail == ""
	case "queued":
		return true
	case "applied", "unconfirmed":
		return a.Turn != ""
	}
	return false
}

// A receiver upgraded between admission and acknowledgement may already
// have accepted the same wire ID as an ordinary queue event.
func (n *node) originDecisionOutstanding(l link, id string) bool {
	d, _ := n.view()
	if _, ok := d.OriginAcks[receivedKey(l.Pin, id)]; ok {
		return true
	}
	for _, p := range d.Pending {
		if p.Steer != nil && p.Steer.RemoteID == id && d.Local[p.Event.Task].HostID == l.Pin {
			return true
		}
	}
	return false
}

// The authenticated peer can complete only its own outstanding event.
// Provisional receipts leave the original report available for replay.
func (n *node) acknowledgeDelivery(peer string, a originAck) error {
	if !a.valid() {
		return errors.New("无效的回报回执")
	}
	d, _ := n.view()
	if d.pendingIndex(a.ID, peer) < 0 {
		// The payload leaves the transport queue on fallback. Only the
		// original peer can advance its receiver-side queue after that.
		key, open := d.OpenReports[a.ID]
		if !open || !a.Tracked || (a.Status != "admitted" && a.Status != "delayed") ||
			d.Tasks[d.Receipts[key].Task].Peer != peer {
			return nil
		}
	}
	return n.update(func(d *db) error {
		i := d.pendingIndex(a.ID, peer)
		if i < 0 {
			if a.Tracked && (a.Status == "admitted" || a.Status == "delayed") {
				d.advanceReport(peer, a)
			}
			return nil
		}
		p := d.Pending[i]
		if a.Tracked && p.Event.Mode != "steer" && p.Event.Mode != "queue" {
			return errors.New("此消息无需聊天接收回执")
		}
		if peer == "" {
			if !p.Admitted {
				d.reportAdmission(p)
			}
		} else if a.Status == "received" {
			if p.Event.Mode != "steer" {
				return errors.New("排队消息无需引导前回执")
			}
			d.advanceReport(peer, a)
			return nil
		}
		if p.ReturnKey != "" {
			rec := d.Controls[p.ReturnKey]
			if a.Status == "" {
				// Older origins acknowledge after persisting a normal queue item.
				if rec.Status == "unconfirmed" {
					return nil
				}
				a.Status, a.Detail = "queued", "委托端使用队列协议，已接收回报"
			}
			if a.Turn != "" && ((p.Event.ExpectedTurn != "" && p.Event.ExpectedTurn != a.Turn) || (rec.Turn != "" && rec.Turn != a.Turn)) {
				return errors.New("回执与原回合不符")
			}
			rec.Status, rec.Turn, rec.Detail = a.Status, a.Turn, a.Detail
			d.Controls[p.ReturnKey] = rec
		} else if a.Status != "" && !(a.Tracked && p.Event.Mode == "queue" && (a.Status == "queued" || a.Status == "admitted" || a.Status == "delayed")) {
			return errors.New("此消息无需引导回执")
		}
		d.advanceReport(peer, a)
		if a.Status != "unconfirmed" {
			d.Pending = append(d.Pending[:i], d.Pending[i+1:]...)
		}
		return nil
	})
}

func (n *node) sendOriginAck(ctx context.Context, l link, key string, a originAck) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if err := post(ctx, pinned(l), l.URL, "/v1/ack", l.Token, a, nil); err != nil {
		return err
	}
	return n.update(func(d *db) error {
		// A final decision may have replaced an in-flight provisional receipt.
		if d.OriginAcks[key] == a {
			delete(d.OriginAcks, key)
		}
		return nil
	})
}
