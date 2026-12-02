package main

import (
	"context"
	"errors"
	"time"
)

const originSteerHeader = "Mvp-Agent-Origin-Steer"
const originSteerProtocol = "2"

type originAck struct {
	ID     string `json:"eventId"`
	Status string `json:"deliveryStatus,omitempty"`
	Turn   string `json:"turnId,omitempty"`
	Detail string `json:"detail,omitempty"`
}

func (a originAck) valid() bool {
	if !validID(a.ID) || a.Turn != "" && !validID(a.Turn) || len(a.Detail) > 2048 {
		return false
	}
	switch a.Status {
	case "":
		return a.Turn == "" && a.Detail == ""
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
	d, _ := n.view()
	if d.pendingIndex(a.ID, peer) < 0 {
		return nil
	}
	return n.update(func(d *db) error {
		i := d.pendingIndex(a.ID, peer)
		if i < 0 {
			return nil
		}
		p := d.Pending[i]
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
		} else if a.Status != "" {
			return errors.New("此消息无需引导回执")
		}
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
