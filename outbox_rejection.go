package main

import (
	"errors"
	"net/http"
	"strings"
	"time"
)

type rejectedNotice struct {
	ID      string    `json:"messageId"`
	Request string    `json:"requestId,omitempty"`
	To      string    `json:"to"`
	Reason  string    `json:"reason"`
	At      time.Time `json:"rejectedAt"`
}

// Only explicit rejections by the pinned peer can leave the retry queue.
// A lost response, network failure or service outage must keep its position.
func rejectionReason(m submission, err error) string {
	var f *httpFailure
	if !errors.As(err, &f) {
		return ""
	}
	if m.To == "worker" && (f.code == http.StatusBadRequest || f.code == http.StatusConflict) &&
		strings.Contains(f.message, "未绑定工作会话") {
		return "worker_unbound"
	}
	if f.code == http.StatusBadRequest {
		return "bad_request"
	}
	return ""
}

func (n *node) rejectSubmission(l link, m submission, reason string) error {
	return n.update(func(d *db) error {
		t := d.Local[m.Task]
		if d.Hosts[t.HostID].Link != l || t.Origin != m.Origin {
			return errAccess
		}
		for i, p := range d.Outbox {
			if p.ID != m.ID {
				continue
			}
			if d.Rejected == nil {
				d.Rejected = map[string]submission{}
			}
			d.Rejected[p.ID] = p
			dest := p.To
			if dest == "" {
				dest = "dispatcher"
			}
			t.Rejected = append(t.Rejected, rejectedNotice{p.ID, p.RequestID, dest, reason, time.Now().UTC()})
			if p.New && t.State == "queued" {
				t.State = "failed"
				t.Last = "主机明确拒绝了新委托，请核对参数后重新提交。"
			}
			d.Local[m.Task] = t
			d.Outbox = append(d.Outbox[:i], d.Outbox[i+1:]...)
			break
		}
		return nil
	})
}

func rejectedDetail(reason string) string {
	if reason == "worker_unbound" {
		return "主机尚未绑定工作会话。已隔离此消息，后续消息可继续。请核对最新状态，必要时以新 requestId 发给 dispatcher。"
	}
	return "主机拒绝了请求。已保留原消息并停止重试，请核对参数后使用新 requestId。"
}
