package main

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

var reportKinds = map[string]string{
	"progress": "普通进度", "completed": "完成交付", "submitted": "已提交", "blocked": "遇到阻塞", "needs_input": "等待确认",
}

// Structured states always win. Older agents also use running for important
// intermediate deliveries, so guard common unambiguous phrases in either field.
var milestoneText = regexp.MustCompile(`(?i)(已(?:经)?(?:完成|提交|推送|推到|推至|推\s*QA|交付|发布|部署|修复|更新到)|` +
	`(?:任务|修复|修改|交付|提交|推送|验收)(?:完成|成功)|(?:验证服|预览)已(?:更新|就绪)|可(?:以)?(?:复验|验收|亲验)|` +
	`(?:遇到|出现|当前|存在|发生)阻塞|阻塞[：:]|受阻|无法继续|(?:请|等待|需(?:要)?)(?:用户)?确认|需(?:要)?(?:用户)?(?:协调|补充)|` +
	`\b(?:completed|committed|pushed|blocked|needs confirmation|ready for review)\b)`)

func (a args) promoteReport() bool {
	if a.Mode != "status_only" || a.SilentByRequest || a.fileStage {
		return false
	}
	switch a.State {
	case "done", "failed", "needs_input", "paused":
		return true
	}
	if a.ReportKind != "" {
		return a.ReportKind != "progress"
	}
	return milestoneText.MatchString(a.Summary) || milestoneText.MatchString(a.Text)
}

const reportProtocol = "Mvp-Agent-Report-Receipts"

type reportDelivery struct {
	Event     string    `json:"eventId"`
	Sequence  uint64    `json:"reportSequence"`
	Stage     string    `json:"stage"`
	Reason    string    `json:"reason,omitempty"`
	SentAt    time.Time `json:"sentAt"`
	UpdatedAt time.Time `json:"updatedAt"`
	AlertedAt time.Time `json:"alertedAt,omitzero"`
}

// Keep the exact result on the existing idempotency receipt. Only live events
// need an acknowledgement index, and status reads a bounded recent history.
func (d *db) trackReport(key string, e envelope) *reportDelivery {
	if d.OpenReports == nil {
		d.OpenReports = make(map[string]string)
	}
	d.OpenReports[e.ID] = key
	job := d.Tasks[e.Task]
	job.ReportKeys = append(job.ReportKeys, key)
	if len(job.ReportKeys) > receiptLimit {
		job.ReportKeys = job.ReportKeys[len(job.ReportKeys)-receiptLimit:]
	}
	d.Tasks[e.Task] = job
	return &reportDelivery{Event: e.ID, Sequence: e.Sequence, Stage: "pending", SentAt: e.SentAt, UpdatedAt: e.SentAt}
}

func (d db) reportHistory(id string) []reportDelivery {
	var reports []reportDelivery
	for _, key := range d.Tasks[id].ReportKeys {
		if r := d.Receipts[key].Report; r != nil {
			reports = append(reports, *r)
		}
	}
	return reports
}

func (d db) withReport(key string, result controlResult) controlResult {
	r := d.Receipts[key].Report
	if r == nil {
		return result
	}
	result.Report, result.Status = r, r.Stage
	result.Notification = ""
	switch r.Stage {
	case "applied", "admitted":
		result.Detail = ""
	case "legacy_queued":
		result.Status = "queued"
		result.Notification = "旧版委托端仅确认接收回报，无法核实 Codex 是否收到。"
	default:
		result.Notification = "委托方 Codex 尚未确认收下回报。用 status(taskId).reportDeliveries 按 reportSequence 核对，勿重复发送。"
	}
	if r.Stage == "delayed" {
		result.Detail = "委托端排队投递遇到错误，正在重试"
	}
	if r.Reason == "disconnected" {
		result.Detail = errAppServerDisconnected.Error()
		result.Notification = "委托端插件与 Codex App Server 断开，尚未确认进入聊天。请检查委托端后台，勿重复发单。"
	}
	return result
}

func fallbackReason(detail string) string {
	switch {
	case strings.Contains(detail, errAppServerDisconnected.Error()):
		return "disconnected"
	case strings.Contains(detail, "（notLoaded）"):
		return "not_loaded"
	case strings.Contains(detail, "（idle）"):
		return "idle"
	case strings.Contains(detail, "暂停通知"):
		return "paused"
	}
	return ""
}

// Authenticated peer + outstanding random wire ID bind a follow-up receipt to
// one report. Queue admission can race the original queued acknowledgement.
func (d *db) advanceReport(peer string, a originAck) {
	key, ok := d.OpenReports[a.ID]
	rec := d.Receipts[key]
	r := rec.Report
	if !ok || r == nil || r.Event != a.ID || peer == "" || !d.Peers[peer] || d.Tasks[rec.Task].Peer != peer {
		return
	}
	stage, reason := a.Status, fallbackReason(a.Detail)
	if !a.Tracked && (stage == "queued" || stage == "") {
		stage = "legacy_queued"
	}
	if stage == "delayed" {
		reason = a.Reason
	}
	if r.Stage == "delayed" && stage == "delayed" && reason == "disconnected" {
		r.Reason = reason
	}
	if r.Stage == "delayed" && stage != "admitted" || r.Stage == "queued" && (stage == "received" || stage == "unconfirmed") ||
		r.Stage == "unconfirmed" && stage == "received" || r.Stage == stage && r.Reason == reason {
		return
	}
	r.Stage, r.Reason, r.UpdatedAt = stage, reason, time.Now().UTC()
	switch stage {
	case "admitted", "applied", "legacy_queued":
		delete(d.OpenReports, a.ID)
		if !r.AlertedAt.IsZero() {
			d.retireReportAlert(rec.Task)
		}
	}
}

// An alert can wait behind another turn. Withdraw only unattempted alerts
// when all reports they describe have since been acknowledged.
func (d *db) retireReportAlert(taskID string) {
	for _, key := range d.OpenReports {
		if rec := d.Receipts[key]; rec.Task == taskID && rec.Report != nil && !rec.Report.AlertedAt.IsZero() {
			return
		}
	}
	d.Pending = slices.DeleteFunc(d.Pending, func(p delivery) bool {
		return p.Event.From == "delivery" && p.Event.Task == taskID && !p.Attempted
	})
}

func (d *db) putOriginAck(host string, a originAck) {
	if d.OriginAcks == nil {
		d.OriginAcks = map[string]originAck{}
	}
	d.OriginAcks[receivedKey(host, a.ID)] = a
}

func (d *db) reportAdmission(p delivery) {
	if p.RemoteReport != "" {
		d.putOriginAck(d.Local[p.Event.Task].HostID, originAck{ID: p.RemoteReport, Status: "admitted", Tracked: true})
	}
}

// Queue retries never expose arbitrary RPC errors or local paths to peers.
func (n *node) reportQueueError(p delivery, err error) error {
	reason := "queue_error"
	if errors.Is(err, errAppServerDisconnected) {
		reason = "disconnected"
	}
	if p.RemoteReport == "" || p.Admitted || p.Steer != nil || p.DeliveryError == reason {
		return nil
	}
	return n.update(func(d *db) error {
		i := d.pendingIndex(p.Event.ID, "")
		if i < 0 || d.Pending[i].Admitted || d.Pending[i].RemoteReport != p.RemoteReport {
			return nil
		}
		d.Pending[i].DeliveryError = reason
		d.putOriginAck(d.Local[p.Event.Task].HostID, originAck{ID: p.RemoteReport, Status: "delayed", Tracked: true, Reason: reason})
		return nil
	})
}

const reportAlertDelay = time.Minute

func (d db) dueReports(now time.Time) map[string][]string {
	if !d.Host.Enabled {
		return nil
	}
	var due map[string][]string
	warned := make(map[string]bool)
	for _, key := range d.OpenReports {
		rec := d.Receipts[key]
		r, job := rec.Report, d.Tasks[rec.Task]
		if r == nil || !d.Peers[job.Peer] || job.Task.NotificationsPaused || r.Reason == "paused" {
			continue
		}
		if !r.AlertedAt.IsZero() {
			warned[rec.Task] = true
			continue
		}
		if now.Sub(r.UpdatedAt) < reportAlertDelay {
			continue
		}
		if due == nil {
			due = make(map[string][]string)
		}
		due[rec.Task] = append(due[rec.Task], key)
	}
	for id := range warned {
		delete(due, id)
	}
	return due
}

// Aggregate outstanding reports for the same task. A warning is a local
// service notification, never another report to the disconnected origin.
func (n *node) alertReports(now time.Time) error {
	d, _ := n.view()
	if len(d.dueReports(now)) == 0 {
		return nil
	}
	return n.update(func(d *db) error {
		for id, keys := range d.dueReports(now) {
			job := d.Tasks[id]
			reason := "等待委托端 Codex 接收回执"
			var sequence uint64
			for _, key := range keys {
				r := d.Receipts[key].Report
				r.AlertedAt = now
				sequence = max(sequence, r.Sequence)
				if r.Reason == "disconnected" {
					reason = "委托端插件与 Codex App Server 断开"
				}
			}
			text := fmt.Sprintf("投递告警。%s，%d 条回报超过 60 秒未确认，最新序号 %d。先查 status(taskId).reportDeliveries，已恢复则忽略。请在主调度说明情况，不要重发、重做或回复此告警。", reason, len(keys), sequence)
			d.emit(job, "delivery", "dispatcher", text, job.Task.State)
		}
		return nil
	})
}
