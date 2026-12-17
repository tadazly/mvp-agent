package main

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

func (e envelope) isReport() bool {
	return e.From == "dispatcher" && e.To == "origin" || e.From == "worker" && e.To == "dispatcher"
}

func validSummary(s string) bool {
	return s == "" || (strings.TrimSpace(s) != "" && utf8.RuneCountInString(s) <= 280 &&
		strings.IndexFunc(s, unicode.IsControl) < 0 && !strings.ContainsAny(s, "\u2028\u2029"))
}

// Keep the full native event identity in a short reference. It also lets older
// Codex histories that omit clientId confirm the exact queued or steered input.
func reportRef(id string) string {
	b, _ := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	return "#" + base64.RawURLEncoding.EncodeToString(b)
}

func reportEventID(token string) string {
	if len(token) != 22 {
		return ""
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(b) != 16 {
		return ""
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

var reportStates = map[string]string{
	"accepted": "已接单", "running": "进行中", "needs_input": "需要补充", "paused": "已暂停", "done": "已完成", "failed": "失败",
}

func (e envelope) reportMessage() string {
	sender := "工作方回报"
	if label := reportKinds[e.ReportKind]; e.From == "worker" && label != "" {
		sender += " · " + label
	}
	if e.From == "dispatcher" {
		sender = "主调度"
		if e.senderName != "" {
			sender = strings.Join(strings.Fields(e.senderName), " ") + " " + sender
		}
		if state := reportStates[e.State]; state != "" {
			sender += " · " + state
		}
	}
	body := e.Summary
	if body == "" {
		body = e.Text
	}
	msg := "[mvp-agent] " + sender + "　" + body
	if len(e.Files) > 0 {
		msg += fmt.Sprintf("（附件 %d 件）", len(e.Files))
	}
	if u := e.LatestOriginUpdate; u != nil {
		msg += fmt.Sprintf("\n委托方补充 #%d", u.Revision)
		if u.Text != body {
			msg += "　" + u.Text
		}
	}
	taskPrefix, _, _ := strings.Cut(e.Task, "-")
	return msg + "〔任务 " + taskPrefix + " · 详情 " + reportRef(e.ID) + "〕"
}

func (n *node) prepareReport(thread string, e *envelope) error {
	if !e.isReport() {
		return nil
	}
	if e.To == "origin" {
		d, _ := n.view()
		e.senderName = d.Hosts[d.Local[e.Task].HostID].Name
		if e.Summary != "" && validID(thread) && validID(e.ID) {
			// receive normally archives before publishing an update to waiters.
			// Rebuild a missing snapshot from the durable pending event.
			if _, err := os.Stat(n.reportPath(thread, e.ID)); err == nil {
				return nil
			}
		}
	}
	return n.archiveReport(thread, e)
}

func (n *node) reportPath(thread, id string) string {
	return filepath.Join(n.dir, "reports", thread, id+".json")
}

// Store per-event details outside state.json so a growing history does not
// increase the cost of unrelated queue transactions.
func (n *node) archiveReport(thread string, e *envelope) error {
	if !validID(thread) || !validID(e.ID) {
		return errors.New("回报缺少有效的聊天或消息标识")
	}
	path := n.reportPath(thread, e.ID)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return saveJSON(path, e)
}

func (n *node) readReport(thread, ref string) (envelope, error) {
	var e envelope
	id := reportEventID(strings.TrimPrefix(ref, "#"))
	if id == "" || !validID(thread) {
		return e, errors.New("无效的回报编号")
	}
	err := readJSON(n.reportPath(thread, id), &e)
	if errors.Is(err, os.ErrNotExist) {
		return envelope{}, errAccess
	}
	if err != nil {
		return envelope{}, err
	}
	d, _ := n.view()
	if e.ID != id || !e.isReport() {
		return envelope{}, errAccess
	}
	if job := d.Local[e.Task]; e.To == "origin" && job.Origin == thread {
		if !job.filesReady(e.Files) {
			return envelope{}, errors.New("这条回报的附件仍在校验")
		}
		e.Files = n.localFileRefs(e.Task, e.Files)
		return e, nil
	}
	if e.To == "dispatcher" && d.Host.Dispatcher == thread && d.Tasks[e.Task].Task.ID == e.Task {
		return e, nil
	}
	return envelope{}, errAccess
}
