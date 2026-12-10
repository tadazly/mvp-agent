package main

import (
	"context"
	"errors"
	"time"
)

const maxReportWait = 30

type reportWaitResult struct {
	task
	WaitStatus string `json:"waitStatus"`
}

// The open tool call belongs to the origin conversation. Reading a report
// here never injects a user message, creates a turn or acknowledges a steer.
func (n *node) waitForReport(ctx context.Context, thread string, a args) (reportWaitResult, error) {
	if !validID(a.Task) || a.Resume || a.WaitSeconds < 1 || a.WaitSeconds > maxReportWait {
		return reportWaitResult{}, errors.New("等待回报需要一个委托 taskId 和 1 到 30 秒的 waitSeconds")
	}
	var after uint64
	if a.AfterSequence != nil {
		after = *a.AfterSequence
	}
	timer := time.NewTimer(time.Duration(a.WaitSeconds) * time.Second)
	defer timer.Stop()
	timedOut := false
	for {
		d, changed := n.view()
		t, ok := d.Local[a.Task]
		if !ok || t.Origin != thread {
			return reportWaitResult{}, errAccess
		}
		if after > t.Sequence {
			return reportWaitResult{}, errors.New("afterSequence 超过本任务的最新 reportSequence")
		}
		if t.LastReportRef != "" && t.LastSummary != "" {
			t.Last, t.LastSummary = t.LastSummary, ""
		}
		if t.Sequence > after {
			if _, err := t.selectFiles(t.ReportFiles, true); err == nil {
				return reportWaitResult{n.fileStatus(t), "updated"}, nil
			}
		}
		if timedOut {
			return reportWaitResult{n.fileStatus(t), "timeout"}, nil
		}
		select {
		case <-ctx.Done():
			return reportWaitResult{}, ctx.Err()
		case <-changed:
		case <-timer.C:
			timedOut = true
		}
	}
}
