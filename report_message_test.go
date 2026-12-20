package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestReportSummaryAndExactDetails(t *testing.T) {
	n := testNode(t)
	chat, taskID, hostID := uuid(), uuid(), "test-host"
	l := link{Pin: hostID}
	must(t, n.update(func(d *db) error {
		d.Hosts[hostID] = pairedHost{Name: "测试主机", Link: l}
		d.Local[taskID] = newOriginTask(taskID, chat, hostID, "检查预览", "running")
		return nil
	}))
	first := envelope{ID: uuid(), Task: taskID, From: "dispatcher", To: "origin", State: "running",
		Text: "预览记录和校验值", Summary: "预览已生成，等待确认。", Sequence: 1}
	second := first
	second.ID, second.State, second.Sequence = uuid(), "done", 2
	second.Summary, second.Text = "预览已通过验收。", "最终验收记录"
	must(t, n.receive(l, first))
	must(t, n.receive(l, second))
	d, _ := n.view()
	first, second = d.Pending[0].Event, d.Pending[1].Event
	must(t, n.prepareReport(chat, &first))
	ref, msg := reportRef(first.ID), first.message()
	if !strings.Contains(msg, "测试主机 主调度 · 进行中") || !strings.Contains(msg, first.Summary) ||
		strings.Contains(msg, first.Text) || strings.Contains(msg, "eventId") || strings.Contains(msg, "\n") {
		t.Fatal("expected a directly readable summary", msg)
	}
	history, err := openStore(n.dir)
	must(t, err)
	restarted := &node{dir: n.dir, store: history}
	ctx := context.Background()
	v, err := restarted.invoke(ctx, "status", chat, args{ReportRef: ref})
	must(t, err)
	if e := v.(envelope); e.ID != first.ID || e.Text != first.Text || e.Sequence != 1 {
		t.Fatal("read a different event", e)
	}
	v, err = restarted.invoke(ctx, "status", chat, args{Task: ref})
	must(t, err)
	if v.(task).ID != taskID {
		t.Fatal("report reference addressed the wrong task")
	}
	for _, a := range []args{{Task: ref}, {ReportRef: ref}} {
		if _, err := restarted.invoke(ctx, "status", uuid(), a); !errors.Is(err, errAccess) {
			t.Fatal("unrelated chat read a report", err)
		}

	}
	if _, err := restarted.invoke(ctx, "status", chat, args{ReportRef: ref, Resume: true}); err == nil {
		t.Fatal("detail lookup accepted a state change")
	}
	silent := second
	silent.ID, silent.Mode, silent.Sequence = uuid(), "status_only", 3
	must(t, restarted.receive(l, silent))
	after := uint64(2)
	v, err = restarted.invoke(ctx, "status", chat, args{Task: taskID, WaitSeconds: 1, AfterSequence: &after})
	must(t, err)
	wait := v.(reportWaitResult)
	d, _ = restarted.view()
	if wait.Last != silent.Summary || wait.LastSummary != "" || wait.LastReportRef == "" || len(d.Pending) != 2 {
		t.Fatal("silent update did not directly return the summary", wait)
	}
	v, err = restarted.invoke(ctx, "status", chat, args{ReportRef: wait.LastReportRef})
	must(t, err)
	if v.(envelope).Text != silent.Text || v.(envelope).Sequence != 3 {
		t.Fatal("silent report lost the exact details", v)
	}
	raw, err := json.Marshal(first)
	must(t, err)
	for _, content := range []string{msg, "[mvp-agent] legacy\n" + string(raw)} {
		body, err := json.Marshal([]fields{{"type": "text", "text": content}})
		must(t, err)
		item := turnItem{Type: "userMessage", Content: body}
		if item.eventID() != first.ID || (codexTurn{Items: []turnItem{item}}).containsEvent(second.ID) {
			t.Fatal("history lost exact event identity")
		}
		item.Type = "agentMessage"
		if item.eventID() != "" {
			t.Fatal("quoted report acknowledged as user input")
		}
	}
}

func TestCommitInstructionOnTaskPrompts(t *testing.T) {
	for _, route := range []struct {
		from, to string
		want     bool
	}{
		{"origin", "dispatcher", true},
		{"origin", "worker", true},
		{"dispatcher", "worker", true},
		{"worker", "dispatcher", false},
		{"dispatcher", "origin", false},
		{"service", "dispatcher", false},
		{"delivery", "dispatcher", false},
		{"subagent", "dispatcher", false},
	} {
		for _, required := range []bool{false, true} {
			e := envelope{ID: uuid(), Task: uuid(), From: route.from, To: route.to, Text: "检查变更", requireWorker: required}
			header, body, _ := strings.Cut(e.message(), "\n")
			if !route.want {
				if strings.Contains(header, "提交负责人：") {
					t.Fatal(header)
				}
				continue
			}
			for _, field := range []string{"仅适用于本次委托任务", "任务：", "关联人：", "提交负责人："} {
				if strings.Count(header, field) != 1 {
					t.Fatal(header)
				}
				_, header, _ = strings.Cut(header, field)
			}
			var got envelope
			must(t, json.Unmarshal([]byte(body), &got))
			if got.ID != e.ID || got.Text != e.Text {
				t.Fatal(body)
			}
		}
	}
}

func TestPromptDoesNotRepeatOriginUpdate(t *testing.T) {
	for _, mode := range []string{"queue", "steer"} {
		u := &originUpdate{Revision: 4, Text: "把两个入口都验证一遍", DeliveryStatus: "pending"}
		e := envelope{ID: uuid(), Task: uuid(), From: "origin", To: "dispatcher", Text: u.Text, Mode: mode, LatestOriginUpdate: u, requireWorker: true}
		msg := e.message()
		if strings.Count(msg, u.Text) != 1 || !strings.Contains(msg, `"latestOriginUpdate":{"revision":4}`) || strings.Contains(msg, "deliveryStatus") {
			t.Fatal(msg)
		}
		body, err := json.Marshal([]fields{{"type": "text", "text": msg}})
		must(t, err)
		if (turnItem{Type: "userMessage", Content: body}).eventID() != e.ID || u.Text != e.Text || u.DeliveryStatus != "pending" {
			t.Fatal("lost delivery identity or changed stored history")
		}
		e.Text = "早先的指示"
		if !strings.Contains(e.message(), e.Text) || !strings.Contains(e.message(), u.Text) {
			t.Fatal(e.message())
		}
		e.From = "worker"
		e.Summary = u.Text
		if strings.Count(e.message(), u.Text) != 1 || !strings.Contains(e.message(), "补充 #4") {
			t.Fatal(e.message())
		}
	}
}

func TestCompactWorkerReportPreservesTaskChanges(t *testing.T) {
	e := envelope{ID: uuid(), Task: uuid(), From: "worker", To: "dispatcher", Text: "完整的工作记录",
		Summary: "预览已交付", Files: []fileRef{{ID: uuid(), Name: "preview.txt"}},
		LatestOriginUpdate: &originUpdate{Revision: 3, Text: "只验收封面"}}
	msg := e.message()
	for _, want := range []string{"工作方回报", e.Summary, "附件 1 件", "委托方补充 #3　只验收封面"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("missing %q in %s", want, msg)
		}
	}
	e.Summary = ""
	if !strings.Contains(e.message(), e.Text) {
		t.Fatal("legacy sender lost its report")
	}
	for _, invalid := range []string{" ", "one\ntwo", strings.Repeat("字", 281)} {
		if validSummary(invalid) {
			t.Fatal("invalid summary accepted")
		}
	}
}
