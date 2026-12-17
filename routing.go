package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

type args struct {
	ReportKind       string    `json:"reportKind,omitempty"`
	SilentByRequest  bool      `json:"silentByRequest,omitempty"`
	DispatchMode     string    `json:"dispatchMode,omitempty"`
	CoordinationOnly bool      `json:"coordinationOnly,omitempty"`
	ReviewedRevision int       `json:"reviewedRevision,omitempty"`
	Listen           string    `json:"listen,omitempty"`
	Workspace        string    `json:"workspace,omitempty"`
	Stop             bool      `json:"stop,omitempty"`
	AllowFrom        *[]string `json:"allowFrom,omitempty"`
	ListPeers        bool      `json:"listPeers,omitempty"`
	RevokePeerID     string    `json:"revokePeerId,omitempty"`
	Code             string    `json:"code,omitempty"`
	HostID           string    `json:"hostId,omitempty"`
	Name             string    `json:"name,omitempty"`
	Task             string    `json:"taskId,omitempty"`
	Text             string    `json:"text,omitempty"`
	Summary          string    `json:"summary,omitempty"`
	ReportRef        string    `json:"reportRef,omitempty"`
	Key              string    `json:"requestId,omitempty"`
	To               string    `json:"to,omitempty"`
	State            string    `json:"state,omitempty"`
	Source           string    `json:"sourceThreadId,omitempty"`
	Query            string    `json:"query,omitempty"`
	Cursor           string    `json:"cursor,omitempty"`
	Mode             string    `json:"mode,omitempty"`
	AgentPath        string    `json:"agentPath,omitempty"`
	Action           string    `json:"action,omitempty"`
	ParentTurn       string    `json:"parentTurnId,omitempty"`
	Turn             string    `json:"expectedTurnId,omitempty"`
	Resume           bool      `json:"resume,omitempty"`
	InspectQueue     bool      `json:"inspectQueue,omitempty"`
	WaitSeconds      int       `json:"waitSeconds,omitempty"`
	AfterSequence    *uint64   `json:"afterSequence,omitempty"`
	OriginRevision   int       `json:"originRevision,omitempty"`
	Files            []string  `json:"files,omitempty"`
	AttachmentIDs    []string  `json:"attachmentIds,omitempty"`

	AttachmentOffset *int `json:"attachmentOffset,omitempty"`

	fileStage    bool
	fileSteer    bool
	resolvedHost string // Chosen before taking attachment snapshots.
	peer         string // Set only after authenticating a host control request.
	control      bool   // Legacy control endpoint uses worker as its default target.
}

type node struct {
	*store
	dir          string
	runtime      codexClient
	workMu       sync.Mutex
	hostMu       sync.Mutex
	pairMu       sync.Mutex
	controlMu    sync.Mutex
	rollouts     map[string]rolloutCursor // Owned by the local delivery loop.
	lan          *lanServer
	fileLocks    [64]sync.Mutex
	fileProgress sync.Map
	fileBudgets  sync.Map // Extended limits advertised by the last authenticated SSE connection.
	ownerRuntime codexClient
}

func validID(id string) bool {
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		return false
	}
	raw, err := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	return err == nil && len(raw) == 16
}
func validText(s string) bool { return strings.TrimSpace(s) != "" && len(s) <= 32*1024 }
func signature(v any) string  { b, _ := json.Marshal(v); return digest(string(b)) }

var errAccess = errors.New("当前聊天无权访问此任务")
var errRequest = errors.New("同一个 requestId 已用于不同内容")

const returnNotice = "本次委托操作已保存。消息默认优先引导目标聊天的当前回合，无法引导时自动排队。"

const workNotice = "本任务已绑定独立工作会话。"

var states = []string{"accepted", "running", "needs_input", "done", "failed", "paused"}

func (d *db) emit(t assignment, from, to, text, state string) *delivery {
	return d.emitMode(t, from, to, text, state, "")
}

func (d *db) emitMode(t assignment, from, to, text, state, mode string) *delivery {
	e := envelope{ID: uuid(), Task: t.Task.ID, From: from, To: to, Text: text, State: state, Mode: mode, SentAt: time.Now().UTC()}
	dest := delivery{Event: e}
	switch to {
	case "dispatcher":
		dest.Thread = d.Host.Dispatcher
	case "worker":
		dest.Thread = t.Task.Worker
	case "origin":
		dest.Peer = t.Peer
		e.Sequence = t.Task.Sequence
		dest.Event = e
		// Only the latest silent snapshot needs to cross an offline link.
		d.Pending = slices.DeleteFunc(d.Pending, func(p delivery) bool {
			return p.Peer == t.Peer && p.Event.Task == e.Task && p.Event.To == to && p.Event.Mode == "status_only" && len(p.Event.Files) == 0
		})
	}
	d.Pending = append(d.Pending, dest)
	return &d.Pending[len(d.Pending)-1]
}
func newTask(id, origin, goal, state string) task {
	return task{ID: id, Origin: origin, Goal: goal, State: state, Last: goal, Updated: time.Now().UTC()}
}

func newOriginTask(id, origin, hostID, goal, state string) task {
	t := newTask(id, origin, goal, state)
	t.HostID = hostID
	return t
}

// Persist a worker lifecycle transition on both devices without waking the origin chat.
func (d *db) reportWorkerState(t *assignment, state, text string, now time.Time) {
	t.Task.State, t.Task.Last, t.Task.LastSummary, t.Task.Updated = state, text, "", now
	t.Task.ReportFiles = nil
	t.Task.Sequence++
	d.emitMode(*t, "dispatcher", "origin", text, state, "status_only")
}

func (n *node) invoke(ctx context.Context, op, thread string, a args) (any, error) {
	if !validID(thread) {
		return nil, errors.New("需要调用方的真实 Codex threadId")
	}
	if a.DispatchMode != "" && op != "host" || a.CoordinationOnly && (op != "send" || a.State != "done") ||
		a.ReviewedRevision != 0 && (op != "status" || a.Task == "" || a.ReportRef != "" || a.Resume || a.InspectQueue || a.AttachmentOffset != nil || a.WaitSeconds != 0 || a.AfterSequence != nil) {
		return nil, errors.New("调度策略仅适用于 host，纯沟通仅适用于 done，确认补充需单独调用 status(taskId, reviewedRevision)")
	}
	if a.ReportRef != "" {
		if op != "status" || a.Task != "" || a.Resume || a.InspectQueue || a.WaitSeconds != 0 || a.AfterSequence != nil || a.AttachmentOffset != nil {
			return nil, errors.New("请单独使用 status(reportRef) 读取这条回报")
		}
		return n.readReport(thread, a.ReportRef)
	}
	if strings.HasPrefix(a.Task, "#") {
		e, err := n.readReport(thread, a.Task)
		if err != nil {
			return nil, err
		}
		a.Task = e.Task
	}
	d, _ := n.view()
	if a.ReportKind != "" || a.SilentByRequest {
		job, ok := d.Tasks[a.Task]
		if op != "send" || !ok || a.Mode == "interrupt" ||
			!(thread == d.Host.Dispatcher && (a.To == "" || a.To == "origin") ||
				thread == job.Task.Worker && (a.To == "" || a.To == "dispatcher")) ||
			a.ReportKind != "" && reportKinds[a.ReportKind] == "" ||
			a.SilentByRequest && a.Mode != "status_only" {
			return nil, errors.New("reportKind 仅用于回报，silentByRequest 仅在用户明确要求静默时配合 status_only 使用")
		}
	}
	switch op {
	case "host":
		return n.host(ctx, thread, a)
	case "pair":
		return n.pair(ctx, thread, a)
	case "hosts":
		return d.listHosts(thread), nil
	case "watch":
		return n.watch(ctx, thread, a)
	case "send":
		if a.Task != "" && a.HostID != "" {
			return nil, errors.New("已有任务已绑定主机，请仅传 taskId；hostId 用于新委托")
		}
		if a.Mode == "interrupt" {
			return n.control(ctx, thread, a)
		}
		// Accepted requests keep their original fingerprint and delivery on
		// upgrade. Every new send uses the same default, independently of task age.
		fp := signature(a)
		key := digest(thread + "\x00" + a.Task + "\x00" + a.Key)
		if plan, exists := d.FileSteers[key]; exists {
			if plan.Fingerprint != fp {
				return nil, errRequest
			}
			return n.steerFiles(ctx, thread, a)
		}
		if d.Receipts[key].Fingerprint != fp && d.Receipts[digest(thread+"\x00"+a.Key)].Fingerprint != fp {
			if a.Mode == "" {
				a.Mode = "steer"
			}
			if a.To == "" {
				a.To = "dispatcher"
				if _, hosted := d.Tasks[a.Task]; hosted && thread == d.Host.Dispatcher {
					a.To = "origin"
				}
			}
		}
		return n.sendMessage(ctx, thread, a)
	case "status":
		if a.ReviewedRevision != 0 {
			if err := n.reviewUpdates(thread, a.Task, a.ReviewedRevision); err != nil {
				return nil, err
			}
			d, _ = n.view()
		}
		if a.AttachmentOffset != nil && (*a.AttachmentOffset < 0 || !validID(a.Task) || a.Resume || a.InspectQueue || a.WaitSeconds != 0 || a.AfterSequence != nil) {
			return nil, errors.New("附件分页需要 taskId 和非负 attachmentOffset，请单独查询")
		}
		if a.InspectQueue {
			return n.inspectQueue(ctx, thread, a)
		}
		if a.WaitSeconds != 0 || a.AfterSequence != nil {
			return n.waitForReport(ctx, thread, a)
		}
		if a.Resume {
			if err := n.resumeNotifications(thread, a.Task); err != nil {
				return nil, err
			}
			d, _ = n.view()
		}
		matches := map[string]task{}
		for id, t := range d.Local {
			if t.Origin == thread {
				matches[id] = t
			}
		}
		for id, t := range d.Tasks {
			if thread == d.Host.Dispatcher || thread == t.Task.Worker {
				t.Task.DispatchMode = d.Host.DispatchMode
				matches[id] = t.Task
			}
		}
		if a.Task != "" {
			t, ok := matches[a.Task]
			if !ok {
				return nil, errAccess
			}
			if thread == d.Host.Dispatcher {
				t.Watches = d.taskWatches(thread, a.Task)
				t.ReportDeliveries = d.reportHistory(a.Task)
			}
			return n.filePage(t, a.AttachmentOffset), nil
		}
		out := make([]task, 0, len(matches))
		for _, t := range matches {
			out = append(out, n.fileStatus(t))
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Updated.After(out[j].Updated) })
		return out, nil
	case "history", "work":
		if !d.Host.Enabled || thread != d.Host.Dispatcher {
			return nil, errors.New("需要已启用的主调度会话")
		}
		dir, err := allowedDir(d.Host.Workspace, a.Workspace)
		if err != nil {
			return nil, err
		}
		if op == "history" {
			return n.runtime.history(ctx, dir, a.Query, a.Cursor)
		}
		return n.work(ctx, thread, dir, a)
	}
	return nil, fmt.Errorf("未知操作 %q", op)
}

func (n *node) send(thread string, a args) (any, error) {
	return n.sendPrepared(thread, a, a.Task, nil)
}

func (n *node) sendPrepared(thread string, a args, target string, files []fileRef) (any, error) {
	if a.State == "done" || a.State == "failed" {
		n.controlMu.Lock()
		defer n.controlMu.Unlock()
	}
	if !slices.Contains([]string{"", "steer", "queue", "status_only"}, a.Mode) ||
		a.Turn != "" && (a.Mode != "steer" || !validID(a.Turn)) || a.Resume {
		return nil, errors.New("此投递方式或 expectedTurnId 不适用于排队和状态更新")
	}
	if !validSummary(a.Summary) {
		return nil, errors.New("summary 应为一行可直接使用的结论和待办，最多 280 个字符")
	}
	if !validText(a.Text) || len(a.Key) == 0 || len(a.Key) > 160 {
		return nil, errors.New("send 需要 text（最多 32 KiB）和稳定的 requestId（最多 160 字节）")
	}
	if a.Task != "" && !validID(a.Task) || a.Task == "" && a.Summary != "" {
		return nil, errors.New("无效的 taskId")
	}
	var result string
	err := n.update(func(d *db) error {
		key := digest(thread + "\x00" + a.Task + "\x00" + a.Key)
		fp := signature(a)
		if _, reserved := d.FileSteers[key]; reserved && !a.fileSteer {
			return errRequest
		}
		// Earlier snapshots scoped keys to the entire caller conversation.
		if old, ok := d.Receipts[digest(thread+"\x00"+a.Key)]; ok && (old.Fingerprint == fp || a.Task == "") {
			if old.Fingerprint != fp {
				return errRequest
			}
			result = old.Task
			return nil
		}
		if old, ok := d.Receipts[key]; ok {
			if old.Fingerprint != fp {
				return errRequest
			}
			result = old.Task
			return nil
		}
		if a.Mode == "steer" && a.To == "origin" && (!d.Host.Enabled || thread != d.Host.Dispatcher || !d.Peers[d.Tasks[a.Task].Peer]) {
			return errAccess
		}
		if a.Task != "" {
			if parent, ok := d.Tasks[a.Task]; ok && (thread == d.Host.Dispatcher || thread == parent.Task.Worker || a.peer != "") {
				if !d.Host.Enabled {
					return errors.New("主调度已停止共享")
				}
				if a.peer != "" && (!d.Peers[a.peer] || parent.Peer != a.peer || parent.Task.Origin != thread) {
					return errAccess
				}
				if a.fileStage {
					result = a.Task
					if err := parent.Task.registerFiles(files, false, true, false); err != nil {
						return err
					}
					d.Tasks[a.Task] = parent
					d.Receipts[key] = receipt{Task: result, Fingerprint: fp, Files: fileIDs(files)}
					return nil
				}
				from, to := "dispatcher", a.To
				if a.control {
					var err error
					from, to, _, err = d.controlTarget(a.peer, thread, a)
					if err != nil {
						return err
					}
				} else if thread == parent.Task.Worker {
					from = "worker"
					if to == "" {
						to = "dispatcher"
					}
					if to != "dispatcher" {
						return errAccess
					}
				}
				if from == "dispatcher" && to == "" {
					to = "origin"
				}
				if from == "dispatcher" && to != "worker" && to != "origin" {
					return errAccess
				}
				// Keep the original request fingerprint. Never reinterpret an
				// already recorded silent request on an upgrade or retry.
				if (envelope{From: from, To: to}).isReport() && a.promoteReport() {
					a.Mode = "steer"
				}
				if a.Summary != "" && !(envelope{From: from, To: to}).isReport() {
					return errAccess
				}
				if to == "worker" && parent.Task.Worker == "" {
					return errors.New("此任务还没有工作会话")
				}
				if a.State != "" && (to != "origin" || !slices.Contains(states, a.State)) {
					return errors.New("任务状态由调度回报给委托方时设置")
				}
				if a.Mode == "status_only" && to == "worker" {
					return errors.New("工作指示需要选择 queue 或 steer")
				}
				if len(files) > 0 && to == "origin" && !d.FilePeers[parent.Peer] {
					return errors.New("委托端尚未声明支持附件，请更新并连接两端插件")
				}
				if err := parent.Task.registerFiles(files, false, true, to == "origin"); err != nil {
					return err
				}
				if len(files) > 0 && to == "origin" {
					if err := n.checkSharedBudget(parent.Task, "peer/"+parent.Peer); err != nil {
						return err
					}
				}
				now := time.Now().UTC()
				var revision int
				if from == "origin" {
					revision = parent.Task.addOriginUpdate(a.Text, "pending")
					parent.Task.Updated = now
				}
				if from == "worker" {
					parent.Task.WorkerReport = &report{Kind: a.ReportKind, Text: a.Text, Summary: a.Summary, Updated: now, AttachmentIDs: fileIDs(files)}
					parent.Task.Updated = now
				}
				if to == "origin" {
					if d.Host.DispatchMode == workerRequired && parent.Task.Worker == "" &&
						(a.State == "running" || a.State == "done" && !a.CoordinationOnly) {
						return errors.New("独立派工模式：先用 work(taskId) 绑定执行者。派工受阻请回报 needs_input，纯问候或查询可用 done 和 coordinationOnly=true")
					}
					if a.State == "done" || a.State == "failed" {
						if count := len(parent.Task.OriginUpdates); count != a.OriginRevision {
							if count == 0 {
								return errors.New("此任务没有后续委托要求，originRevision 应为 0")
							}
							last := parent.Task.OriginUpdates[count-1]
							return fmt.Errorf("请按委托方最新要求验收后再回传，附 originRevision=%d。最新要求为 %q；status.originUpdates 可查全部补充", last.Revision, last.Text)
						}
						if a.OriginRevision > 0 {
							d.reviewUpdates(&parent, a.OriginRevision)
						}
					}
					if a.State != "" {
						parent.Task.State = a.State
					}
					parent.Task.Last, parent.Task.LastSummary = a.Text, a.Summary
					parent.Task.ReportFiles = fileIDs(files)
					parent.Task.Updated = now
					parent.Task.Sequence++
				}
				resumeWorker := to == "worker" && parent.WorkerPaused
				if to == "worker" {
					parent.WorkerPaused = false
					if parent.Task.State == "paused" {
						d.reportWorkerState(&parent, "running", "工作会话已收到新的工作指示。", now)
					}
				}
				d.Tasks[a.Task] = parent
				if parent.Task.State == "done" || parent.Task.State == "failed" {
					d.retireWatches()
				}
				rec := receipt{Task: a.Task, Fingerprint: fp, Files: fileIDs(files)}
				if from != "worker" || a.Mode != "status_only" {
					p := d.emitMode(parent, from, to, a.Text, parent.Task.State, a.Mode)
					p.Event.Summary = a.Summary
					if from == "worker" {
						p.Event.ReportKind = a.ReportKind
					}
					p.ResumeWorker, p.Event.Files = resumeWorker, files
					p.OriginRevision = revision
					if from == "origin" {
						parent.recordDelivery(*p)
						d.Tasks[a.Task] = parent
					}
					if a.Mode == "steer" {
						p.ReturnKey, p.Event.ExpectedTurn = key, a.Turn
						if p.Thread != "" {
							p.Steer = &steerAttempt{}
						}
						d.rememberControl(key, fp, controlResult{Task: a.Task, Status: "pending", Detail: "已保存，等待目标聊天投递回执"})
					}
					if to == "origin" && (a.Mode == "steer" || a.Mode == "queue") {
						rec.Report = d.trackReport(key, p.Event)
					}
				}
				result = a.Task
				d.Receipts[key] = rec
				return nil
			}
		}
		requested := a.HostID
		if a.resolvedHost != "" {
			requested = a.resolvedHost
		}
		h, err := d.originHost(thread, a.Task, requested)
		if err != nil {
			return err
		}
		if a.State != "" || a.Summary != "" || (a.To != "" && a.To != "dispatcher" && !(a.Task != "" && a.To == "worker" && a.Mode != "status_only")) ||
			(a.Mode == "status_only" && (len(files) == 0 || a.Task == "")) {
			return errAccess
		}
		result = a.Task
		if result == "" {
			result = target
			if result == "" {
				result = uuid()
			}
			t := newOriginTask(result, thread, h.Link.Pin, a.Text, "queued")
			d.Local[result] = t
			if d.ChatHosts[thread] == "" && a.HostID == "" {
				d.ChatHosts[thread] = t.HostID
			}
		} else {
			t, ok := d.Local[result]
			if !ok || t.Origin != thread {
				return errAccess
			}
			t.NotificationsPaused = false
			d.Local[result] = t
		}
		t := d.Local[result]
		if err := t.registerFiles(files, true, true, false); err != nil {
			return err
		}
		if len(files) > 0 {
			if err := n.checkSharedBudget(t, "host/"+t.HostID); err != nil {
				return err
			}
		}
		d.Local[result] = t
		dest := ""
		if a.To == "worker" {
			dest = a.To
		}
		d.Outbox = append(d.Outbox, submission{ID: uuid(), Task: result, Origin: thread, Text: a.Text, New: a.Task == "", Files: files, Silent: a.Mode == "status_only", To: dest, PreferSteer: a.Mode == "steer", ExpectedTurn: a.Turn, RequestID: a.Key})
		d.Receipts[key] = receipt{Task: result, Fingerprint: fp, Files: fileIDs(files)}
		return nil
	})
	if err != nil {
		return nil, err
	}
	mode, status := "queue", "queued"
	if a.Mode == "status_only" {
		mode, status = a.Mode, "recorded"
	}
	response := controlResult{Task: result, Mode: mode, Status: status}
	d, _ := n.view()
	key := digest(thread + "\x00" + a.Task + "\x00" + a.Key)
	rec := d.Receipts[key]
	response.AttachmentIDs = rec.Files
	if _, promoted := d.Controls[key]; a.Mode == "steer" || a.Mode == "status_only" && promoted {
		response.Mode, response.Status = "steer", "submitted"
		if decision, ok := d.Controls[key]; ok {
			response.Status, response.Turn, response.Detail = decision.Status, decision.Turn, decision.Detail
		}
	}
	if t, ok := d.Local[result]; ok && t.Origin == thread {
		response.HostID = t.HostID
		response.Notification = returnNotice
		if a.Mode == "queue" {
			response.Status = "submitted"
		}
		for _, r := range t.Rejected {
			if r.Request == a.Key && (a.Task == "") == d.Rejected[r.ID].New {
				response.Status, response.Detail = "rejected", rejectedDetail(r.Reason)
				response.Notification = ""
				break
			}
		}
	} else if a.Mode == "queue" {
		response.Status = "pending"
	}
	return d.withReport(key, response), nil
}

// Only the issuer of the paired credential can address its own recorded origin.
func (n *node) accept(peer string, m submission) error {
	if !validID(m.ID) || !validID(m.Task) || strings.ToLower(m.Task) != m.Task || !validID(m.Origin) || !validText(m.Text) {
		return errors.New("无效的委托消息")
	}
	if m.ExpectedTurn != "" && (!m.PreferSteer || !validID(m.ExpectedTurn)) ||
		(m.Silent || m.To != "") && (m.New || len(m.Files) == 0) || m.To != "" && (m.To != "worker" || m.Silent) {
		return errAccess
	}
	// A retry after a host upgrade must recognize an admission made by an
	// older host that ignored the delivery preference on the same URL.
	preferSteer, expectedTurn := m.PreferSteer, m.ExpectedTurn
	m.PreferSteer, m.ExpectedTurn, m.RequestID = false, "", ""
	return n.update(func(d *db) error {
		if !d.Host.Enabled || !d.Peers[peer] {
			return errAccess
		}
		key := digest(peer + "\x00" + m.ID)
		fp := signature(m)
		if old, ok := d.Receipts[key]; ok {
			if old.Fingerprint != fp {
				return errRequest
			}
			return nil
		}
		t, ok := d.Tasks[m.Task]
		var revision int
		if m.New {
			if ok {
				return errors.New("taskId 已存在")
			}
			if local, exists := d.Local[m.Task]; exists {
				h, known := d.Hosts[local.HostID]
				if !known || digest(h.Link.Token) != peer || local.Origin != m.Origin {
					return errAccess
				}
			}
			t = assignment{Task: newTask(m.Task, m.Origin, m.Text, "accepted"), Peer: peer}
			d.Tasks[m.Task] = t
		} else if !ok || t.Peer != peer || t.Task.Origin != m.Origin {
			return errAccess
		} else if !m.Silent {
			revision = t.Task.addOriginUpdate(m.Text, "pending")
		}
		if err := t.Task.registerFiles(m.Files, true, false, false); err != nil {
			return err
		}
		if !m.Silent {
			to := "dispatcher"
			if m.To == "worker" {
				if t.Task.Worker == "" {
					return errors.New("任务尚未绑定工作会话")
				}
				to = m.To
			}
			p := d.emit(t, "origin", to, m.Text, t.Task.State)
			p.Event.NewTask = m.New
			p.Event.Files = m.Files
			p.OriginRevision = revision
			if preferSteer {
				p.Event.Mode, p.Steer = "steer", &steerAttempt{}
				p.Event.ExpectedTurn = expectedTurn
			}
			t.recordDelivery(*p)
			if to == "worker" {
				p.ResumeWorker, t.WorkerPaused = t.WorkerPaused, false
				if t.Task.State == "paused" {
					d.reportWorkerState(&t, "running", "工作会话已收到新的工作指示。", time.Now().UTC())
				}
			}
		}
		d.Tasks[m.Task] = t
		d.Receipts[key] = receipt{Task: m.Task, Fingerprint: fp}
		return nil
	})
}

// The peer never supplies a local destination thread. Resolve it from the
// binding committed before the originating computer first sent the task.
func (n *node) receive(l link, e envelope) error {
	return n.receiveReport(l, e, false)
}

func (n *node) receiveReport(l link, e envelope, tracked bool) error {
	if e.NewTask || e.ReportKind != "" || e.Subagent != nil || !validID(e.ID) || !validID(e.Task) || e.To != "origin" || e.From != "dispatcher" || !validText(e.Text) || !validSummary(e.Summary) || !slices.Contains(states, e.State) ||
		(e.Mode != "" && e.Mode != "queue" && e.Mode != "status_only" && e.Mode != "steer") || (e.ExpectedTurn != "" && (e.Mode != "steer" || !validID(e.ExpectedTurn))) {
		return errors.New("无效的回报")
	}
	return n.update(func(d *db) error {
		t, ok := d.Local[e.Task]
		if !ok || t.HostID != l.Pin || d.Hosts[l.Pin].Link != l {
			return errAccess
		}
		key := receivedKey(l.Pin, e.ID)
		if d.Received[key] {
			return nil
		}
		if err := t.registerFiles(e.Files, false, false, true); err != nil {
			return err
		}
		p := delivery{Event: e, Thread: t.Origin}
		ref := ""
		if e.Mode != "status_only" || e.Summary != "" {
			p.Event.ID = uuid() // One local identity for wait, steer, reconciliation and queue.
			if e.Summary != "" {
				if err := n.archiveReport(t.Origin, &p.Event); err != nil {
					return err
				}
				ref = reportRef(p.Event.ID)
			}
		}
		if e.Sequence >= t.Sequence {
			t.State = e.State
			t.Last, t.LastSummary, t.LastReportRef = e.Text, e.Summary, ref
			t.ReportFiles = fileIDs(e.Files)
			t.Updated = time.Now().UTC()
			t.Sequence = e.Sequence
		}
		d.Local[t.ID] = t
		d.Received[key] = true
		if e.Mode != "status_only" {
			if tracked {
				p.RemoteReport = e.ID
				ack := originAck{ID: e.ID, Tracked: true, Status: "queued"}
				if e.Mode == "steer" {
					ack.Status = "received"
				} else if t.NotificationsPaused {
					ack.Detail = "此任务已暂停通知，恢复后处理"
				}
				d.putOriginAck(l.Pin, ack)
			}
			if e.Mode == "steer" {
				p.Steer = &steerAttempt{RemoteID: e.ID}
			}
			d.Pending = append(d.Pending, p)
		}
		return nil
	})
}

func (n *node) resumeNotifications(thread, id string) error {
	return n.update(func(d *db) error {
		if t, ok := d.Local[id]; ok && t.Origin == thread {
			t.NotificationsPaused = false
			d.Local[id] = t
			return nil
		}
		if a, ok := d.Tasks[id]; ok && thread == d.Host.Dispatcher {
			a.Task.NotificationsPaused = false
			d.Tasks[id] = a
			return nil
		}
		return errAccess
	})
}

func (n *node) work(ctx context.Context, dispatcher, dir string, a args) (any, error) {
	n.workMu.Lock()
	defer n.workMu.Unlock()
	d, _ := n.view()
	t, ok := d.Tasks[a.Task]
	if !ok || !d.Host.Enabled || d.Host.Dispatcher != dispatcher {
		return nil, errAccess
	}
	if t.Task.Worker != "" {
		return fields{"taskId": a.Task, "workerThreadId": t.Task.Worker, "reused": true, "notification": "已复用工作会话，本次没有重复派工。新要求用 send(to=worker)。"}, nil
	}
	revision := len(t.Task.OriginUpdates)
	if d.Host.DispatchMode == workerRequired && (t.Task.State == "done" || t.Task.State == "failed") && revision <= t.Task.ReviewedRevision {
		return nil, errors.New("已结单且没有新要求，不能重复派工")
	}
	if d.Host.DispatchMode == workerRequired && revision != a.OriginRevision {
		return nil, fmt.Errorf("先用 status 核对补充并把最新范围写入工作说明，然后传 originRevision=%d", revision)
	}
	inputs := t.Task.originFiles()
	if !t.Task.filesReady(inputs) {
		return nil, errors.New("委托附件仍在接收，校验完成后再创建工作会话")
	}
	if a.Source != "" {
		if !validID(a.Source) || a.Source == dispatcher {
			return nil, errors.New("请选择独立的项目历史会话")
		}
		src, err := n.runtime.info(ctx, a.Source)
		if err != nil {
			return nil, err
		}
		if _, err = allowedDir(d.Host.Workspace, src.Cwd); err != nil {
			return nil, err
		}
		if a.Workspace == "" {
			dir = src.Cwd
		}
	}
	text := a.Text
	if text == "" {
		text = t.Task.Goal
	}
	if !validText(text) {
		return nil, errors.New("无效的工作说明")
	}
	permissions, err := dispatcherPermissions(ctx, dispatcher)
	if err != nil {
		return nil, err
	}
	worker, err := n.runtime.newWorker(ctx, dir, a.Source, a.Task, permissions)
	if err != nil {
		return nil, err
	}
	// No input reaches the new conversation before its binding is durable.
	err = n.update(func(d *db) error {
		t := d.Tasks[a.Task]
		if !d.Host.Enabled || d.Host.Dispatcher != dispatcher || t.Task.Worker != "" {
			return errAccess
		}
		if d.Host.DispatchMode == workerRequired && (len(t.Task.OriginUpdates) != a.OriginRevision || (t.Task.State == "done" || t.Task.State == "failed") && revision <= t.Task.ReviewedRevision) {
			return errors.New("任务已结单或要求已变更，请先重新核对任务状态")
		}
		t.Task.Worker = worker
		d.reportWorkerState(&t, "running", "任务已派给独立工作会话。", time.Now().UTC())
		d.Tasks[a.Task] = t
		p := d.emit(t, "dispatcher", "worker", text, t.Task.State)
		p.Event.Files = inputs
		if revision > 0 {
			p.Event.LatestOriginUpdate = &t.Task.OriginUpdates[revision-1]
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return fields{"taskId": a.Task, "workerThreadId": worker, "notification": workNotice}, nil
}
