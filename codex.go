package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type fields = map[string]any

var errAppServerDisconnected = errors.New("Codex App Server 已断开")

func codexBinary() (string, error) {
	if path := os.Getenv("MVP_AGENT_CODEX"); path != "" {
		return exec.LookPath(path)
	}
	if p, err := exec.LookPath("codex"); err == nil {
		return p, nil
	}
	user, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	names := []string{filepath.Join(user, ".local", "bin", "codex"), "/opt/homebrew/bin/codex", "/usr/local/bin/codex"}
	if runtime.GOOS == "windows" {
		names = []string{filepath.Join(os.Getenv("LOCALAPPDATA"), "Programs", "OpenAI", "Codex", "bin", "codex.exe")}
	}
	for _, p := range names {
		if bin, err := exec.LookPath(p); err == nil {
			return bin, nil
		}
	}
	return "", errors.New("找不到 codex，可通过 MVP_AGENT_CODEX 指定可执行文件")
}

type rpcReply struct {
	ID     int64           `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}
type rpcFailure struct {
	method, message string
	code            int
}

func (e *rpcFailure) Error() string { return e.method + ": " + e.message }

type wire struct {
	cmd     *exec.Cmd
	in      io.WriteCloser
	socket  *websocket.Conn
	writeMu sync.Mutex
	mu      sync.Mutex
	next    int64
	calls   map[int64]chan rpcReply
	done    chan struct{}
	end     sync.Once
	exited  chan struct{} // Only for a child process owned by this wire.
}

func (w *wire) disconnect() {
	w.end.Do(func() { close(w.done) })
}

func (w *wire) write(v any) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	select {
	case <-w.done:
		return errAppServerDisconnected
	default:
	}
	if w.socket != nil {
		w.socket.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return w.socket.WriteJSON(v)
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if _, err := w.in.Write(append(data, '\n')); err != nil {
		w.disconnect()
		return errAppServerDisconnected
	}
	return nil
}
func (w *wire) read(out io.Reader) {
	r := bufio.NewReader(out)
	w.readMessages(func() ([]byte, error) { return r.ReadBytes('\n') })
}
func (w *wire) readMessages(next func() ([]byte, error)) {
	defer w.disconnect()
	for {
		line, err := next()
		if err != nil {
			return
		}
		var header struct {
			ID     json.RawMessage
			Method string
		}
		if json.Unmarshal(line, &header) != nil || len(header.ID) == 0 {
			continue
		}
		if header.Method != "" {
			if w.socket != nil {
				// Interactive approvals on the shared runtime belong to the
				// client running the conversation.
				continue
			}
			// An unattended worker may not grant approvals on the user's behalf.
			_ = w.write(fields{"id": header.ID, "error": fields{"code": -32601, "message": "此客户端无法交互审批，请通过调度会话联系委托方"}})
			continue
		}
		var reply rpcReply
		if json.Unmarshal(line, &reply) != nil {
			continue
		}
		w.mu.Lock()
		ch := w.calls[reply.ID]
		w.mu.Unlock()
		if ch != nil {
			select {
			case ch <- reply:
			case <-w.done:
				return
			}
		}
	}
}
func (w *wire) rpc(ctx context.Context, method string, params any, out any) error {
	w.mu.Lock()
	w.next++
	id := w.next
	ch := make(chan rpcReply, 1)
	w.calls[id] = ch
	w.mu.Unlock()
	defer func() { w.mu.Lock(); delete(w.calls, id); w.mu.Unlock() }()
	if err := w.write(fields{"id": id, "method": method, "params": params}); err != nil {
		return err
	}
	select {
	case r := <-ch:
		if r.Error != nil {
			return &rpcFailure{method: method, message: r.Error.Message, code: r.Error.Code}
		}
		if out != nil {
			return json.Unmarshal(r.Result, out)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return errAppServerDisconnected
	}
}

type codexClient struct {
	mu         sync.Mutex
	current    *wire
	startError string
	proxy      bool // Connect to the existing local Codex daemon that owns a turn.
}

// Use the service's CLI environment without starting another server or reading chats.
func (c *codexClient) diagnostics() fields {
	path, err := codexBinary()
	result := fields{"codexPath": path, "state": "not_started"}
	if err != nil {
		result["state"] = "cli_missing"
		return result
	}
	if !c.mu.TryLock() {
		result["state"] = "busy"
		return result
	}
	defer c.mu.Unlock()
	if c.startError != "" {
		result["state"] = c.startError
	} else if c.current != nil {
		select {
		case <-c.current.done:
			result["state"] = "disconnected"
		default:
			result["state"] = "connected"
			if cmd := c.current.cmd; cmd != nil {
				result["pid"] = cmd.Process.Pid
			}
		}
	}
	return result
}

func (c *codexClient) connect(ctx context.Context) (*wire, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.current; w != nil {
		select {
		case <-w.done:
			// Reconnect on demand. Never replay an ambiguous RPC here:
			// delivery retries reconcile the durable event ID first.
			w.close()
			c.current = nil
		default:
			return w, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var w *wire
	var err error
	if c.proxy {
		w, err = connectOwnerSocket(ctx)
	} else {
		w, err = startStdio()
	}
	if err != nil {
		c.startError = "start_failed"
		return nil, err
	}
	if err = w.rpc(ctx, "initialize", fields{"clientInfo": fields{"name": "mvp_agent", "version": version}, "capabilities": fields{"experimentalApi": true}}, nil); err == nil {
		err = w.write(fields{"method": "initialized", "params": fields{}})
	}
	if err != nil {
		c.startError = "initialize_failed"
		w.close()
		return nil, err
	}
	c.startError = ""
	c.current = w
	return w, nil
}

func connectOwnerSocket(ctx context.Context) (*wire, error) {
	socket := os.Getenv("MVP_AGENT_CODEX_SOCKET")
	if socket == "" {
		home := os.Getenv("CODEX_HOME")
		if home == "" {
			user, err := os.UserHomeDir()
			if err != nil {
				return nil, err
			}
			home = filepath.Join(user, ".codex")
		}
		socket = filepath.Join(home, "app-server-control", "app-server-control.sock")
	}
	conn, err := dialCodexSocket(ctx, socket)
	if err != nil {
		return nil, err
	}
	w := &wire{socket: conn, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
	go func() {
		defer conn.Close()
		w.readMessages(func() ([]byte, error) { _, b, err := conn.ReadMessage(); return b, err })
	}()
	return w, nil
}

func dialCodexSocket(ctx context.Context, socket string) (*websocket.Conn, error) {
	if !filepath.IsAbs(socket) || strings.HasPrefix(filepath.ToSlash(socket), "//") {
		return nil, errors.New("Codex 控制套接字需要本机绝对路径")
	}
	// The Codex local socket carries WebSocket frames. Only dial that socket,
	// including on Windows; never open a TCP connection or start another owner.
	dialer := websocket.Dialer{NetDialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	conn, _, err := dialer.DialContext(ctx, "ws://localhost/", nil)
	return conn, err
}

func startStdio() (*wire, error) {
	path, err := codexBinary()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(path, "app-server", "--stdio")
	background(cmd)
	// Own both pipes so Wait can run independently of stdout EOF. A
	// descendant may keep either child handle open after Codex crashes.
	stdin, in, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer stdin.Close()
	out, stdout, err := os.Pipe()
	if err != nil {
		in.Close()
		return nil, err
	}
	defer stdout.Close()
	cmd.Stdin, cmd.Stdout = stdin, stdout
	if err = cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return nil, err
	}
	w := &wire{
		cmd: cmd, in: in, calls: map[int64]chan rpcReply{},
		done: make(chan struct{}), exited: make(chan struct{}),
	}
	go w.read(out)
	go func() {
		err := cmd.Wait()
		w.disconnect()
		close(w.exited)
		if err != nil {
			log.Printf("Codex App Server 子进程退出 (pid=%d): %v", cmd.Process.Pid, err)
		}
	}()
	go func() {
		<-w.done
		timer := time.AfterFunc(4*time.Second, func() { cmd.Process.Kill() })
		defer timer.Stop()
		// Close outside writeMu to unblock a full pipe even if a descendant
		// still owns its read end. Never wait for EOF before reaping Codex.
		in.Close()
		out.Close()
		<-w.exited
	}()
	return w, nil
}
func (w *wire) close() {
	if w.socket != nil {
		w.socket.Close()
		return
	}
	w.disconnect()
	if w.exited != nil {
		<-w.exited
	} else {
		w.in.Close()
	}
}

func (c *codexClient) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.current; w != nil {
		w.close()
	}
}
func (c *codexClient) call(ctx context.Context, method string, p fields, out any) error {
	w, err := c.connect(ctx)
	if err != nil {
		return err
	}
	return w.rpc(ctx, method, p, out)
}

type threadInfo struct {
	ID      string `json:"id"`
	Path    string `json:"path"`
	Cwd     string `json:"cwd"`
	Name    string `json:"name,omitempty"`
	Preview string `json:"preview,omitempty"`
	Status  struct {
		Type string `json:"type"`
	} `json:"status"`
}
type threadResult struct {
	permissionSnapshot
	Thread threadInfo `json:"thread"`
}

func (c *codexClient) info(ctx context.Context, id string) (threadInfo, error) {
	var read threadResult
	err := c.call(ctx, "thread/read", fields{"threadId": id}, &read)
	if err == nil && read.Thread.ID != id {
		return threadInfo{}, errors.New("Codex 返回的会话与请求不符")
	}
	return read.Thread, err
}

func workspace(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errors.New("项目目录需要绝对路径")
	}
	p, err := filepath.EvalSymlinks(filepath.Clean(path))
	if err != nil {
		return "", err
	}
	info, err := os.Stat(p)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", errors.New("项目路径不是目录")
	}
	return p, nil
}
func allowedDir(root, path string) (string, error) {
	if path == "" {
		path = root
	}
	p, err := workspace(path)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(root, p)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("项目目录超出主调度授权范围")
	}
	return p, nil
}
func (c *codexClient) history(ctx context.Context, dir, query, cursor string) (any, error) {
	p := fields{"cwd": dir, "limit": 25}
	if query != "" {
		p["searchTerm"] = query
	}
	if cursor != "" {
		p["cursor"] = cursor
	}
	var r struct {
		Data []threadInfo `json:"data"`
		Next string       `json:"nextCursor,omitempty"`
	}
	err := c.call(ctx, "thread/list", p, &r)
	return r, err
}
func (c *codexClient) newWorker(ctx context.Context, dir, source, taskID string, permissions *permissionSnapshot) (string, error) {
	p := fields{"cwd": dir}
	if err := permissions.apply(p, false); err != nil {
		return "", err
	}
	method := "thread/start"
	if source != "" {
		method = "thread/fork"
		p["threadId"] = source
		p["excludeTurns"] = true
	}
	var r threadResult
	if err := c.call(ctx, method, p, &r); err != nil {
		return "", err
	}
	if !validID(r.Thread.ID) || r.Thread.ID == source {
		return "", errors.New("Codex 未返回独立的工作会话")
	}
	if err := permissions.check(&r.permissionSnapshot); err != nil {
		return "", err
	}
	// Name the empty draft before publishing its ID, so a cold App Server
	// can recover it even if we stop before its first instruction is queued.
	if err := c.call(ctx, "thread/name/set", fields{"threadId": r.Thread.ID, "name": "MVP 工作 " + taskID}, nil); err != nil {
		return "", err
	}
	return r.Thread.ID, nil
}

// Keep the header on one line: older clients read the JSON after the first newline.
const commitInstruction = "提交规范：派工时传递已知的任务、关联人和授权信息。仅按明确授权提交或推送。每条 Commit 注释最后三行必须依次写「任务：策划案名称或具体需求简述」「关联人：相关负责人，已知职务写职务和姓名，未知只写姓名」「提交负责人：明确授权本次提交或推送的人」。缺少必要信息先确认，不猜测、不留占位符。提交后核对实际注释。"

func (e envelope) message() string {
	if e.isReport() {
		return e.reportMessage()
	}
	// Display the latest requirement once. The stored envelope retains its
	// full update and status. The pre-delivery status is stale on arrival.
	type promptUpdate struct {
		Revision int    `json:"revision"`
		Text     string `json:"text,omitempty"`
	}
	var latest *promptUpdate
	if u := e.LatestOriginUpdate; u != nil {
		latest = &promptUpdate{Revision: u.Revision}
		if u.Text != e.Text {
			latest.Text = u.Text
		}
	}
	body, _ := json.Marshal(struct {
		envelope
		Latest *promptUpdate `json:"latestOriginUpdate,omitempty"`
	}{e, latest})
	var header string
	switch {
	case e.requireWorker && e.From == "origin" && e.To == "dispatcher":
		header = "独立派工模式。你只做调度、协调、验收和回报。先查 status(taskId)，核对来源、最新要求和共享资源冲突。执行类任务必须用 work(taskId, text, originRevision) 绑定一名执行者，已有 workerThreadId 用 send(to=worker) 续派。自己不要做开发、构建或测试。派完即结束本轮等回报。已处理的旧消息不要重复执行。纯沟通可直接答复。"
		if e.NewTask {
			header = "新的独立委托。" + header
		}
	case e.requireWorker && e.To == "worker":
		header = "本任务的工作指示。你是本单执行者。先查 status(taskId) 核对原始目标、全部补充与交接范围，避免重复已完成步骤。负责执行、验证、保留交付证据及清理自己创建的临时文件。仅普通进度用 status_only，完成、提交、阻塞和需确认时立即省略 mode 回报主调度。工作方用 reportKind 表明类型，不传 state。"
	case e.NewTask && e.From == "origin" && e.To == "dispatcher":
		header = "新的独立委托，请按本条 taskId 接单。"
	case e.To == "worker":
		header = "本任务的工作指示。"
	case e.From == "subagent":
		header = "本任务的独立会话状态通知。"
	case e.From == "delivery":
		header = "回报投递告警。"
	case e.From == "service":
		header = "工作回合状态通知。"
	default:
		header = "委托方发来的任务要求。"
	}
	if e.From == "origin" && e.To == "dispatcher" {
		header += "除用户明确要求静默，完成、提交、阻塞、需确认时必须立即省略 mode 通知委托方，普通进度可用 status_only。"
	}
	if e.To == "worker" || e.From == "origin" && e.To == "dispatcher" {
		header += commitInstruction
	}
	return "[mvp-agent] " + header + "\n" + string(body)
}

// External conversations stay on their owning Codex runtime. Its queue watcher
// consumes the shared user queue, including while the desktop conversation is idle.
func (c *codexClient) enqueue(ctx context.Context, d delivery) error {
	return c.call(ctx, "thread/queue/add", fields{"threadId": d.Thread, "clientUserMessageId": d.Event.ID, "input": []fields{{"type": "text", "text": d.Event.message()}}}, nil)
}

// Only return an actionable native ID when our own event is first in the queue.
func (c *codexClient) queued(ctx context.Context, id, event string) (found bool, headID string, err error) {
	cursor := ""
	for {
		p := fields{"threadId": id, "limit": 100}
		if cursor != "" {
			p["cursor"] = cursor
		}
		var q struct {
			Data []struct {
				ID       string `json:"id"`
				ClientID string `json:"clientUserMessageId"`
			} `json:"data"`
			Next string `json:"nextCursor"`
		}
		if err := c.call(ctx, "thread/queue/list", p, &q); err != nil {
			return false, "", err
		}
		for j, i := range q.Data {
			if i.ClientID == event {
				if cursor == "" && j == 0 {
					return true, i.ID, nil
				}
				return true, "", nil
			}
		}
		if q.Next == "" {
			return false, "", nil
		}
		cursor = q.Next
	}
}

// Resolve the narrow crash window between a Codex enqueue and our disk commit.
// Only user messages can acknowledge an event, never text quoted by an assistant.
type turnItem struct {
	Type                 string
	ClientID             string `json:"clientId"`
	Content              json.RawMessage
	Server, Tool, Status string
	Arguments            json.RawMessage
	Error                json.RawMessage
}

func (c *codexClient) steer(ctx context.Context, thread, turn string, e envelope) error {
	var reply struct {
		Turn string `json:"turnId"`
	}
	err := c.call(ctx, "turn/steer", fields{"threadId": thread, "expectedTurnId": turn, "clientUserMessageId": e.ID, "input": []fields{{"type": "text", "text": e.message()}}}, &reply)
	if err == nil && reply.Turn != turn {
		return errors.New("Codex 回执的回合不匹配")
	}
	return err
}

func (i turnItem) eventID() string {
	if i.Type != "userMessage" {
		return ""
	}
	var content []struct{ Type, Text string }
	if json.Unmarshal(i.Content, &content) == nil {
		for _, part := range content {
			if part.Type != "text" {
				continue
			}
			if !strings.HasPrefix(part.Text, "[mvp-agent] ") {
				continue
			}
			if body, ok := strings.CutSuffix(part.Text, "〕"); ok {
				const marker = " · 详情 #"
				if i := strings.LastIndex(body, marker); i >= 0 {
					if id := reportEventID(body[i+len(marker):]); id != "" {
						return id
					}
				}
			}
			_, body, ok := strings.Cut(part.Text, "\n")
			if ok {
				var e envelope
				if json.Unmarshal([]byte(body), &e) == nil && validID(e.ID) {
					return e.ID
				}
			}
		}
	}
	return i.ClientID
}

type codexTurn struct {
	ID, Status  string
	CompletedAt *int64 `json:"completedAt"`
	Items       []turnItem
}

func (t codexTurn) containsEvent(id string) bool {
	for _, item := range t.Items {
		if item.Type == "userMessage" && (item.ClientID == id || item.eventID() == id) {
			return true
		}
	}
	return false
}

func (c *codexClient) turns(ctx context.Context, id, cursor string, limit int) ([]codexTurn, string, error) {
	p := fields{"threadId": id, "itemsView": "full", "sortDirection": "desc", "limit": limit}
	if cursor != "" {
		p["cursor"] = cursor
	}
	var page struct {
		Data []codexTurn
		Next string `json:"nextCursor"`
	}
	err := c.call(ctx, "thread/turns/list", p, &page)
	return page.Data, page.Next, err
}

func (c *codexClient) eventTurn(ctx context.Context, id, event string) (codexTurn, error) {
	cursor := ""
	for {
		page, next, err := c.turns(ctx, id, cursor, 12)
		if err != nil {
			return codexTurn{}, err
		}
		for _, t := range page {
			if t.containsEvent(event) {
				return codexTurn{ID: t.ID, Status: t.Status}, nil
			}
		}
		if next == "" {
			return codexTurn{}, nil
		}
		cursor = next
	}
}

func (c *codexClient) readTurn(ctx context.Context, thread, turn string) (codexTurn, error) {
	cursor := ""
	for {
		page, next, err := c.turns(ctx, thread, cursor, 12)
		if err != nil {
			return codexTurn{}, err
		}
		for _, t := range page {
			if t.ID == turn {
				return t, nil
			}
		}
		if next == "" {
			return codexTurn{}, errors.New("尚未读到原回合的记录")
		}
		cursor = next
	}
}
