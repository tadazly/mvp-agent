package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

type fields = map[string]any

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
		Message string `json:"message"`
	} `json:"error"`
}
type rpcFailure struct{ method, message string }

func (e *rpcFailure) Error() string { return e.method + ": " + e.message }

type wire struct {
	cmd     *exec.Cmd
	in      io.WriteCloser
	writeMu sync.Mutex
	mu      sync.Mutex
	next    int64
	calls   map[int64]chan rpcReply
	done    chan struct{}
}

func (w *wire) write(v any) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return json.NewEncoder(w.in).Encode(v)
}
func (w *wire) read(out io.Reader) {
	defer close(w.done)
	r := bufio.NewReader(out)
	for {
		line, err := r.ReadBytes('\n')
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
			ch <- reply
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
			return &rpcFailure{method, r.Error.Message}
		}
		if out != nil {
			return json.Unmarshal(r.Result, out)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return errors.New("Codex App Server 已断开")
	}
}

type codexClient struct {
	mu      sync.Mutex
	current *wire
}

func (c *codexClient) connect(ctx context.Context) (*wire, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.current; w != nil {
		select {
		case <-w.done:
		default:
			return w, nil
		}
	}
	path, err := codexBinary()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(path, "app-server", "--stdio")
	background(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		in.Close()
		return nil, err
	}
	w := &wire{cmd: cmd, in: in, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
	go func() { w.read(out); cmd.Wait() }()
	if err = w.rpc(ctx, "initialize", fields{"clientInfo": fields{"name": "mvp_agent", "version": version}, "capabilities": fields{"experimentalApi": true}}, nil); err == nil {
		err = w.write(fields{"method": "initialized", "params": fields{}})
	}
	if err != nil {
		in.Close()
		cmd.Process.Kill()
		return nil, err
	}
	c.current = w
	return w, nil
}
func (c *codexClient) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.current; w != nil {
		w.in.Close()
		select {
		case <-w.done:
		case <-time.After(4 * time.Second):
			w.cmd.Process.Kill()
		}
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
func (c *codexClient) newWorker(ctx context.Context, dir, source, taskID string) (string, error) {
	p := fields{"cwd": dir}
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
	// Name the empty draft before publishing its ID, so a cold App Server
	// can recover it even if we stop before its first instruction is queued.
	if err := c.call(ctx, "thread/name/set", fields{"threadId": r.Thread.ID, "name": "MVP 工作 " + taskID}, nil); err != nil {
		return "", err
	}
	return r.Thread.ID, nil
}
func (c *codexClient) wakeWorker(ctx context.Context, id string) (bool, error) {
	t, err := c.info(ctx, id)
	if err != nil {
		return false, err
	}
	if t.Status.Type != "notLoaded" {
		return false, nil
	}
	return true, c.call(ctx, "thread/resume", fields{"threadId": id, "excludeTurns": true}, nil)
}

func (e envelope) message() string {
	body, _ := json.Marshal(e)
	var header string
	switch {
	case e.To == "worker":
		header = "本任务的工作指示。按用户要求执行。日常进度用 status_only 记录，需要决定或交付时再通知调度。"
	case e.From == "worker":
		header = "本任务工作方的回报。按委托方当前要求验收；latestOriginUpdate 是委托方在派单后的补充或变更。核对 status.originUpdates，向委托方回传终态时附最新 originRevision。"
	case e.From == "service":
		header = "工作回合状态通知。尊重停止操作，等候新的工作指示。"
	case e.To == "origin":
		header = "委托任务回报。在当前聊天告知用户即可，只有新的要求才需要向对端发消息。"
	default:
		header = "委托方发来的任务要求。派工后结束当前回合，后续需要处理的回报会唤醒本聊天。"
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
	Type     string
	ClientID string `json:"clientId"`
	Content  json.RawMessage
}

func (i turnItem) eventID() string {
	if i.Type != "userMessage" {
		return ""
	}
	var content []struct{ Type, Text string }
	if json.Unmarshal(i.Content, &content) == nil {
		for _, part := range content {
			header, body, ok := strings.Cut(part.Text, "\n")
			if ok && part.Type == "text" && strings.HasPrefix(header, "[mvp-agent] ") {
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
			for _, i := range t.Items {
				if i.Type == "userMessage" && (i.ClientID == event || i.eventID() == event) {
					return codexTurn{ID: t.ID, Status: t.Status}, nil
				}
			}
		}
		if next == "" {
			return codexTurn{}, nil
		}
		cursor = next
	}
}
