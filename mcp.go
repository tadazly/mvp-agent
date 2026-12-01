package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"
)

type toolDef struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Input       fields `json:"inputSchema"`
}

func tool(name, desc string, props map[string]string, required ...string) toolDef {
	p := fields{}
	for k, v := range props {
		if k == "files" || k == "attachmentIds" {
			p[k] = fields{"type": "array", "items": fields{"type": "string"}, "maxItems": maxSendFiles, "description": v}
			continue
		}
		typ := "string"
		if k == "stop" || k == "resume" {
			typ = "boolean"
		}
		if k == "originRevision" {
			typ = "integer"
		}
		p[k] = fields{"type": typ, "description": v}
	}
	schema := fields{"type": "object", "properties": p, "additionalProperties": false}
	if len(required) > 0 {
		schema["required"] = required
	}
	return toolDef{name, desc, schema}
}

var operations = []toolDef{
	tool("host", "将当前专用聊天绑定为主调度，签发十分钟有效的一次性配对码，或停止共享。", map[string]string{"listen": "本机局域网 IP:端口，0 自动选端口。", "workspace": "授权的本机项目目录，默认当前聊天的项目。", "stop": "停止共享，由当前绑定的调度调用。"}),
	tool("pair", "本机使用配对码连接一个主机。同一台委托电脑的其他聊天复用连接。", map[string]string{"code": "主机提供的完整配对码。"}, "code"),
	tool("send", "由发送 Agent 按用户意图选择投递。普通进度可只存状态，新指示可排队、引导活动工作回合或中断它。", map[string]string{
		"taskId": "新任务省略，其他消息必填。", "text": "任务或回报的正文。interrupt 时可省略。", "requestId": "本次操作的稳定标识，重试原样复用。",
		"mode":           "status_only 只记回报，queue 入队（缺省）。steer 引导正在执行的同任务回合，interrupt 结束它。检查 deliveryStatus，不可用时由你另选。",
		"to":             "origin、dispatcher 或 worker。首次委托到 dispatcher。委托方可用 to=worker 直接向本任务工作聊天排队、引导或中断。委托方的实时控制默认到 worker。",
		"expectedTurnId": "可选，将 steer 或 interrupt 限定到这个回合。",
		"state":          "调度回报给 origin 时可设 accepted、running、needs_input、paused、done、failed。",
		"originRevision": "委托方发过补充时，调度按 status.originUpdates 核对要求后，提交 done 或 failed 时附最新 revision。",
		"files":          "要发送的本地普通文件，使用当前聊天工作目录中的绝对或相对路径。后台传输收件。",
		"attachmentIds":  "转交本任务已校验的附件时传这些 ID，可从 status.attachments 或入站消息取得。",
	}, "requestId"),
	tool("status", "读取最近回报。调度可查看 workerReport，委托聊天仅可见自己的任务。", map[string]string{"taskId": "可选，指定一个任务。", "resume": "用户希望恢复本聊天此任务的推送时传 true，并指定 taskId。缺省只读。"}),
	tool("history", "在主调度已授权的项目中按名称查询历史会话。", map[string]string{"workspace": "可选，所查子项目的绝对路径。", "query": "可选，聊天标题中的文字。", "cursor": "下一页游标。"}),
	tool("work", "为任务创建独立 Codex 工作会话，或从选定的项目历史 fork，重复调用复用已绑定的工作会话。", map[string]string{"taskId": "已收到的任务 ID。", "text": "交给工作会话的任务说明，缺省使用原始委托。", "sourceThreadId": "可选，history 查到的本机项目历史。", "workspace": "可选，授权范围内的项目目录。"}, "taskId"),
}

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func mcpTool(ctx context.Context, dir string, raw json.RawMessage) (any, error) {
	var p struct {
		Name      string
		Arguments json.RawMessage
		Meta      struct {
			Thread string `json:"threadId"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, err
	}
	found := false
	for _, op := range operations {
		if p.Name == op.Name {
			found = true
			break
		}
	}
	if !found {
		return nil, errors.New("未知工具")
	}
	if !validID(p.Meta.Thread) {
		return nil, errors.New("本次 MCP 调用缺少可信的 _meta.threadId，请从真实 Codex 聊天调用")
	}
	var a args
	if len(p.Arguments) > 0 {
		if err := decodeOne(strings.NewReader(string(p.Arguments)), &a); err != nil {
			return nil, err
		}
	}
	return callNode(ctx, dir, p.Name, p.Meta.Thread, a)
}
func mcp(dir string, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	enc := json.NewEncoder(out)
	for scanner.Scan() {
		var r mcpRequest
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			if err = enc.Encode(fields{"jsonrpc": "2.0", "id": nil, "error": fields{"code": -32700, "message": "parse error"}}); err != nil {
				return err
			}
			continue
		}
		if len(r.ID) == 0 {
			continue
		}
		reply := fields{"jsonrpc": "2.0", "id": r.ID}
		switch r.Method {
		case "initialize":
			var saved struct {
				Host struct{ Enabled bool }
				Link *link
			}
			if readJSON(filepath.Join(dir, "state.json"), &saved) == nil && (saved.Host.Enabled || saved.Link != nil) {
				go func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					_, _ = ensureNode(ctx, dir)
				}()
			}
			var p struct {
				Protocol string `json:"protocolVersion"`
			}
			json.Unmarshal(r.Params, &p)
			proto := "2025-11-25"
			switch p.Protocol {
			case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25":
				proto = p.Protocol
			}
			reply["result"] = fields{"protocolVersion": proto, "capabilities": fields{"tools": fields{}}, "serverInfo": fields{"name": "mvp-agent", "version": version}}
		case "tools/list":
			reply["result"] = fields{"tools": operations}
		case "ping":
			reply["result"] = fields{}
		case "tools/call":
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
			v, err := mcpTool(ctx, dir, r.Params)
			cancel()
			var output string
			if err != nil {
				output = err.Error()
			} else {
				b, _ := json.Marshal(v)
				output = string(b)
			}
			reply["result"] = fields{"content": []fields{{"type": "text", "text": output}}, "isError": err != nil}
		default:
			reply["error"] = fields{"code": -32601, "message": fmt.Sprintf("unknown method %s", r.Method)}
		}
		if err := enc.Encode(reply); err != nil {
			return err
		}
	}
	return scanner.Err()
}
