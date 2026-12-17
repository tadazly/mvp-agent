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
	"sync"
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
		if k == "allowFrom" {
			p[k] = fields{"type": "array", "items": fields{"type": "string"}, "maxItems": maxAllowedSources, "description": v}
			continue
		}
		if k == "files" || k == "attachmentIds" {
			p[k] = fields{"type": "array", "items": fields{"type": "string"}, "maxItems": maxSendFiles, "description": v}
			continue
		}
		typ := "string"
		if k == "stop" || k == "resume" || k == "listPeers" || k == "inspectQueue" || k == "coordinationOnly" || k == "silentByRequest" {
			typ = "boolean"
		}
		if k == "originRevision" || k == "waitSeconds" || k == "afterSequence" || k == "attachmentOffset" || k == "reviewedRevision" {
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
	tool("host", "绑定主调度、签发十分钟有效的配对码，或由绑定的调度管理入站访问。", map[string]string{
		"dispatchMode": "用户要求一单一个独立执行会话时选 worker_required。manual 允许手动决定。共享中单独设置会持久保存，不另发配对码。",
		"listen":       "本机局域网 IP:端口，0 自动选端口。", "workspace": "授权的本机项目目录，默认当前聊天的项目。", "stop": "停止共享。",
		"allowFrom": "允许连接的来源 IP 或私网 CIDR。单独传此项只更新已有主调度的规则，空数组恢复私网来源。首次共享时同时传 workspace 或 listen。",
		"listPeers": "单独使用，查看设备 ID、配对来源、访问规则和连接拒绝计数。", "revokePeerId": "单独使用，从此主机永久撤销指定设备凭据。",
	}),
	tool("hosts", "列出本设备已配对的主机及当前聊天的默认主机。", nil),
	tool("pair", "用配对码添加主机，或选用已配对主机作为当前聊天的默认目标。", map[string]string{"code": "新配对时传完整配对码。", "hostId": "选择已有主机时传 hosts 中的 ID，与 code 二选一。", "name": "可选，用用户提供的名称给这台主机添加本地备注。"}),
	tool("send", "发单、补充、返工均省略 mode。完成、提交、可验收、阻塞和需要确认时必须主动回报，即使仍在 running。仅普通进度可静默。仅 applied、admitted 能确认 Codex 已接收。", map[string]string{
		"reportKind":       "工作方和主调度按实际内容标注回报类型。progress 普通进度，completed 完成或阶段交付，submitted 提交或推送，blocked 阻塞，needs_input 需要用户确认。重要回报省略 mode。",
		"silentByRequest":  "仅用户明确要求本次不通知时，配合 mode=status_only 传 true。不可自行决定静默交付。",
		"coordinationOnly": "仅纯问候、查询等无需执行的事项直接答复 done 时为 true。开发、操作和验证必须先派工。",
		"taskId":           "新任务省略。已有任务用 taskId，也可直接用本聊天回报中的 #编号。", "text": "任务或回报正文。简短结果直接写在这里；有详细记录时配合 summary。interrupt 时可省略。", "requestId": "本次操作的稳定标识，重试原样复用。",
		"summary":        "可选。回报正文较长时，写一句可独立处理的结论，保留待办或阻塞（单行、最多 280 个字符）。接收 Agent 直接读这句，全文按需查看。",
		"hostId":         "可选，仅新任务可指定目标，取 hosts 中的 ID。省略时用当前聊天的默认主机。",
		"mode":           "通常省略，默认 steer，无法引导时转排队。仅用户要求另开一轮才传 queue。status_only 用于普通进度，重要回报自动转 steer。interrupt 停止指定回合。",
		"to":             "origin、dispatcher 或 worker。普通消息中主调度默认回报 origin，委托方和工作方默认发往 dispatcher。给已有工作会话发指示时指定 worker。",
		"expectedTurnId": "可选，将 steer 或 interrupt 限定到指定回合。省略时由接收端锁定目标聊天的当前回合。",
		"state":          "调度回报给 origin 时可设 accepted、running、needs_input、paused、done、failed。",
		"originRevision": "委托方发过补充时，调度按 status.originUpdates 核对要求后，提交 done 或 failed 时附最新 revision。",
		"files":          "要发送的本地普通文件，使用当前聊天工作目录中的绝对或相对路径。后台传输收件。",
		"attachmentIds":  "转交本任务已校验的附件时传这些 ID，可从 status.attachments 或入站消息取得。",
	}, "requestId"),
	tool("status", "按 reportRef 读取原文和附件，或按 taskId 查询最新进展和主调度最近的 reportDeliveries。按序号核对，queued 不代表 Codex 已收到。委托方可限时等待。", map[string]string{
		"reportRef":        "仅在需要原文、附件路径或独立核验时，单独传聊天消息里的 #编号读取该条回报。摘要足够时直接处理。",
		"attachmentOffset": "与 taskId 单独使用，从 0 起按登记顺序每页最多 16 个。大任务默认展示最近附件和当前回报的引用。完整列表按 nextAttachmentOffset 继续读取。",
		"inspectQueue":     "与 taskId 单独使用，查本机与主机队列、最近投递阶段与原因、workerBound 和拒收记录。state 是上次报告，不能证明有回合在运行。",
		"reviewedRevision": "仅主调度确认已处理到的补充版本。与 taskId 单独使用，跳过该版本及以前未投递的自动排队文字补充。结单自动确认。",
		"taskId":           "可选，指定一个任务。", "resume": "用户希望恢复本聊天此任务的推送时传 true，并指定 taskId。缺省只读。",
		"waitSeconds":   "委托方等待指定任务的新回报，1 到 30 秒。到期返回当前状态和 waitStatus=timeout。",
		"afterSequence": "与 waitSeconds 同用，传已读的 reportSequence，缺省从 0 开始。",
	}),
	tool("history", "在主调度已授权的项目中按名称查询历史会话。", map[string]string{"workspace": "可选，所查子项目的绝对路径。", "query": "可选，聊天标题中的文字。", "cursor": "下一页游标。"}),
	tool("work", "独立派工模式下每笔执行类任务必须先用 work 绑定工作会话。重复调用只返回原绑定，续派用 send(to=worker)。", map[string]string{"taskId": "已收到的任务 ID。", "originRevision": "有补充时先核对 status.originUpdates，传入最新 revision。", "text": "包含最新要求、共享资源和交接范围的工作说明。缺省使用原始委托。", "sourceThreadId": "可选，history 查到的本机项目历史。", "workspace": "可选，授权范围内的项目目录。"}, "taskId"),
	tool("watch", "主调度可选登记本回合启动或续派的直属 subagent 的单轮完成事件。仅记录事实，不判定结果或执行任务。status(taskId) 可查 subagentWatches。", map[string]string{
		"taskId": "所属委托。", "requestId": "本任务内本轮登记的唯一标识。重试、标记已处理或取消时沿用。",
		"agentPath": "登记时必填，使用 Codex 返回的完整路径，如 /root/review。", "expectedTurnId": "可选，限定子回合 ID。",
		"mode":   "登记时必选。queue 在本回合和子回合都结束后给原主调度排队一次。status_only 只记录。",
		"action": "省略表示登记。handled 标记已自行处理，cancel 取消登记。两者只传 taskId 和 requestId，不影响子会话。",
	}, "taskId", "requestId"),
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
			Turn   string `json:"turnId"`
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
	if p.Name == "watch" {
		a.ParentTurn = p.Meta.Turn
	}
	return callNode(ctx, dir, p.Name, p.Meta.Thread, a)
}
func mcp(dir string, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	enc := json.NewEncoder(out)
	var writeMu sync.Mutex
	write := func(reply fields) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return enc.Encode(reply)
	}
	lifetime, stop := context.WithCancel(context.Background())
	var waiting sync.Map // JSON-RPC request ID -> cancellation for an open status wait.
	var workers sync.WaitGroup
	defer func() { stop(); workers.Wait() }()
	for scanner.Scan() {
		var r mcpRequest
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			if err = write(fields{"jsonrpc": "2.0", "id": nil, "error": fields{"code": -32700, "message": "parse error"}}); err != nil {
				return err
			}
			continue
		}
		if len(r.ID) == 0 {
			if r.Method == "notifications/cancelled" {
				var p struct {
					RequestID json.RawMessage `json:"requestId"`
				}
				if json.Unmarshal(r.Params, &p) == nil {
					if fn, ok := waiting.Load(string(p.RequestID)); ok {
						fn.(context.CancelFunc)()
					}
				}
			}
			continue
		}
		reply := fields{"jsonrpc": "2.0", "id": r.ID}
		switch r.Method {
		case "initialize":
			var saved struct {
				Host  struct{ Enabled bool }
				Link  *link
				Hosts map[string]json.RawMessage
			}
			if readJSON(filepath.Join(dir, "state.json"), &saved) == nil && (saved.Host.Enabled || saved.Link != nil || len(saved.Hosts) > 0) {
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
			var query struct {
				Name      string
				Arguments struct{ WaitSeconds int }
			}
			if json.Unmarshal(r.Params, &query) == nil && query.Name == "status" && query.Arguments.WaitSeconds > 0 {
				ctx, cancel := context.WithCancel(lifetime)
				key := string(r.ID)
				if _, exists := waiting.LoadOrStore(key, cancel); exists {
					cancel()
					reply["error"] = fields{"code": -32600, "message": "重复的请求 ID"}
					break
				}
				workers.Go(func() {
					defer cancel()
					defer waiting.Delete(key)
					reply["result"] = mcpCallResult(ctx, dir, r.Params)
					_ = write(reply)
				})
				continue
			}
			ctx, cancel := context.WithTimeout(lifetime, 30*time.Minute)
			reply["result"] = mcpCallResult(ctx, dir, r.Params)
			cancel()
		default:
			reply["error"] = fields{"code": -32601, "message": fmt.Sprintf("unknown method %s", r.Method)}
		}
		if err := write(reply); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func mcpCallResult(ctx context.Context, dir string, params json.RawMessage) fields {
	v, err := mcpTool(ctx, dir, params)
	var output string
	if err != nil {
		output = err.Error()
	} else {
		b, _ := json.Marshal(v)
		output = string(b)
	}
	return fields{"content": []fields{{"type": "text", "text": output}}, "isError": err != nil}
}
