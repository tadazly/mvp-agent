package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
)

// Names are Codex agent paths, not file paths. Only thread/read supplies paths
// to local files. Never accept a child UUID on the strength of message text.
func directAgentPath(path string) bool {
	name, ok := strings.CutPrefix(path, "/root/")
	return ok && name != "" && name != "." && name != ".." && len(name) <= 256 && !strings.ContainsAny(name, "/\\\x00\r\n")
}

type roundStart struct {
	turn, parent, child string
	offset              int64
	ended, ambiguous    bool
}

const maxRoundLookback = 16 << 20

// Bound discovery to recent metadata. No interpretation of names, input,
// replies or tool arguments. A truncated line is not evidence.
func latestRound(ctx context.Context, f *os.File, thread, path string) (roundStart, error) {
	info, err := f.Stat()
	if err != nil {
		return roundStart{}, err
	}
	for window := int64(64 << 10); window <= maxRoundLookback; window *= 4 {
		start := max(0, info.Size()-window)
		rd := bufio.NewReader(io.NewSectionReader(f, start, info.Size()-start))
		var s roundStart
		offset := start
		for {
			if err := ctx.Err(); err != nil {
				return roundStart{}, err
			}
			line, err := rd.ReadBytes('\n')
			if err == io.EOF {
				break
			}
			if err != nil {
				return roundStart{}, err
			}
			pos := offset
			offset += int64(len(line))
			if pos != 0 && pos == start || !bytes.Contains(line, []byte(`"event_msg"`)) ||
				!(bytes.Contains(line, []byte(`"task_started"`)) || bytes.Contains(line, []byte(`"task_complete"`)) ||
					bytes.Contains(line, []byte(`"turn_aborted"`)) || bytes.Contains(line, []byte(`"SubAgentActivity"`))) {
				continue
			}
			var row struct {
				Type    string
				Payload struct {
					Type        string
					Thread      string `json:"thread_id"`
					Turn        string `json:"turn_id"`
					Attribution struct {
						Parent string `json:"parent_turn_id"`
					} `json:"turn_attribution"`
					Item struct {
						Type, Kind string
						Thread     string `json:"agent_thread_id"`
						Path       string `json:"agent_path"`
					}
				}
			}
			if json.Unmarshal(line, &row) != nil || row.Type != "event_msg" {
				continue
			}
			p := row.Payload
			switch p.Type {
			case "task_started":
				s = roundStart{turn: p.Turn, parent: p.Attribution.Parent, offset: pos}
			case "turn_aborted", "task_complete":
				if p.Turn == s.turn {
					s.ended = true
				}
			case "item_completed":
				if path != "" && p.Thread == thread && p.Turn == s.turn && p.Item.Type == "SubAgentActivity" &&
					p.Item.Path == path && (p.Item.Kind == "started" || p.Item.Kind == "interacted") {
					s.ambiguous = s.child != ""
					s.child = p.Item.Thread
				}
			}
		}
		if validID(s.turn) {
			return s, nil
		}
		if start == 0 {
			break
		}
	}
	return roundStart{}, errors.New("近期记录中未找到可核实的回合开始事件")
}

func childOf(f *os.File, thread, parent, path string) bool {
	line, err := bufio.NewReader(io.LimitReader(f, maxRoundLookback)).ReadBytes('\n')
	var meta struct {
		Type    string
		Payload struct {
			ID     string
			Source struct {
				Subagent struct {
					Spawn struct {
						Parent string `json:"parent_thread_id"`
						Path   string `json:"agent_path"`
					} `json:"thread_spawn"`
				}
			}
		}
	}
	if err != nil || json.Unmarshal(line, &meta) != nil || meta.Type != "session_meta" || meta.Payload.ID != thread {
		return false
	}
	spawn := meta.Payload.Source.Subagent.Spawn
	return spawn.Parent == parent && spawn.Path == path
}

func (c *codexClient) rolloutFile(ctx context.Context, thread string) (*os.File, error) {
	info, err := c.info(ctx, thread)
	if err != nil {
		return nil, err
	}
	return os.Open(info.Path)
}

func (n *node) resolveWatch(ctx context.Context, thread string, a args) (watchRecord, error) {
	var w watchRecord
	f, err := n.runtime.rolloutFile(ctx, thread)
	if err != nil {
		return w, err
	}
	defer f.Close()
	parent, err := latestRound(ctx, f, thread, a.AgentPath)
	if err != nil {
		return w, err
	}
	if parent.ended || parent.parent != "" || !validID(parent.child) || parent.child == thread || a.ParentTurn != "" && a.ParentTurn != parent.turn {
		return w, errors.New("未核实当前主调度回合对该 subagent 的调用，若记录尚未写入可原样重试")
	}
	if parent.ambiguous && a.Turn == "" {
		return w, errors.New("本轮多次调用同一 subagent，需用 expectedTurnId 明确指定子回合")
	}
	child, err := n.runtime.rolloutFile(ctx, parent.child)
	if err != nil {
		return w, err
	}
	defer child.Close()
	if !childOf(child, parent.child, thread, a.AgentPath) {
		return w, errors.New("无法核实直属 subagent 身份")
	}
	s, err := latestRound(ctx, child, parent.child, "")
	if err != nil {
		return w, err
	}
	if s.parent != parent.turn || s.turn == parent.turn || a.Turn != "" && a.Turn != s.turn {
		return w, errors.New("未核实相匹配的子回合，若尚未启动可原样重试")
	}
	w.subagentRound = subagentRound{Key: a.Key, Path: a.AgentPath, Thread: parent.child, Turn: s.turn, ParentTurn: parent.turn}
	w.Task, w.Dispatcher, w.Mode, w.Status = a.Task, thread, a.Mode, "watching"
	w.ParentStart, w.ChildStart = parent.offset, s.offset
	return w, nil
}
