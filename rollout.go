package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
)

// Follow only the owning desktop's lifecycle records. Never execute or
// interpret conversation content. An incomplete final line is retried.
type rolloutCursor struct {
	thread, turn, path string
	offset             int64
	file               os.FileInfo
	started            bool
	next               string
	superseded         bool
}

// Several tasks can share a chat. Keep independent offsets while their
// queued turns or uncertain steers await confirmation.
func (n *node) confirmDesktopTurn(ctx context.Context, p delivery, turn string) (string, error) {
	cursor := n.rollouts[p.Event.ID]
	if cursor.thread != p.Thread || cursor.turn != turn || cursor.path == "" {
		info, err := n.runtime.info(ctx, p.Thread)
		if err != nil {
			return "", err
		}
		if !validID(turn) || info.Path == "" {
			return "", errors.New("无法核对桌面回合的结束记录")
		}
		cursor = rolloutCursor{thread: p.Thread, turn: turn, path: info.Path}
	}
	status, err := cursor.readEnd()
	if err != nil {
		delete(n.rollouts, p.Event.ID)
		return "", err
	}
	if status == "inProgress" || status == "superseded" && p.Steer != nil {
		if n.rollouts == nil {
			n.rollouts = map[string]rolloutCursor{}
		}
		n.rollouts[p.Event.ID] = cursor
	} else {
		delete(n.rollouts, p.Event.ID)
	}
	return status, nil
}

func (r *rolloutCursor) readEnd() (string, error) {
	f, err := os.Open(r.path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if r.offset == 0 || info.Size() < r.offset || r.file != nil && !os.SameFile(info, r.file) {
		r.offset = 0
		r.started, r.next, r.superseded = false, "", false
	}
	r.file = info
	if r.offset == info.Size() && !r.superseded {
		return "inProgress", nil
	}
	if _, err = f.Seek(r.offset, io.SeekStart); err != nil {
		return "", err
	}
	rd := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := rd.ReadBytes('\n')
		if err == io.EOF {
			// An explicit stop for the original turn takes precedence, even
			// when it was flushed late. Never decide from a partial record.
			if len(line) == 0 && r.superseded {
				return "superseded", nil
			}
			return "inProgress", nil
		}
		if err != nil {
			return "", err
		}
		r.offset += int64(len(line))
		if !r.started && !bytes.Contains(line, []byte(r.turn)) ||
			!bytes.Contains(line, []byte(`"event_msg"`)) ||
			!(bytes.Contains(line, []byte(`"task_started"`)) || bytes.Contains(line, []byte(`"task_complete"`)) || bytes.Contains(line, []byte(`"turn_aborted"`))) {
			continue
		}
		var row struct {
			Type    string
			Payload struct {
				Type string
				Turn string `json:"turn_id"`
				Root string `json:"root_turn_id"`
			}
		}
		if json.Unmarshal(line, &row) != nil || row.Type != "event_msg" || !validID(row.Payload.Turn) {
			continue
		}
		if row.Payload.Turn != r.turn {
			// A crash may leave only task_started. Require a complete
			// subsequent turn in this same rollout, in file order.
			if !r.started || row.Payload.Root != "" && row.Payload.Root != row.Payload.Turn {
				continue
			}
			switch row.Payload.Type {
			case "task_started":
				r.next = row.Payload.Turn
			case "task_complete", "turn_aborted":
				if r.next == row.Payload.Turn {
					r.superseded = r.superseded || row.Payload.Type == "task_complete"
					r.next = ""
				}
			}
			continue
		}
		switch row.Payload.Type {
		case "task_started":
			r.started, r.next, r.superseded = true, "", false
		case "turn_aborted":
			return "interrupted", nil
		case "task_complete":
			return "completed", nil
		}
	}
}
