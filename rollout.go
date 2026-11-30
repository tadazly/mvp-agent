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
	turn, path string
	offset     int64
}

func (n *node) confirmDesktopTurn(ctx context.Context, thread, turn string) (string, error) {
	cursor := n.rollouts[thread]
	if cursor.turn != turn || cursor.path == "" {
		info, err := n.runtime.info(ctx, thread)
		if err != nil {
			return "", err
		}
		if !validID(turn) || info.Path == "" {
			return "", errors.New("无法核对桌面回合的结束记录")
		}
		cursor = rolloutCursor{turn: turn, path: info.Path}
	}
	status, err := cursor.readEnd()
	if err != nil {
		return "", err
	}
	if status == "inProgress" {
		if n.rollouts == nil {
			n.rollouts = map[string]rolloutCursor{}
		}
		n.rollouts[thread] = cursor
	} else {
		delete(n.rollouts, thread)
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
	if info.Size() < r.offset {
		r.offset = 0
	}
	if _, err = f.Seek(r.offset, io.SeekStart); err != nil {
		return "", err
	}
	rd := bufio.NewReaderSize(f, 64<<10)
	id := []byte(r.turn)
	for {
		line, err := rd.ReadBytes('\n')
		if err == io.EOF {
			return "inProgress", nil
		}
		if err != nil {
			return "", err
		}
		r.offset += int64(len(line))
		if !bytes.Contains(line, id) || !bytes.Contains(line, []byte(`"event_msg"`)) {
			continue
		}
		var row struct {
			Type    string
			Payload struct {
				Type string
				Turn string `json:"turn_id"`
			}
		}
		if json.Unmarshal(line, &row) != nil || row.Type != "event_msg" || row.Payload.Turn != r.turn {
			continue
		}
		switch row.Payload.Type {
		case "turn_aborted":
			return "interrupted", nil
		case "task_complete":
			return "completed", nil
		}
	}
}
