package main

import (
	"context"
	"errors"
)

// A slow file upload can outlive an active turn. Pin the turn before staging;
// retries use its durable identity and never steer a replacement turn.
func (n *node) fileTurn(ctx context.Context, peer, caller string, a args) (controlResult, error) {
	result := controlResult{Task: a.Task, Mode: "steer"}
	d, _ := n.view()
	_, _, target, err := d.controlTarget(peer, caller, a)
	if err != nil {
		return result, err
	}
	turn, err := n.activeTaskTurn(ctx, target, a.Task, a.Turn)
	if err != nil {
		result.Status, result.Detail = "unavailable", err.Error()
		return result, nil
	}
	result.Turn = turn
	return result, nil
}

func (n *node) steerFiles(ctx context.Context, caller string, a args) (any, error) {
	if a.State != "" || a.Task == "" || a.Resume || (a.Turn != "" && !validID(a.Turn)) {
		return nil, errors.New("带附件的引导需要现有任务和有效的回合")
	}
	if len(a.Files) == 0 {
		return n.control(ctx, caller, a)
	}
	d, _ := n.view()
	t, ok := d.Tasks[a.Task]
	local := ok && (caller == d.Host.Dispatcher || caller == t.Task.Worker)
	var h pairedHost
	if !local {
		var err error
		h, err = d.originHost(caller, a.Task, "")
		if err != nil {
			return nil, err
		}
	}
	key, fp := digest(caller+"\x00"+a.Task+"\x00"+a.Key), signature(a)
	plan, exists := d.FileSteers[key]
	if !exists {
		var result controlResult
		var err error
		probe := args{Task: a.Task, To: a.To, Turn: a.Turn}
		if local {
			result, err = n.fileTurn(ctx, "", caller, probe)
		} else {
			err = post(ctx, pinned(h.Link), h.Link.URL, "/v1/files/turn", h.Link.Token, controlRequest{caller, probe}, &result)
		}
		if err != nil {
			return nil, err
		}
		plan = controlReceipt{Fingerprint: fp, Turn: result.Turn, Status: result.Status, Detail: result.Detail}
		if err := n.update(func(d *db) error {
			if existing, ok := d.FileSteers[key]; ok {
				plan = existing
				return nil
			}
			if _, used := d.Receipts[key]; used {
				return errRequest
			}
			if d.FileSteers == nil {
				d.FileSteers = map[string]controlReceipt{}
			}
			d.FileSteers[key] = plan
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if plan.Fingerprint != fp {
		return nil, errRequest
	}
	if plan.Status == "unavailable" {
		return controlResult{Task: a.Task, Mode: "steer", Status: plan.Status, Detail: plan.Detail}, nil
	}
	stage := args{Task: a.Task, Mode: "status_only", Key: "file-stage/" + key, Files: a.Files, AttachmentIDs: a.AttachmentIDs, Text: "引导附件", fileStage: true}
	staged, err := n.sendAttachments(ctx, caller, stage)
	if err != nil {
		return nil, err
	}
	ids := staged.(controlResult).AttachmentIDs
	if !local {
		for {
			d, changed := n.view()
			files := d.Local[a.Task]
			ready := true
			for _, id := range ids {
				i := files.fileIndex(id)
				if i < 0 {
					return nil, errAccess
				}
				if !files.Attachments[i].PeerReceived {
					ready = false
					break
				}
			}
			if ready {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-changed:
			}
		}
	}
	a.Files, a.AttachmentIDs, a.Turn = nil, ids, plan.Turn
	a.fileSteer = true
	return n.control(ctx, caller, a)
}
