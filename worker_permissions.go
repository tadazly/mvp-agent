package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
)

// Only the local service operator can opt in. Pin the grant to one dispatcher,
// including across host rebinds. Never take a profile from an incoming message.
const inheritFromEnv = "MVP_AGENT_INHERIT_PERMISSIONS_FROM"

func workerPermissionMode(dispatcher string) string {
	from := os.Getenv(inheritFromEnv)
	if from == "" {
		return "default"
	}
	if !validID(from) || from != dispatcher {
		return "mismatch"
	}
	return "inherit"
}

type permissionSnapshot struct {
	Approval any    `json:"approvalPolicy"`
	Reviewer string `json:"approvalsReviewer"`
	Profile  *struct {
		ID string `json:"id"`
	} `json:"activePermissionProfile"`
	Sandbox fields `json:"sandbox"`
}

func (p *permissionSnapshot) check(r *permissionSnapshot) error {
	if p == nil {
		return nil
	}
	if !reflect.DeepEqual(p.Approval, r.Approval) || p.Reviewer != r.Reviewer ||
		!reflect.DeepEqual(p.Sandbox, r.Sandbox) || p.Profile != nil && !reflect.DeepEqual(p.Profile, r.Profile) {
		return errors.New("Codex 返回的工作会话权限与主调度不符，已暂停投递")
	}
	return nil
}

func (p *permissionSnapshot) apply(params fields, update bool) error {
	if p == nil {
		return nil
	}
	if p.Approval == nil || p.Reviewer == "" || p.Sandbox == nil || p.Sandbox["type"] == nil {
		return errors.New("主调度没有返回完整权限")
	}
	params["approvalPolicy"] = p.Approval
	params["approvalsReviewer"] = p.Reviewer
	if p.Profile != nil && p.Profile.ID != "" {
		params["permissions"] = p.Profile.ID
		return nil
	}
	// An explicit legacy --sandbox selection has no profile ID. Only pass
	// documented local modes and compare the effective policy before dispatch.
	mode := map[string]string{"readOnly": "read-only", "workspaceWrite": "workspace-write", "dangerFullAccess": "danger-full-access"}
	kind, _ := p.Sandbox["type"].(string)
	if mode[kind] == "" {
		return errors.New("无法继承主调度的沙箱类型")
	}
	if update {
		params["sandboxPolicy"] = p.Sandbox
	} else {
		params["sandbox"] = mode[kind]
	}
	return nil
}

func dispatcherPermissions(ctx context.Context, dispatcher string) (*permissionSnapshot, error) {
	switch workerPermissionMode(dispatcher) {
	case "default":
		return nil, nil
	case "mismatch":
		return nil, errors.New("工作会话权限授权与当前主调度不匹配，请检查后台配置")
	}
	// A separate, short-lived connection avoids keeping a second subscriber
	// for interactive requests. Never load the dispatcher on our stdio server.
	owner := &codexClient{proxy: true}
	defer owner.close()
	p, err := readPermissions(ctx, owner, dispatcher)
	if err != nil {
		return nil, fmt.Errorf("读取主调度实时权限失败：%w", err)
	}
	return p, nil
}

func readPermissions(ctx context.Context, c *codexClient, id string) (*permissionSnapshot, error) {
	t, err := c.info(ctx, id)
	if err != nil {
		return nil, err
	}
	if t.Status.Type != "active" && t.Status.Type != "idle" {
		return nil, errOwnerUnavailable
	}
	// thread/read does not include permissions. Attach without overrides or
	// history only after the owner confirms it already has this thread loaded.
	var r threadResult
	if err = c.call(ctx, "thread/resume", fields{"threadId": id, "excludeTurns": true}, &r); err != nil {
		return nil, err
	}
	if r.Thread.ID != id || (r.Thread.Status.Type != "active" && r.Thread.Status.Type != "idle") {
		return nil, errOwnerUnavailable
	}
	return &r.permissionSnapshot, nil
}

// Prepare a new queued turn before queue/add can start it. Steers always
// retain the running turn's permissions. Re-check after a cold resume.
func (c *codexClient) prepareWorker(ctx context.Context, id, dispatcher string, enqueue bool) (bool, error) {
	t, err := c.info(ctx, id)
	if err != nil {
		return false, err
	}
	cold := t.Status.Type == "notLoaded"
	if !cold && !enqueue {
		return false, nil
	}
	if !cold && t.Status.Type != "idle" {
		return false, errors.New("等待工作会话空闲后核对下一轮权限")
	}
	p, err := dispatcherPermissions(ctx, dispatcher)
	if err != nil {
		return false, err
	}
	params := fields{"threadId": id}
	if err = p.apply(params, !cold); err != nil {
		return false, err
	}
	if cold {
		params["excludeTurns"] = true
		var r threadResult
		if err = c.call(ctx, "thread/resume", params, &r); err != nil {
			return false, err
		}
		if p != nil && r.Thread.ID != id {
			return false, errAccess
		}
		return true, p.check(&r.permissionSnapshot)
	}
	if p == nil {
		return false, nil
	}
	if err = c.call(ctx, "thread/settings/update", params, nil); err != nil {
		return false, err
	}
	actual, err := readPermissions(ctx, c, id)
	if err != nil {
		return false, err
	}
	return false, p.check(actual)
}
