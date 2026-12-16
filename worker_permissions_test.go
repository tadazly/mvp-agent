package main

import (
	"context"
	"errors"
	"testing"
)

func TestWorkerPermissionScope(t *testing.T) {
	ctx := context.Background()
	hub := uuid()
	t.Setenv(inheritFromEnv, "")
	p, err := dispatcherPermissions(ctx, hub)
	must(t, err)
	params := fields{}
	must(t, p.apply(params, false))
	if len(params) != 0 || workerPermissionMode(hub) != "default" {
		t.Fatal(params)
	}
	t.Setenv(inheritFromEnv, hub)
	if workerPermissionMode(hub) != "inherit" {
		t.Fatal("not enabled")
	}
	if _, err = dispatcherPermissions(ctx, uuid()); err == nil {
		t.Fatal("transferred across rebind")
	}
	for _, status := range []string{"notLoaded", "systemError"} {
		c := codexClient{current: queueWire(t, func(m string, a fields) fields {
			if m != "thread/read" {
				t.Errorf("must not load an absent dispatcher: %s", m)
			}
			return fields{"thread": fields{"id": hub, "status": fields{"type": status}}}
		})}
		if _, err = readPermissions(ctx, &c, hub); !errors.Is(err, errOwnerUnavailable) {
			t.Fatal(err)
		}
	}
}

func TestInheritLiveWorkerPermissions(t *testing.T) {
	ctx := context.Background()
	hub, child := uuid(), uuid()
	for _, source := range []string{"", uuid()} {
		for _, mismatch := range []bool{false, true} {
			sandbox := fields{"type": "dangerFullAccess"}
			full := func(id string) fields {
				return fields{
					"thread":  fields{"id": id, "status": fields{"type": "active"}},
					"sandbox": sandbox, "approvalPolicy": "never", "approvalsReviewer": "user",
					"activePermissionProfile": fields{"id": ":danger-full-access"},
				}
			}
			owner := codexClient{current: queueWire(t, func(m string, a fields) fields {
				if a["threadId"] != hub || m != "thread/read" && (m != "thread/resume" || a["excludeTurns"] != true || len(a) != 2) {
					t.Error(m, a)
				}
				return full(hub)
			})}
			snapshot, err := readPermissions(ctx, &owner, hub)
			must(t, err)
			runtime := codexClient{current: queueWire(t, func(m string, a fields) fields {
				if m == "thread/name/set" && !mismatch {
					return fields{}
				}
				if source == "" && m != "thread/start" || source != "" && (m != "thread/fork" || a["threadId"] != source) {
					t.Error(m, a)
				}
				if a["permissions"] != ":danger-full-access" || a["sandbox"] != nil || a["approvalPolicy"] != "never" || a["approvalsReviewer"] != "user" {
					t.Error(a)
				}
				result := full(child)
				if mismatch {
					result["sandbox"] = fields{"type": "workspaceWrite"}
				}
				return result
			})}
			id, err := runtime.newWorker(ctx, t.TempDir(), source, uuid(), snapshot)
			if mismatch && (err == nil || id != "") || !mismatch && (err != nil || id != child) {
				t.Fatal(id, err)
			}
		}
	}
}

func TestWorkerLegacySandboxAndReviewer(t *testing.T) {
	p := &permissionSnapshot{Sandbox: fields{"type": "readOnly", "networkAccess": false}, Approval: "on-request", Reviewer: "user"}
	create, update := fields{}, fields{}
	must(t, p.apply(create, false))
	must(t, p.apply(update, true))
	if create["sandbox"] != "read-only" || update["sandboxPolicy"].(fields)["networkAccess"] != false || update["permissions"] != nil {
		t.Fatal(create, update)
	}
	changed := *p
	changed.Approval = "never"
	if p.check(&changed) == nil {
		t.Fatal("accepted modified approval policy")
	}
	changed = *p
	changed.Reviewer = "auto_review"
	if p.check(&changed) == nil {
		t.Fatal("accepted modified reviewer")
	}
	p.Sandbox = fields{"type": "externalSandbox"}
	if p.apply(fields{}, false) == nil {
		t.Fatal("unsafe fallback")
	}
}
