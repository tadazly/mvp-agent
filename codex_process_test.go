package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Run the test binary as a small app-server, including a descendant that
// keeps both pipes open without reading them after the server exits.
func TestMain(m *testing.M) {
	dir := os.Getenv("MVP_TEST_STDIO_DIR")
	if dir != "" && len(os.Args) == 3 && os.Args[1] == "app-server" && os.Args[2] == "--stdio" {
		os.Exit(fakeStdio(dir))
	}
	os.Exit(m.Run())
}

func fakeStdio(dir string) int {
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	for {
		var req struct {
			ID     int64
			Method string
		}
		if dec.Decode(&req) != nil {
			return 0
		}
		switch req.Method {
		case "initialized":
			continue
		case "thread/queue/add":
			// Leave a record of the possibly applied side effect.
			f, err := os.OpenFile(filepath.Join(dir, "attempts"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				return 2
			}
			f.WriteString("x")
			f.Close()
			hold := exec.Command(os.Args[0], "-test.run=^TestHoldCodexPipes$")
			hold.Stdin, hold.Stdout = os.Stdin, os.Stdout
			background(hold)
			if hold.Start() != nil {
				return 3
			}
			// Exit while the second request is writing. The remainder
			// cannot fit in the pipe and the descendant never reads it.
			var b [1]byte
			if _, err := os.Stdin.Read(b[:]); err != nil {
				return 4
			}
			return 23
		}
		if enc.Encode(fields{"id": req.ID, "result": fields{"pid": os.Getpid()}}) != nil {
			return 5
		}
	}
}

func TestHoldCodexPipes(t *testing.T) {
	dir := os.Getenv("MVP_TEST_STDIO_DIR")
	if dir == "" {
		t.Skip("subprocess only")
	}
	must(t, os.WriteFile(filepath.Join(dir, "ready"), nil, 0600))
	defer os.Remove(filepath.Join(dir, "ready"))
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		if _, err := os.Stat(filepath.Join(dir, "release")); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStdioExitWithInheritedPipes(t *testing.T) {
	dir := t.TempDir()
	bin, err := os.Executable()
	must(t, err)
	t.Setenv("MVP_AGENT_CODEX", bin)
	t.Setenv("MVP_TEST_STDIO_DIR", dir)
	var c codexClient
	t.Cleanup(c.close)
	ready := filepath.Join(dir, "ready")
	t.Cleanup(func() {
		must(t, os.WriteFile(filepath.Join(dir, "release"), nil, 0600))
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
			if _, err := os.Stat(ready); os.IsNotExist(err) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Error("pipe holder did not exit")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var initial struct{ PID int }
	must(t, c.call(ctx, "ping", nil, &initial))
	lost := make(chan error, 2)
	go func() { lost <- c.call(ctx, "thread/queue/add", nil, nil) }()
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		select {
		case err := <-lost:
			t.Fatalf("server failed before inheriting handles: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	go func() { lost <- c.call(ctx, "ping", fields{"data": strings.Repeat("x", 4<<20)}, nil) }()
	for range 2 {
		select {
		case err := <-lost:
			if !errors.Is(err, errAppServerDisconnected) {
				t.Fatalf("expected disconnection, got %v", err)
			}
		case <-ctx.Done():
			t.Fatal("RPC stuck after child exit")
		}
	}
	if s := c.diagnostics(); s["state"] != "disconnected" || s["pid"] != nil {
		t.Fatal(s)
	}
	var wg sync.WaitGroup
	var pids [8]int
	for i := range pids {
		wg.Go(func() {
			var r struct{ PID int }
			if err := c.call(ctx, "ping", nil, &r); err != nil {
				t.Error(err)
			}
			pids[i] = r.PID
		})
	}
	wg.Wait()
	for _, pid := range pids {
		if pid == 0 || pid == initial.PID || pid != pids[0] {
			t.Fatalf("expected one fresh server, old=%d new=%v", initial.PID, pids)
		}
	}
	if s := c.diagnostics(); s["state"] != "connected" || s["pid"] != pids[0] {
		t.Fatal(s)
	}
	b, err := os.ReadFile(filepath.Join(dir, "attempts"))
	must(t, err)
	if string(b) != "x" {
		t.Fatal("replayed a potentially committed request")
	}
}
