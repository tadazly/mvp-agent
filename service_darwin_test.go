package main

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDarwinPeerDial(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { listener.Close() })
	for _, tc := range []struct {
		name      string
		firstErr  error
		failures  int
		wantErr   error
		wantCalls int
	}{
		{"temporary no route", syscall.EHOSTUNREACH, 1, nil, 2},
		{"route still unavailable on the fifth dial", syscall.EHOSTUNREACH, 5, nil, 6},
		{"other error", syscall.ECONNREFUSED, 1, syscall.ECONNREFUSED, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			dialer := &net.Dialer{Timeout: 3 * time.Second, Control: func(_, _ string, _ syscall.RawConn) error {
				calls++
				if calls <= tc.failures {
					return tc.firstErr
				}
				return nil
			}}
			conn, err := peerDial(dialer)(context.Background(), "tcp4", listener.Addr().String())
			if conn != nil {
				conn.Close()
			}
			if calls != tc.wantCalls || !errors.Is(err, tc.wantErr) {
				t.Fatalf("dial returned %v after %d calls", err, calls)
			}
		})
	}
}

func TestDarwinLaunchAgentLifecycle(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "custom & socket")
	t.Setenv("MVP_AGENT_CODEX_SOCKET", socket)
	const probe = `printf '%s\n' "$PPID" "$MVP_AGENT_CODEX_SOCKET" "$XPC_SERVICE_NAME" > "$1.tmp" &&
		/bin/mv "$1.tmp" "$1" || exit 1
		if [ "$1" = crash ]; then kill -KILL "$$"; fi`
	for _, mode := range []string{"exit", "crash"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			must(t, launchService(ctx, "/bin/sh", []string{"-c", probe, "probe", mode}, dir))
			var target string
			t.Cleanup(func() {
				if target != "" {
					_ = exec.Command("/bin/launchctl", "bootout", target).Run()
				}
			})
			for ctx.Err() == nil {
				b, err := os.ReadFile(filepath.Join(dir, mode))
				if errors.Is(err, os.ErrNotExist) {
					waitChange(ctx, nil, 50*time.Millisecond)
					continue
				}
				must(t, err)
				lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
				if len(lines) != 3 || lines[0] != "1" || lines[1] != socket || !strings.HasPrefix(lines[2], "io.github.tadazly.mvp-agent.") {
					t.Fatalf("incorrect launch agent ownership or environment: %q", b)
				}
				target = "user/" + strconv.Itoa(os.Getuid()) + "/" + lines[2]
				err = exec.CommandContext(ctx, "/bin/launchctl", "print", target).Run()
				var missing *exec.ExitError
				if errors.As(err, &missing) && missing.ExitCode() == 113 {
					return
				}
				must(t, err)
				waitChange(ctx, nil, 50*time.Millisecond)
			}
			t.Fatal("launch agent did not run and unregister before the deadline")
		})
	}
}
