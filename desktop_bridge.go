package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// Opt-in executable alias. Never intercept an ordinary mvp-agent command.
func isDesktopBridge() bool {
	self, err := os.Executable()
	return err == nil && strings.TrimSuffix(strings.ToLower(filepath.Base(self)), ".exe") == "mvp-codex-desktop"
}

// Only change the default stdio transport. In particular, do not rewrite
// app-server subcommands, startup diagnostics, or an explicit listener.
func desktopServerArgs(args []string, socket string) ([]string, bool) {
	i := 0
	for i < len(args) {
		switch args[i] {
		case "-c", "--config", "--enable", "--disable":
			i += 2
		case "app-server":
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				return nil, false
			}
			out := append([]string{}, args[:i+1]...)
			for _, arg := range args[i+1:] {
				if arg == "--listen" || strings.HasPrefix(arg, "--listen=") || strings.HasPrefix(arg, "--startup-") || arg == "--print-startup-config" || arg == "--help" || arg == "-h" || arg == "--version" {
					return nil, false
				}
				if arg != "--stdio" {
					out = append(out, arg)
				}
			}
			return append(out, "--listen", "unix://"+socket), true
		default:
			return nil, false
		}
	}
	return nil, false
}

func desktopSocket() (string, error) {
	home := os.Getenv("CODEX_HOME")
	if home == "" {
		base, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		home = filepath.Join(base, ".codex")
	}
	socket := filepath.Join(home, "mvp-desktop", "owner.sock")
	if !filepath.IsAbs(socket) || strings.HasPrefix(filepath.ToSlash(socket), "//") || len(socket) > 103 {
		return "", errors.New("桌面套接字需要较短的本机绝对路径")
	}
	return socket, nil
}

func runDesktopBridge(args []string) int {
	cli := os.Getenv("MVP_AGENT_DESKTOP_CLI")
	automatic := cli == ""
	packaged := false
	if automatic {
		cli = packagedDesktopCLI()
		packaged = cli != ""
		if !packaged {
			// The desktop may also pass CODEX_CLI_PATH to an auxiliary
			// runtime. Do not expose another control socket in that case.
			cli = os.Getenv("CODEX_APP_RUNTIME_CLI_PATH")
			if cli == "" || strings.EqualFold(filepath.Base(cli), "mvp-codex-desktop.exe") {
				cli = filepath.Join(os.Getenv("LOCALAPPDATA"), "Programs", "OpenAI", "Codex", "bin", "codex.exe")
			}
		}
	}
	self, err := os.Executable()
	if err != nil || !filepath.IsAbs(cli) || strings.HasPrefix(filepath.ToSlash(cli), "//") || strings.EqualFold(cli, self) {
		fmt.Fprintln(os.Stderr, "请将 MVP_AGENT_DESKTOP_CLI 指向桌面应用原本使用的 Codex 可执行文件")
		return 1
	}
	real, err := os.Stat(cli)
	own, ownErr := os.Stat(self)
	if err != nil || ownErr != nil || os.SameFile(real, own) || !real.Mode().IsRegular() {
		fmt.Fprintln(os.Stderr, "原始 Codex 程序无效")
		return 1
	}
	// Restore the real CLI for descendants. No global or on-disk config changes.
	os.Unsetenv("CODEX_CLI_PATH")
	os.Unsetenv("MVP_AGENT_DESKTOP_CLI")
	os.Setenv("CODEX_APP_RUNTIME_CLI_PATH", cli)
	socket, sockErr := desktopSocket()
	serverArgs, bridge := desktopServerArgs(args, socket)
	if automatic {
		// A user-level CLI selection may be visible to other Codex profiles.
		// Only share the default local desktop. Custom homes opt in separately.
		home, err := os.UserHomeDir()
		bridge = bridge && packaged && err == nil && strings.EqualFold(socket, filepath.Join(home, ".codex", "mvp-desktop", "owner.sock"))
	}
	if bridge && sockErr != nil {
		fmt.Fprintln(os.Stderr, "MVP desktop:", sockErr)
		return 1
	}
	if !bridge {
		cmd := exec.Command(cli, args...)
		cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			var exit *exec.ExitError
			if errors.As(err, &exit) {
				return exit.ExitCode()
			}
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	var service *desktopService
	if automatic {
		service = configuredDesktopService(filepath.Dir(self))
	}
	if err := serveDesktop(cli, serverArgs, socket, os.Stdin, os.Stdout, service); err != nil {
		fmt.Fprintln(os.Stderr, "MVP desktop:", err)
		return 1
	}
	return 0
}

// An optional companion config belongs to the local installer, never to
// the project, a paired client or the chat. Pin grants to one dispatcher.
type desktopService struct {
	Home       string `json:"agentHome"`
	Dispatcher string `json:"dispatcherThreadId"`
	Restore    bool   `json:"restoreDispatcher,omitempty"`
	binary     string
}

func configuredDesktopService(dir string) *desktopService {
	var cfg desktopService
	if readJSON(filepath.Join(dir, "mvp-desktop.json"), &cfg) != nil ||
		!validID(cfg.Dispatcher) || !filepath.IsAbs(cfg.Home) || strings.HasPrefix(filepath.ToSlash(cfg.Home), "//") {
		return nil
	}
	cfg.binary = filepath.Join(dir, "mvp-agent.exe")
	if st, err := os.Stat(filepath.Join(cfg.Home, "state.json")); err != nil || !st.Mode().IsRegular() {
		return nil
	}
	return &cfg
}

func (s *desktopService) start() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	if _, err := findNode(ctx, s.Home); err != nil {
		if err := launchService(ctx, s.binary, []string{"serve"}, s.Home); err != nil {
			fmt.Fprintln(os.Stderr, "MVP desktop: 后台启动失败", err)
		}
	}
	cancel()
	if s.Restore {
		s.restoreDispatcher()
	}
}

// Only restore the explicitly pinned idle dispatcher. Never consume a native
// queue on startup, create a turn, or supply permission overrides.
func (s *desktopService) stillBound() bool {
	var state struct{ Host hostConfig }
	return readJSON(filepath.Join(s.Home, "state.json"), &state) == nil &&
		state.Host.Enabled && state.Host.Dispatcher == s.Dispatcher
}

func (s *desktopService) restoreDispatcher() {
	if !s.stillBound() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	owner := &codexClient{proxy: true}
	defer owner.close()
	resumed := s.resumeEmptyDispatcher(ctx, owner)
	cancel()
	if !resumed {
		return
	}
	// The runtime unloads unattended chats when their last subscriber
	// leaves. Keep this read-only connection until shutdown or unbinding.
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-owner.current.done:
			return
		case <-tick.C:
			if !s.stillBound() {
				return
			}
		}
	}
}

func (s *desktopService) resumeEmptyDispatcher(ctx context.Context, owner *codexClient) bool {
	t, err := owner.info(ctx, s.Dispatcher)
	if err != nil || t.Status.Type != "notLoaded" || t.Path == "" ||
		strings.Contains(filepath.ToSlash(t.Path), "/archived_sessions/") {
		return false
	}
	var queue struct{ Data []json.RawMessage }
	if err := owner.call(ctx, "thread/queue/list", fields{"threadId": t.ID, "limit": 1}, &queue); err != nil || queue.Data == nil || len(queue.Data) != 0 {
		return false
	}
	if err := owner.call(ctx, "thread/resume", fields{"threadId": t.ID, "excludeTurns": true}, nil); err != nil {
		fmt.Fprintln(os.Stderr, "MVP desktop: 主调度未能自动载入，请在桌面打开原聊天")
		return false
	}
	return true
}

func serveDesktop(cli string, args []string, socket string, in io.Reader, out io.Writer, service *desktopService) error {
	// Serialize bridge startups for one profile before any input is read.
	lock, err := lockNode(filepath.Join(filepath.Dir(filepath.Dir(socket)), "mvp-desktop.lock"))
	if err != nil {
		return fmt.Errorf("无法独占此桌面配置：%w", err)
	}
	defer lock.Close()
	// Do not attach the desktop to a previously running or unrelated listener.
	if c, err := net.DialTimeout("unix", socket, 500*time.Millisecond); err == nil {
		c.Close()
		return errors.New("桌面套接字已在使用，不能重复启动")
	}
	cmd := exec.Command(cli, args...)
	os.Setenv("MVP_AGENT_CODEX_SOCKET", socket)
	if os.Getenv("MVP_AGENT_CODEX") == "" {
		os.Setenv("MVP_AGENT_CODEX", cli)
	}
	if service != nil {
		os.Setenv("MVP_AGENT_HOME", service.Home)
		os.Setenv(inheritFromEnv, service.Dispatcher)
	}
	cmd.Stderr = os.Stderr
	background(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	defer func() {
		if cmd.Process.Kill() == nil {
			<-exit
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var conn *websocket.Conn
	for {
		var err error
		conn, err = dialCodexSocket(ctx, socket)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("无法连接桌面运行时：%w", err)
		case err := <-exit:
			return fmt.Errorf("Codex 未能启动桌面运行时：%v", err)
		case <-time.After(75 * time.Millisecond):
		}
	}
	defer conn.Close()
	if service != nil {
		go service.start()
	}
	err = relayDesktop(conn, in, out)
	_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	return err
}

// Preserve JSON-RPC messages in both directions, including approvals. Never
// log payloads, acknowledge requests, or reconnect and replay an uncertain RPC.
func relayDesktop(conn *websocket.Conn, in io.Reader, out io.Writer) error {
	done := make(chan error, 2)
	go func() {
		rd := bufio.NewReader(in)
		for {
			line, err := rd.ReadBytes('\n')
			if msg := bytes.TrimSpace(line); len(msg) > 0 {
				if e := conn.WriteMessage(websocket.TextMessage, msg); e != nil {
					done <- e
					return
				}
			}
			if err != nil {
				done <- err
				return
			}
		}
	}()
	go func() {
		for {
			typ, data, err := conn.ReadMessage()
			if err != nil {
				done <- err
				return
			}
			if typ != websocket.TextMessage {
				done <- errors.New("不支持的桌面帧")
				return
			}
			if _, err = out.Write(append(data, '\n')); err != nil {
				done <- err
				return
			}
		}
	}()
	err := <-done
	if errors.Is(err, io.EOF) || websocket.IsCloseError(err, websocket.CloseNormalClosure) {
		return nil
	}
	return err
}
