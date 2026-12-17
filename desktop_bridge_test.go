package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestRestoreDesktopDoesNotSubmitWork(t *testing.T) {
	s := desktopService{Dispatcher: uuid()}
	for _, scenario := range []string{"empty", "queued", "unknown", "active", "archived"} {
		resumed := false
		c := codexClient{current: queueWire(t, func(m string, a fields) fields {
			if a["threadId"] != s.Dispatcher {
				t.Error(a)
			}
			switch m {
			case "thread/read":
				path, status := "/test/sessions/a.jsonl", "notLoaded"
				if scenario == "active" {
					status = "active"
				}
				if scenario == "archived" {
					path = "/test/archived_sessions/a.jsonl"
				}
				return fields{"thread": fields{"id": s.Dispatcher, "path": path, "status": fields{"type": status}}}
			case "thread/queue/list":
				if scenario == "queued" {
					return fields{"data": []fields{{"id": uuid()}}}
				}
				if scenario == "unknown" {
					return fields{}
				}
				return fields{"data": []fields{}}
			case "thread/resume":
				if a["excludeTurns"] != true || len(a) != 2 {
					t.Error("overrides", a)
				}
				resumed = true
			default:
				t.Error("unexpected method", m)
			}
			return fields{}
		})}
		s.resumeEmptyDispatcher(context.Background(), &c)
		if resumed != (scenario == "empty") {
			t.Errorf("unexpected resume: %s", scenario)
		}
	}
}

func TestPinnedDesktopService(t *testing.T) {
	dir := t.TempDir()
	cfg := desktopService{Home: t.TempDir(), Dispatcher: uuid()}
	write := func() {
		b, err := json.Marshal(cfg)
		must(t, err)
		must(t, os.WriteFile(filepath.Join(dir, "mvp-desktop.json"), b, 0600))
	}
	write()
	if configuredDesktopService(dir) != nil {
		t.Fatal("uninitialized home")
	}
	must(t, os.WriteFile(filepath.Join(cfg.Home, "state.json"), []byte("{}"), 0600))
	got := configuredDesktopService(dir)
	if got == nil || got.Dispatcher != cfg.Dispatcher || got.Home != cfg.Home || got.binary != filepath.Join(dir, "mvp-agent.exe") {
		t.Fatal(got)
	}
	cfg.Dispatcher = "*"
	write()
	if configuredDesktopService(dir) != nil {
		t.Fatal("must pin a single dispatcher")
	}
}

func TestDesktopServerArguments(t *testing.T) {
	base := []string{"-c", "features.code_mode_host=true", "app-server", "--analytics-default-enabled", "--plugin-mcp-launch-cwd", "plugin", "tool", "local dir"}
	original := slices.Clone(base)
	args, ok := desktopServerArgs(append(slices.Clone(base), "--stdio"), "private.sock")
	if !ok || !slices.Equal(args, append(original, "--listen", "unix://private.sock")) {
		t.Fatal(args)
	}
	for _, argv := range [][]string{
		{"--version"}, {"exec", "app-server"}, {"app-server", "proxy"}, {"app-server", "daemon", "start"},
		{"app-server", "--listen", "unix://"}, {"app-server", "--listen=stdio://"},
		{"app-server", "--startup-oauth"}, {"app-server", "--help"}, {"-c", "app-server"},
	} {
		if _, ok := desktopServerArgs(argv, "private.sock"); ok {
			t.Fatalf("unexpected interception of %v", argv)
		}
	}
}

func TestDesktopProfileSocket(t *testing.T) {
	home, err := os.UserHomeDir()
	must(t, err)
	home = filepath.VolumeName(home) + string(os.PathSeparator)
	t.Setenv("CODEX_HOME", home)
	if p, err := desktopSocket(); err != nil || p != filepath.Join(home, "mvp-desktop", "owner.sock") {
		t.Fatal(p, err)
	}
	for _, name := range []string{"relative", filepath.Join(home, strings.Repeat("a", 112))} {
		t.Setenv("CODEX_HOME", name)
		if _, err := desktopSocket(); err == nil {
			t.Fatal("unsafe profile accepted")
		}
	}
}

func TestDesktopRelayIsTransparent(t *testing.T) {
	accepted := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		peer, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		accepted <- peer
	}))
	defer server.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	must(t, err)
	defer conn.Close()
	peer := <-accepted
	defer peer.Close()
	input, ui := io.Pipe()
	output, writer := io.Pipe()
	defer input.Close()
	defer writer.Close()
	defer output.Close()
	done := make(chan error, 1)
	go func() { done <- relayDesktop(conn, input, writer) }()
	request := `{"id":31,"method":"item/commandExecution/requestApproval","params":{}}`
	must(t, peer.WriteMessage(websocket.TextMessage, []byte(request)))
	read := make(chan string, 1)
	go func() { line, _ := bufio.NewReader(output).ReadString('\n'); read <- line }()
	select {
	case msg := <-read:
		if msg != request+"\n" {
			t.Fatal("approval did not reach the UI")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing approval")
	}
	reply := `{"id":31,"result":{"decision":"decline"}}`
	data := `{"method":"test","params":"` + strings.Repeat("文", 45000) + `"}`
	go func() { _, _ = io.WriteString(ui, reply+"\r\n\n"+data+"\n"); ui.Close() }()
	must(t, peer.SetReadDeadline(time.Now().Add(3*time.Second)))
	for _, want := range []string{reply, data} {
		typ, raw, err := peer.ReadMessage()
		must(t, err)
		if typ != websocket.TextMessage || string(raw) != want {
			t.Fatal("response changed")
		}
	}
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("relay did not terminate on EOF")
	}
}
