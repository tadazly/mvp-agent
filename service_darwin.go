package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"text/template"
	"time"
)

// A detached child of a short-lived SSH/MCP process can lose local network
// access when its parent exits. LaunchOnlyOnce unregisters the job on exit,
// including a crash. Concurrent starts are arbitrated by runNode's profile lock.
var launchAgentPlist = template.Must(template.New("launch-agent").Parse(`<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>{{.Label | html}}</string>
<key>LimitLoadToSessionType</key><string>Background</string>
<key>ProgramArguments</key><array>{{range .Args}}<string>{{. | html}}</string>{{end}}</array>
<key>WorkingDirectory</key><string>{{.Dir | html}}</string>
<key>EnvironmentVariables</key><dict>{{range $k, $v := .Env}}<key>{{$k | html}}</key><string>{{$v | html}}</string>{{end}}</dict>
<key>RunAtLoad</key><true/>
<key>LaunchOnlyOnce</key><true/>
</dict></plist>
`))

// A newly registered user agent may receive EHOSTUNREACH on its first LAN
// socket while macOS resolves local-network access. Retry only the dial:
// no TLS handshake, pairing proof, submission or other request is replayed.
func peerDial(d *net.Dialer) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		// Pair discovery has a ten-second HTTP deadline. Leave time for TLS
		// after the user agent acquires local network access on a cold start.
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		deadline, _ := ctx.Deadline()
		for delay := 200 * time.Millisecond; ; delay = min(2*delay, time.Second) {
			conn, err := d.DialContext(ctx, network, address)
			if !errors.Is(err, syscall.EHOSTUNREACH) || time.Until(deadline) <= delay {
				return conn, err
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}
	}
}

func launchService(ctx context.Context, bin string, argv []string, dir string) error {
	job := struct {
		Label, Dir string
		Args       []string
		Env        map[string]string
	}{
		Label: "io.github.tadazly.mvp-agent." + uuid(),
		Dir:   dir,
		Args:  append([]string{bin}, argv...),
		Env:   map[string]string{"MVP_AGENT_HOME": dir},
	}
	// launchd supplies its ordinary per-user environment. Forward the caller's
	// CLI locations and configuration when a desktop or SSH login overrides them.
	for _, name := range []string{
		"HOME", "PATH", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE",
		"CODEX_HOME", "MVP_AGENT_CODEX", "MVP_AGENT_CODEX_SOCKET", inheritFromEnv, "SSH_AUTH_SOCK",
		"SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
		"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy",
	} {
		if v, ok := os.LookupEnv(name); ok {
			job.Env[name] = v
		}
	}
	f, err := os.CreateTemp(dir, ".launch-*.plist")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = launchAgentPlist.Execute(f, job)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	domain := "user/" + strconv.Itoa(os.Getuid())
	out, err := exec.CommandContext(ctx, "/bin/launchctl", "bootstrap", domain, f.Name()).CombinedOutput()
	if err != nil {
		return fmt.Errorf("注册当前用户的 MVP Agent 后台失败: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}
