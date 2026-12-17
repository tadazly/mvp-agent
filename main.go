package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

func install() error {
	cp, err := codexBinary()
	if err != nil {
		return err
	}
	for _, argv := range [][]string{{"plugin", "marketplace", "add", "tadazly/s-plugins"}, {"plugin", "add", "mvp-agent@s-plugins"}} {
		cmd := exec.Command(cp, argv...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			return err
		}
	}
	return nil
}

const usage = `mvp-agent install | mcp | serve | service status | service stop | version
mvp-agent <host|hosts|pair|send|status|history|work|watch> [--thread UUID] [--json JSON | --stdin]
从 Codex 中使用插件时自动识别当前聊天。CLI 的 --thread 默认取 CODEX_THREAD_ID。
`

func run(argv []string) error {
	if len(argv) == 0 || argv[0] == "help" || argv[0] == "--help" {
		fmt.Print(usage)
		return nil
	}
	dir, err := homeDir()
	if err != nil {
		return err
	}
	switch argv[0] {
	case "version", "--version":
		fmt.Println(version)
		return nil
	case "install":
		return install()
	case "serve":
		return runNode(dir)
	case "mcp":
		return mcp(dir, os.Stdin, os.Stdout)
	case "service":
		if len(argv) != 2 {
			return errors.New(usage)
		}
		switch argv[1] {
		case "status":
			info, err := serviceInfo(dir)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(info)
		case "stop":
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			return stopNode(ctx, dir)
		}
		return errors.New(usage)
	}
	found := false
	for _, op := range operations {
		if op.Name == argv[0] {
			found = true
			break
		}
	}
	if !found {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet(argv[0], flag.ContinueOnError)
	thread := flags.String("thread", os.Getenv("CODEX_THREAD_ID"), "Codex thread UUID")
	raw := flags.String("json", "{}", "参数 JSON")
	stdin := flags.Bool("stdin", false, "从 stdin 读取参数 JSON")
	if err = flags.Parse(argv[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || !validID(*thread) {
		return errors.New(usage)
	}
	var r io.Reader = strings.NewReader(*raw)
	if *stdin {
		b, err := io.ReadAll(io.LimitReader(os.Stdin, 192<<10))
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	var a args
	if err = decodeOne(r, &a); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), a.callTimeout())
	defer cancel()
	result, err := callNode(ctx, dir, argv[0], *thread, a)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
func main() {
	if isDesktopBridge() {
		os.Exit(runDesktopBridge(os.Args[1:]))
	}
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
