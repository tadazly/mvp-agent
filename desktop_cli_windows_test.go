package main

import (
	"path/filepath"
	"testing"
)

func TestPackagedDesktopCLI(t *testing.T) {
	root := `C:\Program Files`
	app := filepath.Join(root, "WindowsApps", "OpenAI.Codex_1.2.3.4_x64__2p2nqsd0c76g0", "app")
	for _, exe := range []string{"ChatGPT.exe", "Codex.exe"} {
		if got := desktopPackageSibling(filepath.Join(app, exe), root); got != filepath.Join(app, "resources", "codex.exe") {
			t.Fatal(got)
		}
	}
	for _, exe := range []string{filepath.Join(app, "helper.exe"), `C:\Temp\app\ChatGPT.exe`, filepath.Join(root, "WindowsApps", "OpenAI.Codex_1__unknown", "app", "ChatGPT.exe")} {
		if desktopPackageSibling(exe, root) != "" {
			t.Fatal(exe)
		}
	}
}
