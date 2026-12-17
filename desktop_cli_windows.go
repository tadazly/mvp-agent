package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"
)

// Resolve the CLI from the desktop's own Store package on each launch. Never
// search PATH or execute a sibling of an arbitrary process in automatic mode.
func packagedDesktopCLI() string {
	const queryLimitedInformation = 0x1000
	h, err := syscall.OpenProcess(queryLimitedInformation, false, uint32(os.Getppid()))
	if err != nil {
		return ""
	}
	defer syscall.CloseHandle(h)
	buf := make([]uint16, 32768)
	n := uint32(len(buf))
	query := syscall.NewLazyDLL("kernel32.dll").NewProc("QueryFullProcessImageNameW")
	ok, _, _ := query.Call(uintptr(h), 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(unsafe.Pointer(&n)))
	if ok == 0 {
		return ""
	}
	return desktopPackageSibling(syscall.UTF16ToString(buf[:n]), os.Getenv("ProgramFiles"))
}

func desktopPackageSibling(parent, programFiles string) string {
	if !filepath.IsAbs(programFiles) || !filepath.IsAbs(parent) {
		return ""
	}
	app := filepath.Dir(parent)
	pkg := filepath.Dir(app)
	name := strings.ToLower(filepath.Base(parent))
	if (name != "chatgpt.exe" && name != "codex.exe") ||
		!strings.EqualFold(filepath.Base(app), "app") ||
		!strings.EqualFold(filepath.Dir(pkg), filepath.Join(programFiles, "WindowsApps")) ||
		!strings.HasPrefix(strings.ToLower(filepath.Base(pkg)), "openai.codex_") ||
		!strings.HasSuffix(strings.ToLower(filepath.Base(pkg)), "__2p2nqsd0c76g0") {
		return ""
	}
	return filepath.Join(app, "resources", "codex.exe")
}
