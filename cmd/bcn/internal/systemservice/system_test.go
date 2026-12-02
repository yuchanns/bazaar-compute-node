//go:build system

package systemservice

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func eventually(check func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return true
		}
		time.Sleep(time.Second)
	}
	return check()
}

func findRunningNodePID(root string) (int, bool) {
	rows := map[int]int{}
	if runtime.GOOS == "windows" {
		script := strings.Join([]string{
			"[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)",
			fmt.Sprintf("$root = %s.ToLowerInvariant()", powershellLiteral(root)),
			fmt.Sprintf("$name = %s", powershellLiteral(runningWindowsName)),
			`Get-CimInstance Win32_Process | Where-Object { $_.ProcessId -ne $PID -and $_.CommandLine -and $_.CommandLine.ToLowerInvariant().Contains($root) -and $_.CommandLine.ToLowerInvariant().Contains($name) } | ForEach-Object { "$($_.ProcessId) $($_.ParentProcessId)" }`,
		}, "\n")
		out, err := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script).Output()
		if err != nil {
			return 0, false
		}
		for _, line := range strings.Split(string(out), "\n") {
			if f := strings.Fields(line); len(f) >= 2 {
				pid, err1 := strconv.Atoi(f[0])
				ppid, err2 := strconv.Atoi(f[1])
				if err1 == nil && err2 == nil {
					rows[pid] = ppid
				}
			}
		}
	} else {
		out, err := exec.Command("ps", "-axo", "pid=,ppid=,args=").Output()
		if err != nil {
			return 0, false
		}
		for _, line := range strings.Split(string(out), "\n") {
			f := strings.Fields(line)
			if len(f) < 3 {
				continue
			}
			pid, err1 := strconv.Atoi(f[0])
			ppid, err2 := strconv.Atoi(f[1])
			if err1 == nil && err2 == nil && strings.Contains(line, root) && strings.Contains(line, runningUnixName) {
				rows[pid] = ppid
			}
		}
	}
	var tops []int
	for pid, ppid := range rows {
		if _, ok := rows[ppid]; !ok {
			tops = append(tops, pid)
		}
	}
	if len(tops) != 1 {
		return 0, false
	}
	return tops[0], true
}

func TestInstalledCommandsDriveNativeService(t *testing.T) {
	if os.Getenv("BCN_SYSTEM_SERVICE_RUNNER") != "isolated" {
		t.Fatal("set BCN_SYSTEM_SERVICE_RUNNER=isolated on an isolated runner to run system service tests")
	}

	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	rawRoot, err := os.MkdirTemp(base, "bcn-")
	if err != nil {
		t.Fatal(err)
	}
	root, err := cleanResolvedPath(rawRoot)
	if err != nil {
		t.Fatal(err)
	}

	home := filepath.Join(root, "${T} %Q '夜班'")
	binaries := filepath.Join(root, "bin ${T} %Q")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(binaries, 0o755); err != nil {
		t.Fatal(err)
	}
	bcnExe := filepath.Join(binaries, "bcn")
	if runtime.GOOS == "windows" {
		bcnExe += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", bcnExe, "../..").CombinedOutput(); err != nil {
		t.Fatalf("go build bcn: %v\n%s", err, string(out))
	}
	// Mark the installed executable read-only to verify supervisor refresh handles read-only installs.
	_ = os.Chmod(bcnExe, 0o555)
	t.Cleanup(func() {
		_ = os.Chmod(bcnExe, 0o700)
		_ = os.RemoveAll(root)
	})

	var env []string
	pathVal := ""
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		u := strings.ToUpper(k)
		if strings.HasPrefix(u, "BCN_") || strings.HasPrefix(u, "BCC_") {
			continue
		}
		if u == "PATH" {
			pathVal = v
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "BCN_HOME="+home, "PATH="+binaries+string(os.PathListSeparator)+pathVal)

	logs := func() string {
		if runtime.GOOS == "linux" {
			cmd := exec.Command("journalctl", "--user", "--unit", SystemdUnitName, "--no-pager")
			cmd.Env = env
			out, _ := cmd.CombinedOutput()
			return string(out)
		}
		data, _ := os.ReadFile(filepath.Join(home, "system-service.log"))
		return string(data)
	}
	run := func(args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, bcnExe, args...)
		cmd.Env = env
		var out, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("bcn %v: %v\nstdout:\n%s\nstderr:\n%s\nlogs:\n%s", args, err, out.String(), stderr.String(), logs())
		}
		return out.String()
	}
	t.Cleanup(func() {
		for _, a := range []string{"stop", "uninstall"} {
			cmd := exec.Command(bcnExe, "system-service", a)
			cmd.Env = env
			_ = cmd.Run()
		}
	})

	var managed []string
	switch runtime.GOOS {
	case "linux":
		cfg := os.Getenv("XDG_CONFIG_HOME")
		if cfg == "" {
			u, _ := os.UserHomeDir()
			cfg = filepath.Join(u, ".config")
		}
		managed = []string{filepath.Join(home, supervisorScriptName), filepath.Join(cfg, "systemd", "user", SystemdUnitName)}
	case "darwin":
		u, _ := os.UserHomeDir()
		agents := filepath.Join(u, "Library", "LaunchAgents")
		managed = []string{filepath.Join(home, supervisorScriptName), filepath.Join(agents, LaunchdLabel+".plist"), filepath.Join(agents, "bcn-run.sh")}
	case "windows":
		managed = []string{filepath.Join(home, "bcn-system-service.xml"), filepath.Join(home, "bcn-system-service.ps1"), filepath.Join(home, "bcn-system-service.vbs")}
	}

	if out := run("system-service", "install"); !strings.Contains(out, "system service installed") {
		t.Fatalf("install = %q", out)
	}
	for _, f := range managed {
		if _, err := os.Stat(f); err != nil {
			t.Fatalf("missing managed file %s: %v", f, err)
		}
	}
	if out := run("system-service", "start"); !strings.Contains(out, "health=ready") {
		t.Fatalf("start = %q", out)
	}
	status := run("system-service", "status")
	for _, want := range []string{"installed=yes", "enabled=yes", "active=yes", "health=ready"} {
		if !strings.Contains(status, want) {
			t.Fatalf("status %q missing %q", status, want)
		}
	}

	// Killing bcn.running lets the supervisor start a fresh copy that becomes ready.
	first, ok := findRunningNodePID(root)
	if !ok {
		t.Fatalf("running bcn process not found\n%s", logs())
	}
	if runtime.GOOS == "windows" {
		if out, err := exec.Command("taskkill", "/PID", strconv.Itoa(first), "/T", "/F").CombinedOutput(); err != nil {
			t.Fatalf("taskkill: %v\n%s", err, string(out))
		}
	} else if proc, err := os.FindProcess(first); err != nil || proc.Kill() != nil {
		t.Fatalf("kill %d failed: %v", first, err)
	}
	if !eventually(func() bool { pid, ok := findRunningNodePID(root); return ok && pid != first }, 60*time.Second) ||
		!eventually(func() bool { return strings.Contains(run("system-service", "status"), "health=ready") }, 120*time.Second) {
		t.Fatalf("supervisor did not recover killed process %d\n%s", first, logs())
	}

	if out := run("system-service", "restart"); !strings.Contains(out, "health=ready") {
		t.Fatalf("restart = %q", out)
	}

	// IPC system-service.restart recycles the process for Task 14 self-upgrade.
	beforeIPC, ok := findRunningNodePID(root)
	if !ok {
		t.Fatalf("running bcn process not found before IPC restart\n%s", logs())
	}
	callCtx, cancelCall := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCall()
	if _, err := ipc.Call(callCtx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "restart"}); err != nil {
		t.Fatalf("IPC restart: %v\n%s", err, logs())
	}
	if !eventually(func() bool { pid, ok := findRunningNodePID(root); return ok && pid != beforeIPC }, 60*time.Second) ||
		!eventually(func() bool { return strings.Contains(run("system-service", "status"), "health=ready") }, 120*time.Second) {
		t.Fatalf("supervisor did not restart after IPC restart\n%s", logs())
	}

	run("system-service", "stop")
	if out := run("system-service", "status"); !strings.Contains(out, "active=no") || !strings.Contains(out, "health=unreachable") {
		t.Fatalf("status after stop = %q", out)
	}

	run("system-service", "uninstall")
	for _, f := range append(managed, runningCopyPath(home)) {
		if _, err := os.Stat(f); !os.IsNotExist(err) {
			t.Fatalf("file remains after uninstall: %s", f)
		}
	}
	if out := run("system-service", "status"); !strings.Contains(out, "installed=no") {
		t.Fatalf("status after uninstall = %q", out)
	}
}
