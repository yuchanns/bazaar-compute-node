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

type systemNode struct {
	t       *testing.T
	root    string
	home    string
	bcnExe  string
	environ []string
}

func (n *systemNode) run(args ...string) string {
	n.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, n.bcnExe, args...)
	cmd.Env = n.environ
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		n.t.Fatalf("bcn %v failed: %v\nstdout:\n%s\nstderr:\n%s\nlogs:\n%s",
			args, err, stdout.String(), stderr.String(), n.logs())
	}
	return stdout.String()
}

func (n *systemNode) logs() string {
	var parts []string
	if runtime.GOOS == "linux" {
		cmd := exec.Command("journalctl", "--user", "--unit", SystemdUnitName, "--no-pager")
		cmd.Env = n.environ
		out, _ := cmd.CombinedOutput()
		parts = append(parts, string(out))
	} else {
		logPath := filepath.Join(n.home, "system-service.log")
		if data, err := os.ReadFile(logPath); err == nil {
			parts = append(parts, string(data))
		}
	}
	return strings.Join(parts, "\n")
}

func (n *systemNode) managedFiles() []string {
	switch runtime.GOOS {
	case "linux":
		configHome := os.Getenv("XDG_CONFIG_HOME")
		if configHome == "" {
			home, _ := os.UserHomeDir()
			configHome = filepath.Join(home, ".config")
		}
		return []string{
			filepath.Join(n.home, supervisorScriptName),
			filepath.Join(configHome, "systemd", "user", SystemdUnitName),
		}
	case "darwin":
		home, _ := os.UserHomeDir()
		agents := filepath.Join(home, "Library", "LaunchAgents")
		return []string{
			filepath.Join(n.home, supervisorScriptName),
			filepath.Join(agents, LaunchdLabel+".plist"),
			filepath.Join(agents, "bcn-run.sh"),
		}
	case "windows":
		return []string{
			filepath.Join(n.home, "bcn-system-service.xml"),
			filepath.Join(n.home, "bcn-system-service.ps1"),
			filepath.Join(n.home, "bcn-system-service.vbs"),
		}
	default:
		return nil
	}
}

func (n *systemNode) nodeProcess() (int, bool) {
	name := runningUnixName
	if runtime.GOOS == "windows" {
		name = runningWindowsName
	}
	rows := map[int]int{}
	if runtime.GOOS == "windows" {
		script := strings.Join([]string{
			"[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)",
			fmt.Sprintf("$root = %s.ToLowerInvariant()", powershellLiteral(n.root)),
			fmt.Sprintf("$name = %s", powershellLiteral(name)),
			"Get-CimInstance Win32_Process | Where-Object {",
			"    $_.ProcessId -ne $PID -and $_.CommandLine -and",
			"    $_.CommandLine.ToLowerInvariant().Contains($root) -and",
			"    $_.CommandLine.ToLowerInvariant().Contains($name)",
			`} | ForEach-Object { "$($_.ProcessId) $($_.ParentProcessId)" }`,
		}, "\n")
		out, err := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script).Output()
		if err != nil {
			return 0, false
		}
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				pid, err1 := strconv.Atoi(fields[0])
				ppid, err2 := strconv.Atoi(fields[1])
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
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			fields := strings.SplitN(line, " ", 2)
			if len(fields) < 2 {
				continue
			}
			pid, err := strconv.Atoi(strings.TrimSpace(fields[0]))
			if err != nil {
				continue
			}
			rest := strings.TrimSpace(fields[1])
			fields2 := strings.SplitN(rest, " ", 2)
			if len(fields2) < 2 {
				continue
			}
			ppid, err := strconv.Atoi(strings.TrimSpace(fields2[0]))
			if err != nil {
				continue
			}
			args := fields2[1]
			if strings.Contains(args, n.root) && strings.Contains(args, name) {
				rows[pid] = ppid
			}
		}
	}
	var tops []int
	for pid, ppid := range rows {
		if _, parentTracked := rows[ppid]; !parentTracked {
			tops = append(tops, pid)
		}
	}
	if len(tops) != 1 {
		return 0, false
	}
	return tops[0], true
}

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

func TestInstalledCommandsDriveNativeService(t *testing.T) {
	if os.Getenv("BCN_SYSTEM_SERVICE_RUNNER") != "isolated" {
		t.Fatal("system tests drive this machine's service manager; run them on an isolated runner that sets BCN_SYSTEM_SERVICE_RUNNER=isolated")
	}

	// Keep the temp root short under /tmp on Unix so macOS sun_path stays well under 104 bytes.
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
	t.Cleanup(func() { _ = os.RemoveAll(root) })

	home := filepath.Join(root, "${T} %Q '夜班'")
	binaries := filepath.Join(root, "bin ${T} %Q")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(binaries, 0o755); err != nil {
		t.Fatal(err)
	}
	exeName := "bcn"
	if runtime.GOOS == "windows" {
		exeName = "bcn.exe"
	}
	bcnExe := filepath.Join(binaries, exeName)

	build := exec.Command("go", "build", "-o", bcnExe, "../..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build bcn failed: %v\n%s", err, string(out))
	}

	var env []string
	pathVal := ""
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(k)
		if strings.HasPrefix(upper, "BCN_") || strings.HasPrefix(upper, "BCC_") {
			continue
		}
		if upper == "PATH" {
			pathVal = v
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		"BCN_HOME="+home,
		"PATH="+binaries+string(os.PathListSeparator)+pathVal,
	)

	node := &systemNode{
		t:       t,
		root:    root,
		home:    home,
		bcnExe:  bcnExe,
		environ: env,
	}
	t.Cleanup(func() {
		for _, action := range []string{"stop", "uninstall"} {
			cmd := exec.Command(bcnExe, "system-service", action)
			cmd.Env = env
			_ = cmd.Run()
		}
	})

	// 1. Install registers the service and writes every managed file.
	installOut := node.run("system-service", "install")
	if !strings.Contains(installOut, "system service installed") {
		t.Fatalf("unexpected install output: %q", installOut)
	}
	for _, f := range node.managedFiles() {
		if info, err := os.Stat(f); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("managed file missing after install: %s (err=%v)", f, err)
		}
	}

	// 2. Start brings the node up and reports health=ready.
	startOut := node.run("system-service", "start")
	if !strings.Contains(startOut, "health=ready") {
		t.Fatalf("unexpected start output: %q", startOut)
	}

	// 3. Status reports installed, enabled, active, and ready.
	statusOut := node.run("system-service", "status")
	for _, want := range []string{"installed=yes", "enabled=yes", "active=yes", "health=ready"} {
		if !strings.Contains(statusOut, want) {
			t.Fatalf("status %q missing %q", statusOut, want)
		}
	}

	// 4. Killing bcn.running lets the supervisor launch a fresh copy that becomes ready.
	first, ok := node.nodeProcess()
	if !ok {
		t.Fatalf("could not find running bcn process\nlogs:\n%s", node.logs())
	}
	if runtime.GOOS == "windows" {
		if out, err := exec.Command("taskkill", "/PID", strconv.Itoa(first), "/T", "/F").CombinedOutput(); err != nil {
			t.Fatalf("taskkill failed: %v\n%s", err, string(out))
		}
	} else {
		proc, err := os.FindProcess(first)
		if err != nil {
			t.Fatal(err)
		}
		if err := proc.Kill(); err != nil {
			t.Fatal(err)
		}
	}
	if !eventually(func() bool {
		pid, ok := node.nodeProcess()
		return ok && pid != first
	}, 60*time.Second) {
		t.Fatalf("supervisor did not restart killed process %d\nlogs:\n%s", first, node.logs())
	}
	if !eventually(func() bool {
		return strings.Contains(node.run("system-service", "status"), "health=ready")
	}, 120*time.Second) {
		t.Fatalf("restarted node did not become ready\nlogs:\n%s", node.logs())
	}

	// 5. Explicit restart brings the node back ready.
	restartOut := node.run("system-service", "restart")
	if !strings.Contains(restartOut, "health=ready") {
		t.Fatalf("unexpected restart output: %q", restartOut)
	}

	// 6. Calling system-service.restart over IPC (as bcc node upgrade does) recycles the process.
	beforeIPC, ok := node.nodeProcess()
	if !ok {
		t.Fatalf("could not find running bcn process before IPC restart\nlogs:\n%s", node.logs())
	}
	callCtx, cancelCall := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCall()
	if _, err := ipc.Call(callCtx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "restart"}); err != nil {
		t.Fatalf("IPC system-service.restart failed: %v\nlogs:\n%s", err, node.logs())
	}
	if !eventually(func() bool {
		pid, ok := node.nodeProcess()
		return ok && pid != beforeIPC
	}, 60*time.Second) {
		t.Fatalf("supervisor did not restart after IPC system-service.restart (pid %d)\nlogs:\n%s", beforeIPC, node.logs())
	}
	if !eventually(func() bool {
		return strings.Contains(node.run("system-service", "status"), "health=ready")
	}, 120*time.Second) {
		t.Fatalf("node did not become ready after IPC restart\nlogs:\n%s", node.logs())
	}

	// 7. Stop leaves the service inactive and unreachable.
	node.run("system-service", "stop")
	stoppedOut := node.run("system-service", "status")
	if !strings.Contains(stoppedOut, "active=no") || !strings.Contains(stoppedOut, "health=unreachable") {
		t.Fatalf("unexpected status after stop: %q", stoppedOut)
	}

	// 8. Uninstall removes the service, every managed file, and bcn.running.
	node.run("system-service", "uninstall")
	for _, f := range node.managedFiles() {
		if _, err := os.Stat(f); !os.IsNotExist(err) {
			t.Fatalf("managed file still exists after uninstall: %s", f)
		}
	}
	if _, err := os.Stat(runningCopyPath(home)); !os.IsNotExist(err) {
		t.Fatalf("running copy still exists after uninstall: %s", runningCopyPath(home))
	}
	finalStatus := node.run("system-service", "status")
	if !strings.Contains(finalStatus, "installed=no") {
		t.Fatalf("unexpected status after uninstall: %q", finalStatus)
	}
}
