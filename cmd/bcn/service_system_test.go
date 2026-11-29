//go:build system

package main

import (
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

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/service"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

// TestNativeSystemServiceLifecycle drives the real OS service manager (systemd --user on Linux,
// launchd on macOS, Task Scheduler on Windows) through a freshly built `bcn` binary located in a
// directory containing shell/Windows metacharacters and non-ASCII characters (0.3 parity F148).
func TestNativeSystemServiceLifecycle(t *testing.T) {
	if os.Getenv("BCN_SYSTEM_SERVICE_RUNNER") != "isolated" {
		t.Fatal("system tests drive this machine's native service manager; run only on an isolated runner with BCN_SYSTEM_SERVICE_RUNNER=isolated")
	}

	tmpRoot := t.TempDir()
	// 0.3 parity: BCN_HOME is the parent directory whose `.bcn` subdir holds node state.
	bcnHomeEnv := filepath.Join(tmpRoot, "${T} %Q '夜班'")
	homeDir := filepath.Join(bcnHomeEnv, ".bcn")
	binDir := filepath.Join(tmpRoot, "bin ${T} %Q")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatalf("mkdir homeDir: %v", err)
	}
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		t.Fatalf("mkdir binDir: %v", err)
	}

	binName := "bcn"
	if runtime.GOOS == "windows" {
		binName = "bcn.exe"
	}
	bcnBin := filepath.Join(binDir, binName)
	buildCmd := exec.Command("go", "build", "-o", bcnBin, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build bcn binary: %v\n%s", err, string(out))
	}

	// Build isolated env stripping inherited BCN_*/BCC_* variables and setting BCN_HOME.
	env := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "BCN_") || strings.HasPrefix(kv, "BCC_") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "BCN_HOME="+bcnHomeEnv)

	runBCN := func(args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, bcnBin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("bcn %v failed: %v\n%s", args, err, string(out))
		}
		return string(out)
	}

	t.Cleanup(func() {
		for _, op := range []string{"stop", "uninstall"} {
			cmd := exec.Command(bcnBin, "service", op)
			cmd.Env = env
			_, _ = cmd.CombinedOutput()
		}
	})

	// 1. Install and verify managed native service files exist.
	installOut := runBCN("service", "install")
	if !strings.Contains(strings.ToLower(installOut), "installed") {
		t.Fatalf("unexpected install output:\n%s", installOut)
	}
	userHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	var managedFiles []string
	switch runtime.GOOS {
	case "darwin":
		managedFiles = []string{service.ServiceConfigPath("darwin", userHome), service.LaunchdWrapperPath(userHome)}
	case "linux":
		managedFiles = []string{service.ServiceConfigPath("linux", userHome)}
	case "windows":
		x, p, v := service.WindowsServicePaths(homeDir)
		managedFiles = []string{x, p, v}
	}
	for _, mf := range managedFiles {
		if _, err := os.Stat(mf); err != nil {
			t.Fatalf("expected managed service file %s to exist: %v", mf, err)
		}
	}

	// 2. Start and verify active + ready via status and IPC.
	startOut := runBCN("service", "start")
	if !strings.Contains(startOut, "health=ready") {
		t.Fatalf("expected health=ready from service start:\n%s", startOut)
	}
	statusOut := runBCN("service", "status")
	for _, want := range []string{"yes", "ready"} {
		if !strings.Contains(statusOut, want) {
			t.Fatalf("expected %q in service status:\n%s", want, statusOut)
		}
	}

	queryInfo := func() (runID string, pid int, ok bool) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var resp struct {
			RunID string `json:"runId"`
			PID   int    `json:"pid"`
			Ready bool   `json:"ready"`
		}
		online, err := ipc.CallAdmin(ctx, homeDir, "node.info", nil, &resp)
		if !online || err != nil || !resp.Ready || resp.RunID == "" || resp.PID <= 0 {
			return "", 0, false
		}
		return resp.RunID, resp.PID, true
	}

	waitForNewRun := func(prevRunID string, prevPID int, timeout time.Duration) (string, int) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if runID, pid, ok := queryInfo(); ok && runID != prevRunID && pid != prevPID {
				return runID, pid
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for new node run (prev runId=%q pid=%d)", prevRunID, prevPID)
		return "", 0
	}

	firstRun, firstPID, ok := queryInfo()
	if !ok {
		t.Fatal("expected live node.info after service start")
	}

	// 3. Hard-kill the running node and verify native supervisor/service manager auto-recovers.
	if runtime.GOOS == "windows" {
		killCmd := exec.Command("taskkill", "/PID", strconv.Itoa(firstPID), "/T", "/F")
		if out, err := killCmd.CombinedOutput(); err != nil {
			t.Fatalf("taskkill pid %d: %v\n%s", firstPID, err, string(out))
		}
	} else {
		proc, err := os.FindProcess(firstPID)
		if err != nil {
			t.Fatalf("FindProcess(%d): %v", firstPID, err)
		}
		if err := proc.Kill(); err != nil {
			t.Fatalf("Kill(%d): %v", firstPID, err)
		}
	}
	recoveredRun, recoveredPID := waitForNewRun(firstRun, firstPID, 90*time.Second)

	// 4. Calling `service start` on an already-running service MUST restart it (0.3 parity F88).
	startAgainOut := runBCN("service", "start")
	if !strings.Contains(startAgainOut, "health=ready") {
		t.Fatalf("expected health=ready from second service start:\n%s", startAgainOut)
	}
	afterStartAgainRun, afterStartAgainPID, ok := queryInfo()
	if !ok || afterStartAgainRun == recoveredRun || afterStartAgainPID == recoveredPID {
		t.Fatalf("expected `service start` while running to rotate process/runId (prev=%s/%d got=%s/%d ok=%v)",
			recoveredRun, recoveredPID, afterStartAgainRun, afterStartAgainPID, ok)
	}

	// 5. Explicit `service restart` rotates process/runId and reports health=ready.
	restartOut := runBCN("service", "restart")
	if !strings.Contains(restartOut, "health=ready") {
		t.Fatalf("expected health=ready from service restart:\n%s", restartOut)
	}
	afterRestartRun, afterRestartPID, ok := queryInfo()
	if !ok || afterRestartRun == afterStartAgainRun || afterRestartPID == afterStartAgainPID {
		t.Fatalf("expected `service restart` to rotate process/runId (prev=%s/%d got=%s/%d ok=%v)",
			afterStartAgainRun, afterStartAgainPID, afterRestartRun, afterRestartPID, ok)
	}

	// 6. Stop and verify inactive + unreachable.
	runBCN("service", "stop")
	stoppedOut := runBCN("service", "status")
	if !strings.Contains(stoppedOut, "unreachable") {
		t.Fatalf("expected unreachable status after service stop:\n%s", stoppedOut)
	}
	if _, _, stillOnline := queryInfo(); stillOnline {
		t.Fatal("expected IPC endpoint to be offline after service stop")
	}

	// 7. Uninstall and verify all managed files are removed and status reports not installed.
	runBCN("service", "uninstall")
	for _, mf := range managedFiles {
		if _, err := os.Stat(mf); !os.IsNotExist(err) {
			t.Fatalf("expected managed service file %s to be removed after uninstall, stat err=%v", mf, err)
		}
	}
	finalStatus := runBCN("service", "status")
	if !strings.Contains(finalStatus, "unreachable") || !strings.Contains(finalStatus, "bcn service install") {
		t.Fatalf("unexpected status after uninstall:\n%s", finalStatus)
	}
	_ = fmt.Sprint(finalStatus)
}
