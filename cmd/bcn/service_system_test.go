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
	if realRoot, err := filepath.EvalSymlinks(tmpRoot); err == nil {
		tmpRoot = realRoot
	}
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
	runningName := "bcn.running"
	if runtime.GOOS == "windows" {
		binName = "bcn.exe"
		runningName = "bcn.running.exe"
	}
	bcnBin := filepath.Join(binDir, binName)
	bcnUpgradedBin := filepath.Join(binDir, "upgraded-"+binName)
	const (
		initialVersion  = "0.4.0-initial-test"
		upgradedVersion = "0.4.0-upgrade-test"
	)
	buildBCN := func(outPath, version string) {
		t.Helper()
		buildCmd := exec.Command("go", "build", "-ldflags", "-X main.HostVersion="+version, "-o", outPath, ".")
		if out, err := buildCmd.CombinedOutput(); err != nil {
			t.Fatalf("build bcn binary (%s): %v\n%s", version, err, string(out))
		}
	}
	buildBCN(bcnBin, initialVersion)
	buildBCN(bcnUpgradedBin, upgradedVersion)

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
			var extra string
			if runtime.GOOS == "linux" {
				if stOut, _ := exec.Command("systemctl", "--user", "status", service.SystemdUnit).CombinedOutput(); len(stOut) > 0 {
					extra += "\n--- systemctl status ---\n" + string(stOut)
				}
				if uHome, hErr := os.UserHomeDir(); hErr == nil {
					if raw, rErr := os.ReadFile(service.ServiceConfigPath("linux", uHome)); rErr == nil {
						extra += "\n--- unit file ---\n" + string(raw)
					}
				}
			}
			t.Fatalf("bcn %v failed: %v\n%s%s", args, err, string(out), extra)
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

	// 1. Install and verify managed native service files exist and export parent BCN_HOME (B1).
	installOut := runBCN("service", "install")
	if !strings.Contains(strings.ToLower(installOut), "installed") {
		t.Fatalf("unexpected install output:\n%s", installOut)
	}
	userHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	var managedFiles []string
	var configCheckFile string
	switch runtime.GOOS {
	case "darwin":
		plistPath := service.ServiceConfigPath("darwin", userHome)
		managedFiles = []string{plistPath, service.LaunchdWrapperPath(userHome)}
		configCheckFile = plistPath
	case "linux":
		unitPath := service.ServiceConfigPath("linux", userHome)
		managedFiles = []string{unitPath}
		configCheckFile = unitPath
	case "windows":
		x, p, v := service.WindowsServicePaths(homeDir)
		managedFiles = []string{x, p, v}
		configCheckFile = p
	}
	for _, mf := range managedFiles {
		if _, err := os.Stat(mf); err != nil {
			t.Fatalf("expected managed service file %s to exist: %v", mf, err)
		}
	}
	cfgRaw, err := os.ReadFile(configCheckFile)
	if err != nil {
		t.Fatalf("read service config %s: %v", configCheckFile, err)
	}
	cfgText := string(cfgRaw)
	if runtime.GOOS == "windows" {
		if strings.Contains(cfgText, "$env:BCN_HOME = $homeDir") {
			t.Fatalf("windows wrapper must export parent BCN_HOME, not .bcn subdir:\n%s", cfgText)
		}
	} else {
		if strings.Contains(cfgText, "BCN_HOME="+homeDir) || strings.Contains(cfgText, "<key>BCN_HOME</key>\n    <string>"+homeDir+"</string>") {
			t.Fatalf("service config must export parent BCN_HOME (%q), not .bcn subdir (%q):\n%s", bcnHomeEnv, homeDir, cfgText)
		}
	}
	if got := service.ParseRegisteredHomeDir(runtime.GOOS, cfgText); got != homeDir {
		t.Fatalf("ParseRegisteredHomeDir(%s) = %q, want %q", runtime.GOOS, got, homeDir)
	}

	// 2. Start and verify active + ready via status, runtime copy bcn.running[.exe], and IPC.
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
	runningCopy := filepath.Join(homeDir, "runtime", runningName)
	if _, err := os.Stat(runningCopy); err != nil {
		t.Fatalf("expected isolated runtime binary copy %s to exist while service runs: %v", runningCopy, err)
	}
	if _, err := os.Stat(filepath.Join(homeDir, ".bcn")); !os.IsNotExist(err) {
		t.Fatalf("unexpected nested double .bcn directory under %s (stat err=%v)", homeDir, err)
	}

	type liveInfo struct {
		RunID      string `json:"runId"`
		PID        int    `json:"pid"`
		Version    string `json:"version"`
		HomeDir    string `json:"homeDir"`
		EnvBcnHome string `json:"envBcnHome"`
		Ready      bool   `json:"ready"`
	}
	queryInfo := func() (liveInfo, bool) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var resp liveInfo
		online, err := ipc.CallAdmin(ctx, homeDir, "node.info", nil, &resp)
		if !online || err != nil || !resp.Ready || resp.RunID == "" || resp.PID <= 0 {
			return liveInfo{}, false
		}
		return resp, true
	}

	waitForNewRun := func(prevRunID string, prevPID int, timeout time.Duration) liveInfo {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if info, ok := queryInfo(); ok && info.RunID != prevRunID && info.PID != prevPID {
				return info
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for new node run (prev runId=%q pid=%d)", prevRunID, prevPID)
		return liveInfo{}
	}

	firstInfo, ok := queryInfo()
	if !ok {
		t.Fatal("expected live node.info after service start")
	}
	if firstInfo.Version != initialVersion {
		t.Fatalf("initial service version = %q, want %q", firstInfo.Version, initialVersion)
	}
	if filepath.Clean(firstInfo.HomeDir) != filepath.Clean(homeDir) {
		t.Fatalf("initial service homeDir = %q, want %q", firstInfo.HomeDir, homeDir)
	}
	if filepath.Clean(firstInfo.EnvBcnHome) != filepath.Clean(bcnHomeEnv) {
		t.Fatalf("live service process BCN_HOME = %q, want parent dir %q (not data dir %q)", firstInfo.EnvBcnHome, bcnHomeEnv, homeDir)
	}
	// Verify a child CLI process inheriting the service's BCN_HOME (without --home) resolves to homeDir.
	childStatusCmd := exec.Command(bcnBin, "service", "status")
	childEnv := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "BCN_") || strings.HasPrefix(kv, "BCC_") {
			continue
		}
		childEnv = append(childEnv, kv)
	}
	childEnv = append(childEnv, "BCN_HOME="+firstInfo.EnvBcnHome)
	childStatusCmd.Env = childEnv
	if childOut, err := childStatusCmd.CombinedOutput(); err != nil || !strings.Contains(string(childOut), "ready") {
		t.Fatalf("child bcn inheriting service BCN_HOME=%q failed to resolve live node: err=%v\n%s", firstInfo.EnvBcnHome, err, string(childOut))
	}
	if _, err := os.Stat(filepath.Join(homeDir, ".bcn")); !os.IsNotExist(err) {
		t.Fatalf("child bcn inheriting service BCN_HOME created nested double .bcn under %s", homeDir)
	}

	// 3. Hard-kill the running node and verify native supervisor/service manager auto-recovers.
	if runtime.GOOS == "windows" {
		killCmd := exec.Command("taskkill", "/PID", strconv.Itoa(firstInfo.PID), "/T", "/F")
		if out, err := killCmd.CombinedOutput(); err != nil {
			t.Fatalf("taskkill pid %d: %v\n%s", firstInfo.PID, err, string(out))
		}
	} else {
		proc, err := os.FindProcess(firstInfo.PID)
		if err != nil {
			t.Fatalf("FindProcess(%d): %v", firstInfo.PID, err)
		}
		if err := proc.Kill(); err != nil {
			t.Fatalf("Kill(%d): %v", firstInfo.PID, err)
		}
	}
	recoveredInfo := waitForNewRun(firstInfo.RunID, firstInfo.PID, 90*time.Second)

	// 4. Calling `service start` on an already-running service MUST restart it (0.3 parity F88).
	startAgainOut := runBCN("service", "start")
	if !strings.Contains(startAgainOut, "health=ready") {
		t.Fatalf("expected health=ready from second service start:\n%s", startAgainOut)
	}
	afterStartAgainInfo, ok := queryInfo()
	if !ok || afterStartAgainInfo.RunID == recoveredInfo.RunID || afterStartAgainInfo.PID == recoveredInfo.PID {
		t.Fatalf("expected `service start` while running to rotate process/runId (prev=%s/%d got=%s/%d ok=%v)",
			recoveredInfo.RunID, recoveredInfo.PID, afterStartAgainInfo.RunID, afterStartAgainInfo.PID, ok)
	}

	// 5. Hot-replace the installed bcn binary on disk WHILE the service is running,
	// then run `service restart` and verify the service boots the upgraded version (0.3 parity F93/F148/B7).
	if err := os.Rename(bcnUpgradedBin, bcnBin); err != nil {
		t.Fatalf("hot-replace running bcn binary %s -> %s failed: %v", bcnUpgradedBin, bcnBin, err)
	}
	beforeRestartInfo, ok := queryInfo()
	if !ok || beforeRestartInfo.Version != initialVersion {
		t.Fatalf("expected live service before restart to stay on %q, got %q (ok=%v)", initialVersion, beforeRestartInfo.Version, ok)
	}
	restartOut := runBCN("service", "restart")
	if !strings.Contains(restartOut, "health=ready") {
		t.Fatalf("expected health=ready from service restart:\n%s", restartOut)
	}
	afterRestartInfo, ok := queryInfo()
	if !ok || afterRestartInfo.RunID == afterStartAgainInfo.RunID || afterRestartInfo.PID == afterStartAgainInfo.PID {
		t.Fatalf("expected `service restart` to rotate process/runId (prev=%s/%d got=%s/%d ok=%v)",
			afterStartAgainInfo.RunID, afterStartAgainInfo.PID, afterRestartInfo.RunID, afterRestartInfo.PID, ok)
	}
	if afterRestartInfo.Version != upgradedVersion {
		t.Fatalf("expected upgraded service version %q after hot-replace restart, got %q", upgradedVersion, afterRestartInfo.Version)
	}
	if filepath.Clean(afterRestartInfo.HomeDir) != filepath.Clean(homeDir) {
		t.Fatalf("upgraded service homeDir = %q, want %q", afterRestartInfo.HomeDir, homeDir)
	}
	if _, err := os.Stat(filepath.Join(homeDir, ".bcn")); !os.IsNotExist(err) {
		t.Fatalf("unexpected nested double .bcn directory after restart under %s (stat err=%v)", homeDir, err)
	}

	// 6. Stop and verify inactive + unreachable (and B6 Windows lock-based stale endpoint cleanup).
	runBCN("service", "stop")
	stoppedOut := runBCN("service", "status")
	if !strings.Contains(stoppedOut, "unreachable") {
		t.Fatalf("expected unreachable status after service stop:\n%s", stoppedOut)
	}
	if _, stillOnline := queryInfo(); stillOnline {
		t.Fatal("expected IPC endpoint to be offline after service stop")
	}

	// 7. Uninstall and verify all managed files AND runtime copy are removed and status reports not installed.
	runBCN("service", "uninstall")
	for _, mf := range append(managedFiles, runningCopy) {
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
