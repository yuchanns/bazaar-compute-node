package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/service"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func execServiceTestCmd(t *testing.T, home string, isTTY bool, backend serviceBackend, args ...string) (string, string, error) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	env := CLIEnv{
		In:     strings.NewReader(""),
		Out:    &outBuf,
		ErrOut: &errBuf,
		IsTTY:  func() bool { return isTTY },
	}
	root := &cobra.Command{Use: "bcn", SilenceUsage: true, SilenceErrors: true}
	root.SetIn(env.In)
	root.SetOut(env.Out)
	root.SetErr(env.ErrOut)
	svcCmd, depCmds := newServiceCommandsWithBackend(env, func() (string, error) { return home, nil }, func() bool { return false }, backend)
	root.AddCommand(svcCmd)
	root.AddCommand(depCmds...)
	root.SetArgs(args)
	err := root.Execute()
	return outBuf.String(), errBuf.String(), err
}

func TestServiceStatusOnlineAndOffline(t *testing.T) {
	nowMs := time.Now().Add(-2 * time.Hour).UnixMilli()
	evMs := time.Now().UnixMilli()

	onlineBackend := serviceBackend{
		queryStatus: func() (service.Status, error) {
			return service.Status{
				Platform:   "darwin",
				Registered: true,
				Enabled:    true,
				Active:     true,
				ConfigPath: "/Users/test/Library/LaunchAgents/io.github.yuchanns.bazaar-compute.plist",
				HomeDir:    "/Users/test/.bcn",
				Detail:     "launchd state=running",
			}, nil
		},
		probeDaemon: func(_ context.Context, home string) daemonProbe {
			return daemonProbe{
				Health: "ready",
				Info: &nodeInfoResp{
					Version:     "0.4.0",
					RunID:       "run-abc",
					Ready:       true,
					StartedAtMs: nowMs,
					HomeDir:     home,
					Endpoint:    "unix:///Users/test/.bcn/runtime/bcn.sock",
					Agents:      1,
					Bridges: []orchestrator.BridgeStatus{{
						ID:       "starlink-1",
						PluginID: "bridge-starlink",
						State:    "running",
					}},
				},
				Activity: []orchestrator.AgentActivity{{
					ID:        "ag-1",
					Name:      "星野爱",
					State:     "running",
					Usage:     orchestrator.UsageSummary{Input: 12000, Output: 3400, Cached: 90000},
					Event:     "channel.inbound.persisted",
					EventAtMs: &evMs,
					Channels:  []orchestrator.ChannelStatus{{ID: "ch-1", PluginID: "channel-telegram", State: "running"}},
					Runtimes:  []orchestrator.RuntimeStatus{{ID: "h-1", PluginID: "harness-antigravity", State: "running"}},
				}},
				Plugins: []plugin.Receipt{
					{ID: "channel-telegram", Enabled: true, Status: plugin.StatusApproved},
					{ID: "harness-antigravity", Enabled: true, Status: plugin.StatusApproved},
					{ID: "bridge-starlink", Enabled: false, Status: plugin.StatusPendingApproval},
				},
			}
		},
	}

	plainOut, _, err := execServiceTestCmd(t, "/fallback/.bcn", false, onlineBackend, "system-service", "status")
	if err != nil {
		t.Fatalf("service status failed: %v", err)
	}
	if strings.Contains(plainOut, "\x1b[") {
		t.Fatalf("expected zero ANSI escapes in non-TTY service status:\n%q", plainOut)
	}
	for _, want := range []string{
		"Bazaar Compute Node Service",
		"ready",
		"launchd state=running",
		"/Users/test/.bcn",
		"2 enabled, 1 pending approval",
		"星野爱",
		"channel-telegram",
		"harness-antigravity",
		"bridge-starlink",
	} {
		if !strings.Contains(plainOut, want) {
			t.Fatalf("expected %q in service status output:\n%s", want, plainOut)
		}
	}

	styledOut, _, err := execServiceTestCmd(t, "/fallback/.bcn", true, onlineBackend, "service", "status")
	if err != nil {
		t.Fatalf("styled service status failed: %v", err)
	}
	if !strings.Contains(styledOut, "\x1b[") || !strings.Contains(styledOut, "┃") {
		t.Fatalf("expected lipgloss styled card in TTY mode:\n%q", styledOut)
	}

	offlineBackend := serviceBackend{
		queryStatus: func() (service.Status, error) {
			return service.Status{
				Platform:   "linux",
				Registered: false,
				ConfigPath: "/home/u/.config/systemd/user/bcn.service",
				Detail:     "unit file is absent",
			}, nil
		},
		probeDaemon: func(_ context.Context, _ string) daemonProbe {
			return daemonProbe{Health: "unreachable"}
		},
	}
	offOut, _, err := execServiceTestCmd(t, "/home/u/.bcn", false, offlineBackend, "service", "status")
	if err != nil {
		t.Fatalf("offline service status failed: %v", err)
	}
	if !strings.Contains(offOut, "unreachable") || !strings.Contains(offOut, "bcn service install") {
		t.Fatalf("expected unreachable + install hint:\n%s", offOut)
	}
}

func TestServiceStartConflictAndRestartRunIDRotation(t *testing.T) {
	notInst := serviceBackend{
		requireInstalled: func() (service.Status, error) { return service.Status{}, service.ErrNotInstalled },
	}
	if _, _, err := execServiceTestCmd(t, t.TempDir(), false, notInst, "service", "start"); !errors.Is(err, service.ErrNotInstalled) {
		t.Fatalf("expected ErrNotInstalled, got %v", err)
	}

	conflictBackend := serviceBackend{
		requireInstalled: func() (service.Status, error) {
			return service.Status{Platform: "darwin", Registered: true, Active: false}, nil
		},
		probeDaemon: func(_ context.Context, _ string) daemonProbe {
			return daemonProbe{Health: "ready", Info: &nodeInfoResp{RunID: "fg-run", Ready: true}}
		},
	}
	if _, _, err := execServiceTestCmd(t, t.TempDir(), false, conflictBackend, "service", "start"); err == nil || !strings.Contains(err.Error(), "endpoint is healthy while the native service is inactive") {
		t.Fatalf("expected endpoint conflict error, got %v", err)
	}

	var probes atomic.Int32
	restartBackend := serviceBackend{
		pollInterval: 5 * time.Millisecond,
		requireInstalled: func() (service.Status, error) {
			return service.Status{Platform: "darwin", Registered: true, Active: true}, nil
		},
		queryStatus: func() (service.Status, error) {
			return service.Status{Platform: "darwin", Registered: true, Active: true, Detail: "launchd state=running"}, nil
		},
		restart: func() error { return nil },
		probeDaemon: func(_ context.Context, _ string) daemonProbe {
			n := probes.Add(1)
			switch {
			case n == 1:
				return daemonProbe{Health: "ready", Info: &nodeInfoResp{Version: "0.4.0", RunID: "run-old", Ready: true}}
			case n == 2:
				return daemonProbe{Health: "ready", Info: &nodeInfoResp{Version: "0.4.0", RunID: "run-old", Ready: true}}
			case n == 3:
				return daemonProbe{Health: "unreachable"}
			default:
				return daemonProbe{Health: "ready", Info: &nodeInfoResp{Version: "0.4.0", RunID: "run-new", Ready: true}}
			}
		},
	}
	out, _, err := execServiceTestCmd(t, t.TempDir(), false, restartBackend, "service", "restart", "--wait-timeout", "2s")
	if err != nil {
		t.Fatalf("service restart failed: %v", err)
	}
	if !strings.Contains(out, "system service restarted platform=darwin health=ready") {
		t.Fatalf("unexpected restart output: %s", out)
	}
	if probes.Load() < 4 {
		t.Fatalf("expected restart to wait past old runId until new runId became ready, got %d probes", probes.Load())
	}

	stuckBackend := serviceBackend{
		pollInterval: 5 * time.Millisecond,
		requireInstalled: func() (service.Status, error) {
			return service.Status{Platform: "darwin", Registered: true, Active: true}, nil
		},
		restart: func() error { return nil },
		probeDaemon: func(_ context.Context, _ string) daemonProbe {
			return daemonProbe{Health: "ready", Info: &nodeInfoResp{Version: "0.4.0", RunID: "run-stuck", Ready: true}}
		},
	}
	if _, _, err := execServiceTestCmd(t, t.TempDir(), false, stuckBackend, "service", "restart", "--wait-timeout", "40ms"); err == nil || !strings.Contains(err.Error(), "previous runId still active") {
		t.Fatalf("expected timeout on unrotated runId, got %v", err)
	}
}

func TestDeprecatedTopLevelServiceShortcuts(t *testing.T) {
	var stopped atomic.Bool
	backend := serviceBackend{
		requireInstalled: func() (service.Status, error) {
			return service.Status{Platform: "linux", Registered: true, Active: true}, nil
		},
		stop: func() error {
			stopped.Store(true)
			return nil
		},
	}
	out, errOut, err := execServiceTestCmd(t, t.TempDir(), false, backend, "stop")
	if err != nil {
		t.Fatalf("deprecated stop failed: %v", err)
	}
	if !stopped.Load() || !strings.Contains(out, "system service stopped") {
		t.Fatalf("expected stop forwarded cleanly, stopped=%v out=%q", stopped.Load(), out)
	}
	if !strings.Contains(errOut, "deprecated") {
		t.Fatalf("expected deprecation notice on stderr/stdout, got errOut=%q out=%q", errOut, out)
	}
}

func TestServiceInstallUsesConfigLogDir(t *testing.T) {
	home := t.TempDir()
	customDir := filepath.Join(t.TempDir(), "custom-bcn-logs")
	cfgBody := "version = 1\n[logging]\ndir = " + `"` + filepath.ToSlash(customDir) + `"` + "\nmax_size = \"10MiB\"\nretention_days = 14\n"
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(cfgBody), 0o600); err != nil {
		t.Fatal(err)
	}
	var captured service.Spec
	backend := serviceBackend{
		install: func(spec service.Spec) (string, error) {
			captured = spec
			return filepath.Join(home, "service.conf"), nil
		},
	}
	out, _, err := execServiceTestCmd(t, home, false, backend, "service", "install")
	if err != nil {
		t.Fatalf("service install failed: %v", err)
	}
	if filepath.Clean(captured.LogDir) != filepath.Clean(customDir) {
		t.Fatalf("expected service.Spec.LogDir=%q, got %q", customDir, captured.LogDir)
	}
	if captured.LogMaxBytes != 10*1024*1024 || captured.LogRetentionDays != 14 {
		t.Fatalf("expected LogMaxBytes=10MiB LogRetentionDays=14, got %d / %d", captured.LogMaxBytes, captured.LogRetentionDays)
	}
	if !strings.Contains(out, filepath.Clean(customDir)) {
		t.Fatalf("expected custom log dir in install summary:\n%s", out)
	}
}

func TestServiceSuperviseSubcommandRemoved(t *testing.T) {
	svcCmd, _ := newServiceCommandsWithBackend(CLIEnv{}, func() (string, error) { return t.TempDir(), nil }, nil, serviceBackend{})
	for _, sub := range svcCmd.Commands() {
		if sub.Name() == "supervise" {
			t.Fatal("expected `bcn service supervise` subcommand to be removed")
		}
	}
	found, _, _ := svcCmd.Find([]string{"supervise"})
	if found != nil && found.Name() == "supervise" {
		t.Fatal("expected `service supervise` lookup not to resolve a supervise subcommand")
	}
}

func TestApplyRuntimeEnvFileOverridesInheritedAndProtectsBCNHome(t *testing.T) {
	t.Setenv("BCN_HOME", "/original/home")
	t.Setenv("BCN_BINARY_PATH", "/original/bin/bcn")
	t.Setenv("BCN_TEST_INHERITED_PATH", "/usr/bin")
	t.Setenv("BCN_TEST_EXPORTED", "")

	envPath := filepath.Join(t.TempDir(), "runtime.env")
	body := strings.Join([]string{
		`BCN_TEST_INHERITED_PATH=/opt/agent/bin:/usr/bin`,
		`export BCN_TEST_EXPORTED="from-export"`,
		`BCN_HOME=/hijacked/home`,
		`BCN_BINARY_PATH=/hijacked/bin/bcn`,
	}, "\n") + "\n"
	if err := os.WriteFile(envPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := applyRuntimeEnvFile(envPath); err != nil {
		t.Fatalf("applyRuntimeEnvFile failed: %v", err)
	}
	if got := os.Getenv("BCN_TEST_INHERITED_PATH"); got != "/opt/agent/bin:/usr/bin" {
		t.Fatalf("expected runtime env file to override inherited var, got %q", got)
	}
	if got := os.Getenv("BCN_TEST_EXPORTED"); got != "from-export" {
		t.Fatalf("expected exported var loaded, got %q", got)
	}
	if got := os.Getenv("BCN_HOME"); got != "/original/home" {
		t.Fatalf("BCN_HOME must not be overridden, got %q", got)
	}
	if got := os.Getenv("BCN_BINARY_PATH"); got != "/original/bin/bcn" {
		t.Fatalf("BCN_BINARY_PATH must not be overridden, got %q", got)
	}

	// Missing env file is a clean no-op.
	if err := applyRuntimeEnvFile(filepath.Join(t.TempDir(), "missing.env")); err != nil {
		t.Fatalf("expected missing env file to be ignored, got %v", err)
	}
}
