package main

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func buildCLIPairPluginZip(t *testing.T, id string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), id+".zip")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	w, err := zw.Create("plugin.toml")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte("id = \"" + id + "\"\nname = \"" + id + "\"\nkind = \"channel\"\nversion = \"1.0.0\"\napi_version = 1\nmin_host_version = \"0.4.0\"\nmain = \"index.lua\"\n"))
	w2, err := zw.Create("index.lua")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w2.Write([]byte("return { connect = function() end, send = function() return { status = 'sent' } end, disconnect = function() end }\n"))
	_ = zw.Close()
	_ = f.Close()
	return p
}

// Verifies `bcn plugin disable`/`remove` refuse when referenced by config.toml unless `--force` is passed.
func TestPluginDisableAndRemoveConfigInUseGuard(t *testing.T) {
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	z := buildCLIPairPluginZip(t, "chan-in-use")
	if _, err := store.Install(context.Background(), plugin.InstallOptions{
		ArchivePath: z,
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatalf("install: %v", err)
	}

	cfg := config.Default()
	cfg.Agents = []config.AgentConfig{{
		ID:        "ag-1",
		Name:      "Kana",
		Mode:      config.ModeSession,
		Sandbox:   config.SandboxWorkspaceWrite,
		Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "chan-in-use"}},
		Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "harn-dummy"}},
	}}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatalf("save config: %v", err)
	}

	run := func(args ...string) (string, error) {
		var out, errBuf bytes.Buffer
		cmd := NewRootCmd(CLIEnv{In: strings.NewReader(""), Out: &out, ErrOut: &errBuf})
		cmd.SetArgs(append([]string{"--home", home}, args...))
		err := cmd.Execute()
		return out.String() + errBuf.String(), err
	}

	if _, err := run("plugin", "disable", "chan-in-use"); err == nil || !strings.Contains(err.Error(), "still referenced") {
		t.Fatalf("expected config-in-use error on disable, got %v", err)
	}
	if _, err := run("plugin", "remove", "chan-in-use"); err == nil || !strings.Contains(err.Error(), "still referenced") {
		t.Fatalf("expected config-in-use error on remove, got %v", err)
	}
	if _, err := run("plugin", "disable", "--force", "chan-in-use"); err != nil {
		t.Fatalf("expected --force disable to succeed, got %v", err)
	}
	if _, err := run("plugin", "remove", "--force", "chan-in-use"); err != nil {
		t.Fatalf("expected --force remove to succeed, got %v", err)
	}
}

// Verifies newRetentionCleaner enforces maxBackups cap alongside retentionDays.
func TestRetentionCleanerEnforcesMaxBackupsCap(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "bcn.log")
	names := []string{
		"bcn.2026-11-29T10-00-00.log",
		"bcn.2026-11-29T11-00-00.log",
		"bcn.2026-11-29T12-00-00.log",
		"bcn.2026-11-29T13-00-00.log",
		"bcn.2026-11-29T14-00-00.log",
	}
	now := time.Now()
	var infos []os.FileInfo
	for _, n := range names {
		p := filepath.Join(dir, n)
		if err := os.WriteFile(p, []byte("log\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, now, now)
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		infos = append(infos, fi)
	}

	cleaner := newRetentionCleaner(7)
	// maxBackups=2 keeps at most 2 older archives + the newest active archive (3 total).
	cleaner(logPath, 2, infos)

	var remaining []string
	for _, n := range names {
		if _, err := os.Stat(filepath.Join(dir, n)); err == nil {
			remaining = append(remaining, n)
		}
	}
	if len(remaining) != 3 {
		t.Fatalf("expected 3 remaining archives (2 backups + newest), got %d: %v", len(remaining), remaining)
	}
}
