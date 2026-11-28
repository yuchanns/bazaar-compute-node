package main

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func TestMigrateV03UsesBootstrapConfigSourcePath(t *testing.T) {
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	legacyCfg := `
[[agents]]
id = "ag-boot"
name = "BootAgent"
mode = "session"

  [[agents.channels]]
  id = "ch-boot"
  kind = "chat-legacy"

  [[agents.harnesses]]
  id = "h-boot"
  kind = "runner-legacy"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	customCfgPath := filepath.Join(dstDir, "custom", "agents.toml")
	customDBPath := filepath.Join(dstDir, "custom", "state.sqlite3")
	bootPath := filepath.Join(dstDir, "bootstrap.toml")
	bootContent := "[config_source]\ntype = \"file\"\npath = " + quoteTOMLString(customCfgPath) + "\n\n[db_resolver]\ntype = \"sqlite\"\ndsn = " + quoteTOMLString(customDBPath) + "\n"
	if err := os.WriteFile(bootPath, []byte(bootContent), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	cmd := NewRootCmd(bytes.NewReader(nil), &out, &errOut)
	cmd.SetArgs([]string{"--home", dstDir, "--from", srcDir, "--bootstrap", bootPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("bcn-migrate failed: %v (stderr=%s)", err, errOut.String())
	}

	if _, err := os.Stat(filepath.Join(dstDir, "config.toml")); !os.IsNotExist(err) {
		t.Fatalf("unexpected default config.toml created instead of bootstrap-configured path %s", customCfgPath)
	}
	loaded, err := (&config.FileStore{Path: customCfgPath}).Load()
	if err != nil {
		t.Fatalf("load custom config %s: %v", customCfgPath, err)
	}
	if len(loaded.Agents) != 1 || loaded.Agents[0].ID != "ag-boot" || loaded.Agents[0].Name != "BootAgent" {
		t.Fatalf("unexpected migrated agents in custom config: %+v", loaded.Agents)
	}
	if loaded.Agents[0].IdleTimeoutSeconds != 0 {
		t.Fatalf("expected default idle_timeout=0 (0.3 parity), got %d", loaded.Agents[0].IdleTimeoutSeconds)
	}
}

func quoteTOMLString(p string) string {
	return `"` + filepath.ToSlash(p) + `"`
}

func TestMigrateV03ResolvesRelativeBootstrapConfigPathAgainstCWD(t *testing.T) {
	workDir := t.TempDir()
	t.Chdir(workDir)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	legacyCfg := `
[[agents]]
id = "ag-rel"
name = "RelAgent"
mode = "session"

  [[agents.channels]]
  id = "ch-rel"
  kind = "chat-legacy"

  [[agents.harnesses]]
  id = "h-rel"
  kind = "runner-legacy"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	bootPath := filepath.Join(dstDir, "bootstrap.toml")
	bootContent := "[config_source]\ntype = \"file\"\npath = \"settings/agents.toml\"\n\n[db_resolver]\ntype = \"sqlite\"\ndsn = " + quoteTOMLString(filepath.Join(dstDir, "node.sqlite3")) + "\n"
	if err := os.WriteFile(bootPath, []byte(bootContent), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	cmd := NewRootCmd(bytes.NewReader(nil), &out, &errOut)
	cmd.SetArgs([]string{"--home", dstDir, "--from", srcDir, "--bootstrap", bootPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("bcn-migrate failed: %v (stderr=%s)", err, errOut.String())
	}

	cwdTarget := filepath.Join(workDir, "settings", "agents.toml")
	if _, err := os.Stat(filepath.Join(dstDir, "settings", "agents.toml")); !os.IsNotExist(err) {
		t.Fatalf("relative bootstrap config path was unexpectedly rebased beneath dstDir")
	}
	loaded, err := (&config.FileStore{Path: cwdTarget}).Load()
	if err != nil {
		t.Fatalf("load CWD-relative config %s: %v", cwdTarget, err)
	}
	if len(loaded.Agents) != 1 || loaded.Agents[0].ID != "ag-rel" {
		t.Fatalf("unexpected migrated agents in CWD-relative config: %+v", loaded.Agents)
	}
}

func TestMigrateV03PluginConfigSourceRequiresDBOnlyAndResolvesChannelsFromPlugin(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	zips := t.TempDir()

	srcDB, err := sql.Open("sqlite", filepath.Join(srcDir, "bcn.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE channel_sessions (id TEXT PRIMARY KEY, channel TEXT, provider_thread_id TEXT, target_kind TEXT, following INTEGER, created_at_ms INTEGER, updated_at_ms INTEGER, agent_id TEXT, target_display_name TEXT, review TEXT)`,
		`CREATE TABLE messages (message_id TEXT PRIMARY KEY, seq INTEGER, direction TEXT, agent_id TEXT, thread_id TEXT, channel_session_id TEXT, channel TEXT, provider_thread_id TEXT, provider_message_id TEXT, received_at_ms INTEGER, created_at_ms INTEGER, provider_time_ms INTEGER, sender TEXT, message_type TEXT, target TEXT, target_kind TEXT, reply_to_message_id TEXT, body TEXT, mentions_agent INTEGER)`,
		`INSERT INTO channel_sessions VALUES ('th-1', 'mock-ch', 'dm:u1', 'dm', 1, 1000, 2000, 'ag-1', 'Alice', 'approved')`,
		`INSERT INTO messages VALUES ('m-1', 1, 'inbound', 'ag-1', 'th-1', 'th-1', 'mock-ch', 'dm:u1', 'pm-1', 1500, 1500, 1500, 'alice', 'human', 'dm:u1', 'dm', '', 'hello', 1)`,
	} {
		if _, err := srcDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	_ = srcDB.Close()
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte("[[agents]]\nid = \"ag-1\"\nname = \"Legacy\"\n[[agents.channels]]\nid = \"ch-old\"\nkind = \"mock-ch\"\n[[agents.harnesses]]\nid = \"h-old\"\nkind = \"runner\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	store := plugin.NewPackageStore(dstDir, plugin.HostNode, HostVersion)
	arc, err := plugin.PackArchive(map[string][]byte{
		"plugin.json": []byte(`{
			"id": "mock-cfg-src",
			"name": "Mock Config Source",
			"kind": "config-source",
			"version": "0.4.0",
			"apiVersion": 1,
			"minHostVersion": "0.4.0",
			"main": "index.lua"
		}`),
		"index.lua": []byte(`
			return {
				load = function()
					return {
						revision = 3,
						document = 'version = 1\nrevision = 3\n[[agents]]\nid = "ag-1"\nname = "RemoteBot"\nmode = "session"\n[[agents.channels]]\nid = "ch-remote"\nplugin = "channel-chat"\n[[agents.harnesses]]\nid = "h-remote"\nplugin = "harness-runner"\n'
					}
				end,
				save = function() return { revision = 4, document = '' } end,
				watch = function() end,
			}
		`),
	})
	if err != nil {
		t.Fatal(err)
	}
	zipPath := filepath.Join(zips, "mock-cfg-src.zip")
	if err := os.WriteFile(zipPath, arc, 0o600); err != nil {
		t.Fatal(err)
	}
	insp, err := store.InspectArchive(ctx, zipPath, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipPath,
		Source:      "local:" + zipPath,
		ApproveHash: insp.ApprovalHash,
	}); err != nil {
		t.Fatal(err)
	}

	bootPath := filepath.Join(dstDir, "bootstrap.toml")
	dstDBPath := filepath.Join(dstDir, "node.sqlite3")
	bootContent := "[config_source]\ntype = \"plugin\"\nplugin = \"mock-cfg-src\"\n\n[db_resolver]\ntype = \"sqlite\"\ndsn = " + quoteTOMLString(dstDBPath) + "\n"
	if err := os.WriteFile(bootPath, []byte(bootContent), 0o600); err != nil {
		t.Fatal(err)
	}

	var out1, errOut1 bytes.Buffer
	cmd1 := NewRootCmd(bytes.NewReader(nil), &out1, &errOut1)
	cmd1.SetArgs([]string{"--home", dstDir, "--from", srcDir, "--bootstrap", bootPath})
	err = cmd1.Execute()
	if err == nil || !strings.Contains(err.Error(), "--db-only") {
		t.Fatalf("expected bcn-migrate without --db-only to fail requiring --db-only, got err=%v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dstDir, "config.toml")); !os.IsNotExist(statErr) {
		t.Fatal("unused local config.toml must not be created when bootstrap uses a plugin config source")
	}

	var out2, errOut2 bytes.Buffer
	cmd2 := NewRootCmd(bytes.NewReader(nil), &out2, &errOut2)
	cmd2.SetArgs([]string{"--home", dstDir, "--from", srcDir, "--bootstrap", bootPath, "--db-only", "--plugin-map", "mock-ch=channel-chat"})
	if err := cmd2.Execute(); err != nil {
		t.Fatalf("bcn-migrate --db-only with plugin config-source failed: %v (stderr=%s)", err, errOut2.String())
	}
	dstDB, err := storage.Open(ctx, storage.Target{Driver: storage.DialectSQLite, DSN: dstDBPath})
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()
	conv, err := conversation.NewStore(dstDB).GetConversation(ctx, "ag-1", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if conv.ChannelID != "ch-remote" {
		t.Fatalf("expected conversation ChannelID resolved from active plugin config-source (ch-remote), got %q", conv.ChannelID)
	}
}
