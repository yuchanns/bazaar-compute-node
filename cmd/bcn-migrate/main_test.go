package main

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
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
		"plugin.toml": []byte(`
id = "mock-cfg-src"
name = "Mock Config Source"
kind = "config-source"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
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

func TestMigrateV03InPlaceAutoCreatesBootstrapAndIsIdempotent(t *testing.T) {
	homeDir := t.TempDir()

	legacyCfg := `
[[contribs]]
package = "bazaar-contrib-sqlite"
  [[contribs.enabled]]
  entry = "sqlite"
    [contribs.enabled.config]
    name = "telegram.sqlite3"

[[contribs]]
package = "bazaar-contrib-agents"
  [[contribs.enabled]]
  entry = "agents"
    [[contribs.enabled.config.agents]]
    id = "ag-inplace"
    name = "InPlaceAgent"
    mode = "session"
      [[contribs.enabled.config.agents.channels]]
      id = "ch-1"
      kind = "telegram"
      token_env = "TG_TOKEN"
      [[contribs.enabled.config.agents.harnesses]]
      id = "h-1"
      kind = "codex"
`
	origCfgPath := filepath.Join(homeDir, "config.toml")
	if err := os.WriteFile(origCfgPath, []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	srcDB, err := sql.Open("sqlite", filepath.Join(homeDir, "telegram.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE channel_sessions (id TEXT PRIMARY KEY, channel TEXT, provider_thread_id TEXT, target_kind TEXT, following INTEGER, created_at_ms INTEGER, updated_at_ms INTEGER, agent_id TEXT, target_display_name TEXT, review TEXT)`,
		`CREATE TABLE messages (message_id TEXT PRIMARY KEY, seq INTEGER, direction TEXT, agent_id TEXT, thread_id TEXT, channel_session_id TEXT, channel TEXT, provider_thread_id TEXT, provider_message_id TEXT, received_at_ms INTEGER, created_at_ms INTEGER, provider_time_ms INTEGER, sender TEXT, message_type TEXT, target TEXT, target_kind TEXT, reply_to_message_id TEXT, body TEXT, mentions_agent INTEGER)`,
		`INSERT INTO channel_sessions VALUES ('th-1', 'telegram', 'dm:u1', 'dm', 1, 1000, 2000, 'ag-inplace', 'Alice', 'approved')`,
		`INSERT INTO messages VALUES ('m-1', 1, 'inbound', 'ag-inplace', 'th-1', 'th-1', 'telegram', 'dm:u1', 'pm-1', 1500, 1500, 1500, 'alice', 'human', 'dm:u1', 'dm', '', 'hi', 1)`,
	} {
		if _, err := srcDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	_ = srcDB.Close()

	sidecarCfgPath := filepath.Join(homeDir, "config.04.toml")
	bootPath := filepath.Join(homeDir, "bootstrap.toml")
	nodeDBPath := filepath.Join(homeDir, "node.sqlite3")

	// 1. Dry-run must not create config.04.toml, bootstrap.toml, or node.sqlite3.
	var dryOut, dryErr bytes.Buffer
	dryCmd := NewRootCmd(bytes.NewReader(nil), &dryOut, &dryErr)
	dryCmd.SetArgs([]string{"--home", homeDir, "--dry-run"})
	if err := dryCmd.Execute(); err != nil {
		t.Fatalf("dry-run failed: %v (stderr=%s)", err, dryErr.String())
	}
	for _, p := range []string{sidecarCfgPath, bootPath, nodeDBPath} {
		if _, statErr := os.Stat(p); !os.IsNotExist(statErr) {
			t.Fatalf("dry-run must not create %s", p)
		}
	}

	// 2. Real in-place migration creates config.04.toml + bootstrap.toml and leaves 0.3 config.toml untouched.
	var out1, errOut1 bytes.Buffer
	cmd1 := NewRootCmd(bytes.NewReader(nil), &out1, &errOut1)
	cmd1.SetArgs([]string{"--home", homeDir})
	if err := cmd1.Execute(); err != nil {
		t.Fatalf("in-place bcn-migrate failed: %v (stderr=%s)", err, errOut1.String())
	}
	origBytes, err := os.ReadFile(origCfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(origBytes) != legacyCfg {
		t.Fatalf("original 0.3 config.toml was modified during in-place migration")
	}

	// Verify 0.4 bootstrap.Load resolves config.04.toml and node.sqlite3 automatically with zero manual edits.
	boot, err := bootstrap.Load(homeDir, "")
	if err != nil {
		t.Fatalf("bootstrap.Load failed: %v", err)
	}
	if boot.ConfigSource.Type != "file" || boot.ConfigSource.Path != sidecarCfgPath {
		t.Fatalf("expected bootstrap config_source -> %s, got %+v", sidecarCfgPath, boot.ConfigSource)
	}
	if boot.DBResolver.Type != "sqlite" || boot.DBResolver.DSN != nodeDBPath {
		t.Fatalf("expected default sqlite db_resolver -> %s, got %+v", nodeDBPath, boot.DBResolver)
	}
	loadedCfg, err := (&config.FileStore{Path: boot.ConfigSource.Path}).Load()
	if err != nil {
		t.Fatalf("load config via bootstrap.toml: %v", err)
	}
	if len(loadedCfg.Agents) != 1 || loadedCfg.Agents[0].ID != "ag-inplace" || loadedCfg.Agents[0].Name != "InPlaceAgent" {
		t.Fatalf("unexpected migrated agents in config.04.toml: %+v", loadedCfg.Agents)
	}
	if !strings.Contains(out1.String(), "Bootstrap:") {
		t.Fatalf("expected Bootstrap output line, got:\n%s", out1.String())
	}

	// 3. Re-running in-place migration must remain completely idempotent and leave bootstrap.toml untouched.
	bootBefore, err := os.ReadFile(bootPath)
	if err != nil {
		t.Fatal(err)
	}
	var out2, errOut2 bytes.Buffer
	cmd2 := NewRootCmd(bytes.NewReader(nil), &out2, &errOut2)
	cmd2.SetArgs([]string{"--home", homeDir})
	if err := cmd2.Execute(); err != nil {
		t.Fatalf("idempotent re-run failed: %v (stderr=%s)", err, errOut2.String())
	}
	if !strings.Contains(out2.String(), "Agents:        0 migrated (1 skipped)") {
		t.Fatalf("expected 0 migrated (1 skipped) on re-run, got:\n%s", out2.String())
	}
	if strings.Contains(out2.String(), "Bootstrap:") {
		t.Fatalf("re-run must not report creating bootstrap.toml again:\n%s", out2.String())
	}
	bootAfter, err := os.ReadFile(bootPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(bootAfter) != string(bootBefore) {
		t.Fatalf("bootstrap.toml changed on idempotent re-run")
	}
}

func TestMigrateV03InPlacePreservesExistingBootstrapToml(t *testing.T) {
	homeDir := t.TempDir()

	legacyCfg := `
[[agents]]
id = "ag-keep"
name = "KeepBoot"
mode = "session"
  [[agents.channels]]
  id = "ch-1"
  kind = "telegram"
  [[agents.harnesses]]
  id = "h-1"
  kind = "codex"
`
	if err := os.WriteFile(filepath.Join(homeDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	customBoot := "log_level = \"debug\"\n"
	bootPath := filepath.Join(homeDir, "bootstrap.toml")
	if err := os.WriteFile(bootPath, []byte(customBoot), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	cmd := NewRootCmd(bytes.NewReader(nil), &out, &errOut)
	cmd.SetArgs([]string{"--home", homeDir})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("in-place bcn-migrate with existing bootstrap failed: %v (stderr=%s)", err, errOut.String())
	}

	gotBoot, err := os.ReadFile(bootPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBoot) != customBoot {
		t.Fatalf("existing custom bootstrap.toml was overwritten: got %q, want %q", string(gotBoot), customBoot)
	}
	if !strings.Contains(out.String(), "was left unchanged") {
		t.Fatalf("expected warning explaining existing bootstrap.toml was preserved, got:\n%s", out.String())
	}
	if _, err := os.Stat(filepath.Join(homeDir, "config.04.toml")); err != nil {
		t.Fatalf("expected sidecar config.04.toml created: %v", err)
	}
}

func TestMigrateV03CLIReportsUpdatedCountsOnIncrementalDBOnly(t *testing.T) {
	homeDir := t.TempDir()
	legacyCfg := `
[[agents]]
id = "ag-inc"
name = "IncAgent"
mode = "session"
  [[agents.channels]]
  id = "ch-1"
  kind = "telegram"
  [[agents.harnesses]]
  id = "h-1"
  kind = "codex"
`
	if err := os.WriteFile(filepath.Join(homeDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	srcDBPath := filepath.Join(homeDir, "bcn.sqlite3")
	execSrc := func(stmts ...string) {
		t.Helper()
		db, err := sql.Open("sqlite", srcDBPath)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for _, s := range stmts {
			if _, err := db.Exec(s); err != nil {
				t.Fatal(err)
			}
		}
	}
	execSrc(
		`CREATE TABLE channel_sessions (id TEXT PRIMARY KEY, channel TEXT, provider_thread_id TEXT, target_kind TEXT, following INTEGER, created_at_ms INTEGER, updated_at_ms INTEGER, agent_id TEXT, target_display_name TEXT, review TEXT)`,
		`CREATE TABLE consumer_cursors (thread_id TEXT PRIMARY KEY, delivered_through_seq INTEGER, updated_at_ms INTEGER)`,
		`CREATE TABLE messages (message_id TEXT PRIMARY KEY, seq INTEGER, direction TEXT, agent_id TEXT, thread_id TEXT, channel_session_id TEXT, channel TEXT, provider_thread_id TEXT, provider_message_id TEXT, received_at_ms INTEGER, created_at_ms INTEGER, provider_time_ms INTEGER, sender TEXT, message_type TEXT, target TEXT, target_kind TEXT, reply_to_message_id TEXT, body TEXT, mentions_agent INTEGER)`,
		`INSERT INTO channel_sessions VALUES ('th-1', 'telegram', 'dm:u1', 'dm', 1, 1000, 1500, 'ag-inc', 'Alice', 'approved')`,
		`INSERT INTO consumer_cursors VALUES ('th-1', 1, 1500)`,
		`INSERT INTO messages VALUES ('m-1', 1, 'inbound', 'ag-inc', 'th-1', 'th-1', 'telegram', 'dm:u1', 'pm-1', 1500, 1500, 1500, 'alice', 'human', 'dm:u1', 'dm', '', 'hi', 1)`,
	)

	var out1, errOut1 bytes.Buffer
	cmd1 := NewRootCmd(bytes.NewReader(nil), &out1, &errOut1)
	cmd1.SetArgs([]string{"--home", homeDir})
	if err := cmd1.Execute(); err != nil {
		t.Fatalf("initial migrate failed: %v (stderr=%s)", err, errOut1.String())
	}
	if strings.Contains(out1.String(), "updated") {
		t.Fatalf("initial migrate should not print updated count:\n%s", out1.String())
	}

	execSrc(
		`INSERT INTO messages VALUES ('m-2', 2, 'inbound', 'ag-inc', 'th-1', 'th-1', 'telegram', 'dm:u1', 'pm-2', 2500, 2500, 2500, 'alice', 'human', 'dm:u1', 'dm', '', 'second', 1)`,
		`UPDATE consumer_cursors SET delivered_through_seq = 2, updated_at_ms = 2600 WHERE thread_id = 'th-1'`,
	)

	var out2, errOut2 bytes.Buffer
	cmd2 := NewRootCmd(bytes.NewReader(nil), &out2, &errOut2)
	cmd2.SetArgs([]string{"--home", homeDir, "--db-only"})
	if err := cmd2.Execute(); err != nil {
		t.Fatalf("incremental --db-only failed: %v (stderr=%s)", err, errOut2.String())
	}
	if !strings.Contains(out2.String(), "Conversations: 0 imported, 1 updated (0 skipped)") {
		t.Fatalf("expected updated conversation count in CLI output, got:\n%s", out2.String())
	}
}
