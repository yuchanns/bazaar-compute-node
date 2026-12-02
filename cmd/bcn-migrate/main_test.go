package main

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/config"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

type stubHandler struct{}

func (stubHandler) Call(_ context.Context, cmd string, _ []any) ([]any, error) {
	if cmd == "connect" {
		return []any{map[string]any{"id": "bot1", "name": "bot1"}}, nil
	}
	if cmd == "start" {
		return []any{map[string]any{"quota": false}}, nil
	}
	return nil, nil
}

func (stubHandler) Close() error { return nil }

type staticConfigSource struct {
	path string
}

func (s staticConfigSource) Load(context.Context) ([]byte, string, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		return nil, "", err
	}
	return data, "rev1", nil
}

func (s staticConfigSource) Save(context.Context, []byte, string) (string, error) {
	return "rev1", nil
}

type sqliteResolver struct {
	db *sql.DB
}

func (r sqliteResolver) Resolve(context.Context, map[string]string) (*sql.DB, error) { return r.db, nil }
func (sqliteResolver) Rebind(q string) string                                       { return q }
func (sqliteResolver) Contains(expr string) string {
	return "instr(lower(" + expr + "), lower(?)) > 0"
}
func (sqliteResolver) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT rowid FROM message_search WHERE message_search MATCH ?)", func(term string) any {
		return `{ body } : "` + strings.ReplaceAll(term, `"`, `""`) + `"`
	}
}
func (sqliteResolver) CharLength(expr string) string { return "LENGTH(" + expr + ")" }
func (sqliteResolver) Greatest(exprs ...string) string {
	return "MAX(" + strings.Join(exprs, ", ") + ")"
}

func createLegacyV1Home(t *testing.T, home string) {
	t.Helper()
	dbPath := filepath.Join(home, "legacy.sqlite3")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, migration_name TEXT, checksum TEXT, applied_at_ms INTEGER, duration_ms INTEGER)`,
		`CREATE TABLE node_state (singleton_key INTEGER PRIMARY KEY AUTOINCREMENT, node_id TEXT, schema_version INTEGER, workspace_id TEXT, created_at_ms INTEGER, updated_at_ms INTEGER, metadata_json TEXT)`,
		`CREATE TABLE channel_sessions (id TEXT PRIMARY KEY, channel TEXT, provider_thread_id TEXT, target_kind TEXT, following INTEGER, provider_identity_ref_json TEXT, created_at_ms INTEGER, updated_at_ms INTEGER, last_inbound_at_ms INTEGER, last_outbound_at_ms INTEGER)`,
		`CREATE TABLE bcn_sessions (id TEXT PRIMARY KEY, channel_session_id TEXT, workspace_id TEXT, created_at_ms INTEGER, updated_at_ms INTEGER, last_activity_at_ms INTEGER, metadata_json TEXT)`,
		`CREATE TABLE runtime_sessions (id TEXT PRIMARY KEY, bcn_session_id TEXT, channel_session_id TEXT, runtime TEXT, runtime_version TEXT, provider_thread_id TEXT, created_at_ms INTEGER, updated_at_ms INTEGER, metadata_json TEXT)`,
		`CREATE TABLE runtime_turns (turn_id TEXT PRIMARY KEY, session_id TEXT, provider_turn_id TEXT, client_user_message_id TEXT, state TEXT, started_at_ms INTEGER, completed_at_ms INTEGER, last_event_name TEXT, error_kind TEXT, error_message TEXT, metadata_json TEXT)`,
		`CREATE TABLE inbound_messages (message_id TEXT PRIMARY KEY, seq INTEGER, session_id TEXT, channel_session_id TEXT, channel TEXT, provider_thread_id TEXT, provider_message_id TEXT, provider_time_ms INTEGER, received_at_ms INTEGER, sender TEXT, message_type TEXT, canonical_target TEXT, target_kind TEXT, reply_to_provider_message_id TEXT, body TEXT, mentions_agent INTEGER, notifies_runtime INTEGER, provider_payload_ref TEXT, metadata_json TEXT)`,
		`CREATE TABLE inbound_attachments (attachment_id TEXT PRIMARY KEY, message_id TEXT, ordinal INTEGER, name TEXT, kind TEXT, state TEXT, media_type TEXT, relative_path TEXT, size_bytes INTEGER, error TEXT)`,
		`CREATE TABLE outbound_messages (outbound_message_id TEXT PRIMARY KEY, command_id TEXT, session_id TEXT, channel_session_id TEXT, target TEXT, reply_to_message_id TEXT, body TEXT, state TEXT, fresh_check_state TEXT, snapshot_seq INTEGER, current_inbound_seq INTEGER, provider_message_id TEXT, provider_receipt_ref TEXT, created_at_ms INTEGER, provider_attempted_at_ms INTEGER, completed_at_ms INTEGER, draft_saved_at_ms INTEGER, error_kind TEXT, error_message TEXT, next_action TEXT, metadata_json TEXT)`,
		`CREATE TABLE consumer_cursors (session_id TEXT PRIMARY KEY, delivered_through_seq INTEGER, inbox_snapshot_seq INTEGER, inbox_snapshot_source TEXT, inbox_snapshot_at_ms INTEGER, last_check_at_ms INTEGER, last_read_at_ms INTEGER, updated_at_ms INTEGER)`,
		`CREATE TABLE runtime_events (event_seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, created_at_ms INTEGER, level TEXT, event_name TEXT, state TEXT, duration_ms INTEGER, node_id TEXT, channel TEXT, runtime TEXT, channel_session_id TEXT, bcn_session_id TEXT, runtime_session_id TEXT, turn_id TEXT, request_id TEXT, command_id TEXT, inbound_seq INTEGER, outbound_message_id TEXT, error_kind TEXT, error_type TEXT, error_message TEXT, traceback_ref TEXT, metadata_json TEXT)`,
		`CREATE INDEX idx_inbound_session_seq ON inbound_messages (session_id, seq)`,
		`CREATE INDEX idx_inbound_seq ON inbound_messages (seq)`,
		`CREATE INDEX idx_inbound_channel_received ON inbound_messages (channel_session_id, received_at_ms)`,
		`CREATE INDEX idx_outbound_session_created ON outbound_messages (session_id, created_at_ms)`,
		`CREATE INDEX idx_outbound_state_created ON outbound_messages (state, created_at_ms)`,
		`CREATE INDEX idx_runtime_turns_session_state ON runtime_turns (session_id, state, started_at_ms)`,
		`CREATE INDEX idx_runtime_events_session_seq ON runtime_events (bcn_session_id, event_seq)`,
		`CREATE INDEX idx_runtime_events_name_seq ON runtime_events (event_name, event_seq)`,
		`CREATE INDEX idx_runtime_events_created ON runtime_events (created_at_ms)`,
		`INSERT INTO schema_migrations VALUES (1, 'initial_node_schema', 'chk', 1000, 1)`,
		`INSERT INTO node_state (singleton_key, workspace_id) VALUES (1, 'agent-v1-preserved')`,
		`INSERT INTO channel_sessions (id, channel, provider_thread_id, target_kind, following) VALUES ('cs-1', 'telegram', 'telegram:bot1:chat1', 'dm', 1)`,
		`INSERT INTO bcn_sessions (id, channel_session_id, workspace_id) VALUES ('th-1', 'cs-1', 'agent-v1-preserved')`,
		`INSERT INTO inbound_messages (message_id, seq, session_id, channel_session_id, channel, provider_thread_id, provider_message_id, received_at_ms, sender, message_type, canonical_target, target_kind, body, mentions_agent, notifies_runtime)
		 VALUES ('msg-1', 1, 'th-1', 'cs-1', 'telegram', 'telegram:bot1:chat1', 'pm-1', 2000, 'erin', 'text', 'dm:cs-1', 'dm', 'legacy v1 hello', 1, 1)`,
		`INSERT INTO consumer_cursors (session_id, delivered_through_seq, updated_at_ms) VALUES ('th-1', 1, 2000)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			db.Close()
			t.Fatalf("seed v1 home: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	v1Cfg := `
[node]
database_name = "legacy.sqlite3"
channel = "telegram"
runtime = "codex"

[runtime]
model = "gpt-5.4"
idle_timeout = 60
`
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(v1Cfg), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestEndToEndV1HomeMigrationAnd04NodeBoot(t *testing.T) {
	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	home, err := os.MkdirTemp(base, "bcn-mig-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })

	createLegacyV1Home(t, home)

	// 1. Dry-run reports plan without altering files on disk.
	var out bytes.Buffer
	cmd := newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", home, "--dry-run"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("dry-run err = %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "[dry-run]") || !strings.Contains(out.String(), "v1 -> v6") {
		t.Fatalf("unexpected dry-run output: %s", out.String())
	}
	if _, err := os.Stat(filepath.Join(home, "legacy.sqlite3")); err != nil {
		t.Fatalf("dry-run modified legacy.sqlite3: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, "node.sqlite3")); !os.IsNotExist(err) {
		t.Fatalf("dry-run unexpectedly created node.sqlite3: %v", err)
	}

	// 2. Real migration upgrades config (v1->v6), upgrades DB (v1->latest), and renames to node.sqlite3.
	out.Reset()
	cmd = newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", home})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("migrate err = %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "v1 -> v6") || !strings.Contains(out.String(), "Database renamed:") {
		t.Fatalf("unexpected migrate output: %s", out.String())
	}
	if _, err := os.Stat(filepath.Join(home, "legacy.sqlite3")); !os.IsNotExist(err) {
		t.Fatalf("legacy.sqlite3 still exists after rename: %v", err)
	}
	nodeDBPath := filepath.Join(home, "node.sqlite3")
	if _, err := os.Stat(nodeDBPath); err != nil {
		t.Fatalf("node.sqlite3 missing: %v", err)
	}

	cfgBytes, err := os.ReadFile(filepath.Join(home, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := config.Parse(cfgBytes)
	if err != nil {
		t.Fatalf("0.4 config.Parse failed on migrated config: %v\n%s", err, cfgBytes)
	}
	if len(parsed.Agents) != 1 || parsed.Agents[0].ID != "agent-v1-preserved" {
		t.Fatalf("migrated agent lost v1 workspace_id: %+v", parsed.Agents)
	}

	// 3. Boot a real 0.4 bcn.Node against the migrated config.toml and node.sqlite3!
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(nodeDBPath)+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	tgPlugin := &bcn.GoPlugin{
		Name: "telegram",
		Kind: bcn.KindChannel,
		New: func(context.Context, bcn.Instance, bcn.Peer) (bcn.Handler, error) {
			return stubHandler{}, nil
		},
	}
	codexPlugin := &bcn.GoPlugin{
		Name: "codex",
		Kind: bcn.KindHarness,
		New: func(context.Context, bcn.Instance, bcn.Peer) (bcn.Handler, error) {
			return stubHandler{}, nil
		},
	}
	t.Setenv("BCN_TELEGRAM_BOT_TOKEN", "test-token")

	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(staticConfigSource{path: filepath.Join(home, "config.toml")}),
		bcn.WithDatabase(sqliteResolver{db: db}, sqliteResolver{db: db}),
		bcn.WithPlugin(tgPlugin, codexPlugin),
	)
	if err != nil {
		t.Fatalf("0.4 bcn.New failed on migrated home: %v", err)
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- node.Run(runCtx) }()

	ep := ipc.Endpoint(home)
	deadline := time.Now().Add(15 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		val, err := ipc.Call(runCtx, ep, ipc.Request{Service: "system-service-readiness", Method: "ready"})
		if err == nil {
			if ok, _ := val.(bool); ok {
				ready = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		cancelRun()
		<-runDone
		_ = node.Close()
		t.Fatal("0.4 node did not become ready on migrated home")
	}

	// Verify 0.4 reads the migrated v1 historical message through .db + conversation remote!
	hist, err := ipc.Call(runCtx, ep, ipc.Request{
		Service: "conversation",
		Method:  "history",
		Args:    []any{"agent-v1-preserved", "th-1"},
	})
	if err != nil {
		cancelRun()
		<-runDone
		_ = node.Close()
		t.Fatalf("0.4 conversation.history failed on migrated DB: %v", err)
	}
	histMap, _ := hist.(map[string]any)
	msgs, _ := histMap["messages"].([]any)
	if len(msgs) != 1 {
		cancelRun()
		<-runDone
		_ = node.Close()
		t.Fatalf("migrated history messages = %+v, want 1 message", hist)
	}
	firstMsg, _ := msgs[0].(map[string]any)
	if firstMsg["body"] != "legacy v1 hello" {
		cancelRun()
		<-runDone
		_ = node.Close()
		t.Fatalf("migrated history body = %v, want legacy v1 hello", firstMsg["body"])
	}

	cancelRun()
	if err := <-runDone; err != nil {
		_ = node.Close()
		t.Fatalf("0.4 node.Run failed: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("0.4 node.Close failed: %v", err)
	}

	// 4. Re-running bcn-migrate on already-migrated home is idempotent.
	out.Reset()
	cmd = newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", home})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("second migrate err = %v", err)
	}
	if !strings.Contains(out.String(), "already v6") || !strings.Contains(out.String(), "already up to date") {
		t.Fatalf("second migrate output = %s", out.String())
	}
}

func TestRefusesToOverwriteExistingNodeSQLiteAndStandaloneDB(t *testing.T) {
	home := t.TempDir()
	createLegacyV1Home(t, home)
	if err := os.WriteFile(filepath.Join(home, "node.sqlite3"), []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	cmd := newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", home})
	if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("overwrite collision err = %v, want already exists", err)
	}

	// Standalone --db migrates only that database without touching default home.
	standaloneDir := t.TempDir()
	createLegacyV1Home(t, standaloneDir)
	standaloneDB := filepath.Join(standaloneDir, "legacy.sqlite3")
	out.Reset()
	cmd = newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--db", standaloneDB})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("standalone --db err = %v\n%s", err, out.String())
	}
	// Config in standaloneDir was not touched because only --db was specified.
	rawCfg, _ := os.ReadFile(filepath.Join(standaloneDir, "config.toml"))
	if strings.Contains(string(rawCfg), `version = "6"`) {
		t.Fatalf("standalone --db unexpectedly modified config.toml")
	}

	// Verify WAL sidecar (-wal/-shm) preservation and cleanup on rename.
	walHome := t.TempDir()
	walDB := filepath.Join(walHome, "bcn.sqlite3")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(walDB)+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE contrib_schema_migrations (package TEXT, version INTEGER, name TEXT, applied_at_ms INTEGER, duration_ms INTEGER, PRIMARY KEY (package, version))`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE contrib_schema_tables (name TEXT PRIMARY KEY, package TEXT)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	// Hold a read tx while writing so WAL frames stay in bcn.sqlite3-wal, then copy raw files to simulate a live snapshot.
	copyHome := t.TempDir()
	readTx, err := db.Begin()
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	var dummy int
	_ = readTx.QueryRow(`SELECT COUNT(*) FROM contrib_schema_migrations`).Scan(&dummy)
	// Write via a second connection while readTx holds a WAL snapshot.
	db2, err := sql.Open("sqlite", "file:"+filepath.ToSlash(walDB)+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		readTx.Rollback()
		db.Close()
		t.Fatal(err)
	}
	if _, err := db2.Exec(`CREATE TABLE sample_wal (k TEXT PRIMARY KEY); INSERT INTO sample_wal VALUES ('in-wal-only')`); err != nil {
		db2.Close()
		readTx.Rollback()
		db.Close()
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if data, err := os.ReadFile(walDB + suffix); err == nil {
			if err := os.WriteFile(filepath.Join(copyHome, "bcn.sqlite3"+suffix), data, 0o600); err != nil {
				db2.Close()
				readTx.Rollback()
				db.Close()
				t.Fatal(err)
			}
		}
	}
	db2.Close()
	_ = readTx.Rollback()
	db.Close()

	if _, err := os.Stat(filepath.Join(copyHome, "bcn.sqlite3-wal")); err != nil {
		t.Fatalf("expected bcn.sqlite3-wal in snapshot copy: %v", err)
	}
	out.Reset()
	cmd = newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", copyHome})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("WAL snapshot migrate err = %v\n%s", err, out.String())
	}
	for _, oldFile := range []string{"bcn.sqlite3", "bcn.sqlite3-wal", "bcn.sqlite3-shm"} {
		if _, err := os.Stat(filepath.Join(copyHome, oldFile)); !os.IsNotExist(err) {
			t.Fatalf("leftover %s after rename: %v", oldFile, err)
		}
	}
	migratedDB, err := sql.Open("sqlite", "file:"+filepath.ToSlash(filepath.Join(copyHome, "node.sqlite3")))
	if err != nil {
		t.Fatal(err)
	}
	defer migratedDB.Close()
	var walVal string
	if err := migratedDB.QueryRow(`SELECT k FROM sample_wal`).Scan(&walVal); err != nil || walVal != "in-wal-only" {
		t.Fatalf("WAL-only row lost during migrate/rename: val=%q err=%v", walVal, err)
	}
}

func TestV1ConfigWriteFailurePreservesWorkspaceIDAcrossRetry(t *testing.T) {
	// Place v1 config in a separate directory so we can fail config writes while the DB dir stays writable.
	home := t.TempDir()
	cfgDir := t.TempDir()
	createLegacyV1Home(t, home)

	v1CfgBytes, err := os.ReadFile(filepath.Join(home, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(home, "config.toml")); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(cfgDir, "config.toml")
	if err := os.WriteFile(cfgPath, v1CfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Make config write fail on first attempt while keeping config readable.
	if runtime.GOOS == "windows" {
		if err := os.Chmod(cfgPath, 0o444); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(cfgPath, 0o600) })
	} else if os.Geteuid() != 0 {
		if err := os.Chmod(cfgDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(cfgDir, 0o700) })
	}

	if runtime.GOOS == "windows" || os.Geteuid() != 0 {
		var out bytes.Buffer
		cmd := newRootCommand()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs([]string{"--home", home, "--config", cfgPath})
		if err := cmd.Execute(); err == nil {
			t.Fatalf("expected config write failure, got nil\n%s", out.String())
		}

		// Legacy DB must still retain node_state (SQL migration v13 did not run before config persisted)
		// and the rename must have been rolled back.
		legacyDB := filepath.Join(home, "legacy.sqlite3")
		if _, err := os.Stat(legacyDB); err != nil {
			t.Fatalf("legacy.sqlite3 was not restored after config write failure: %v", err)
		}
		db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(legacyDB)+"?mode=ro")
		if err != nil {
			t.Fatal(err)
		}
		var wsID string
		err = db.QueryRow(`SELECT workspace_id FROM node_state WHERE singleton_key = 1`).Scan(&wsID)
		_ = db.Close()
		if err != nil || wsID != "agent-v1-preserved" {
			t.Fatalf("node_state.workspace_id lost after failed config write: wsID=%q err=%v", wsID, err)
		}

		// Restore write permission and retry: identity and historical data must both match.
		if runtime.GOOS == "windows" {
			if err := os.Chmod(cfgPath, 0o600); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := os.Chmod(cfgDir, 0o700); err != nil {
				t.Fatal(err)
			}
		}
	}

	var out bytes.Buffer
	cmd := newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", home, "--config", cfgPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("retry migrate err = %v\n%s", err, out.String())
	}

	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := config.Parse(rawCfg)
	if err != nil || len(parsed.Agents) != 1 || parsed.Agents[0].ID != "agent-v1-preserved" {
		t.Fatalf("retried v1 config lost agent id: parsed=%+v err=%v", parsed, err)
	}
	nodeDB := filepath.Join(home, "node.sqlite3")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(nodeDB)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var msgAgent string
	if err := db.QueryRow(`SELECT agent_id FROM messages WHERE message_id = 'msg-1'`).Scan(&msgAgent); err != nil || msgAgent != "agent-v1-preserved" {
		t.Fatalf("migrated message agent_id = %q err=%v, want agent-v1-preserved", msgAgent, err)
	}

	// Also verify recovery if process stopped right after renaming legacy.sqlite3 -> node.sqlite3
	// before config.toml was rewritten.
	interruptedHome := t.TempDir()
	createLegacyV1Home(t, interruptedHome)
	if err := os.Rename(filepath.Join(interruptedHome, "legacy.sqlite3"), filepath.Join(interruptedHome, "node.sqlite3")); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	cmd = newRootCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--home", interruptedHome})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("interrupted rename recovery err = %v\n%s", err, out.String())
	}
	recoveredRaw, err := os.ReadFile(filepath.Join(interruptedHome, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	recoveredCfg, err := config.Parse(recoveredRaw)
	if err != nil || len(recoveredCfg.Agents) != 1 || recoveredCfg.Agents[0].ID != "agent-v1-preserved" {
		t.Fatalf("interrupted rename recovery lost workspace_id: %+v err=%v", recoveredCfg, err)
	}
}
