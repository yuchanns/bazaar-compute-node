package v03_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate/internal/v03"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func TestMigrateV03ParityPreservesAddressesEnvOptionsSettingsAndSkipsWorkspaceCopyByDefault(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	// Seed a workspace file in srcDir that MUST NOT be copied by default.
	wsFile := filepath.Join(srcDir, "workspaces", "ag-1", "notes.txt")
	if err := os.MkdirAll(filepath.Dir(wsFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wsFile, []byte("workspace data"), 0o600); err != nil {
		t.Fatal(err)
	}
	attFile := filepath.Join(srcDir, "workspaces", "ag-1", "attachments", "photo.png")
	if err := os.MkdirAll(filepath.Dir(attFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(attFile, []byte("PNGDATA"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Write a 0.3 nested contrib config.toml pointing sqlite to "telegram.sqlite3", using *_env credentials + starlink bridge.
	legacyCfg := `
[[contribs]]
package = "bazaar-contrib-sqlite"
  [[contribs.enabled]]
  entry = "sqlite"
    [contribs.enabled.config]
    name = "telegram.sqlite3"

[[contribs]]
package = "bazaar-contrib-starlink"
  [[contribs.enabled]]
  entry = "starlink"
    [contribs.enabled.config]
    server = "https://bazaar.example.com"
    token_env = "STARLINK_TOKEN"
    obsolete_legacy_opt = "drop-me"

[[contribs]]
package = "bazaar-contrib-agents"
  [[contribs.enabled]]
  entry = "agents"
    [[contribs.enabled.config.agents]]
    id = "ag-1"
    name = "Kana"
    mode = "dangerous_individual"
      [[contribs.enabled.config.agents.channels]]
      id = "tg-1"
      kind = "telegram"
      token_env = "TG_BOT_TOKEN"
      unused_flag = true
      [[contribs.enabled.config.agents.harnesses]]
      id = "ag-h1"
      kind = "antigravity"
      model = "gemini-4-neon"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	// Create 0.3 SQLite DB at <srcDir>/telegram.sqlite3 (auto-detected via sqlite.config.name!).
	srcDBPath := filepath.Join(srcDir, "telegram.sqlite3")
	srcDB, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		`CREATE TABLE channel_sessions (
			id TEXT PRIMARY KEY, channel TEXT, provider_thread_id TEXT, target_kind TEXT,
			following INTEGER, created_at_ms INTEGER, updated_at_ms INTEGER,
			last_inbound_at_ms INTEGER, last_outbound_at_ms INTEGER,
			agent_id TEXT, target_display_name TEXT, target_handle TEXT, target_handle_key TEXT,
			channel_identity TEXT, review TEXT
		)`,
		`CREATE TABLE threads (
			id TEXT PRIMARY KEY, channel_session_id TEXT, workspace_id TEXT,
			created_at_ms INTEGER, updated_at_ms INTEGER, last_activity_at_ms INTEGER,
			metadata_json TEXT, agent_id TEXT
		)`,
		`CREATE TABLE consumer_cursors (thread_id TEXT PRIMARY KEY, delivered_through_seq INTEGER, updated_at_ms INTEGER)`,
		`CREATE TABLE messages (
			message_id TEXT PRIMARY KEY, seq INTEGER, direction TEXT, agent_id TEXT,
			thread_id TEXT, channel_session_id TEXT, channel TEXT, provider_thread_id TEXT,
			provider_message_id TEXT, provider_time_ms INTEGER, received_at_ms INTEGER,
			created_at_ms INTEGER, sender TEXT, sender_id TEXT, sender_display_name TEXT,
			message_type TEXT, target TEXT, target_kind TEXT, reply_to_message_id TEXT,
			body TEXT, mentions_agent INTEGER, notifies_runtime INTEGER, delivery_state TEXT,
			error_message TEXT, edit_version TEXT, edit_of_message_id TEXT, metadata_json TEXT
		)`,
		`CREATE TABLE inbound_attachments (
			attachment_id TEXT PRIMARY KEY, message_id TEXT, name TEXT, media_type TEXT,
			size_bytes INTEGER, relative_path TEXT, state TEXT, error TEXT
		)`,
		`CREATE TABLE reminders (
			reminder_id TEXT PRIMARY KEY, agent_id TEXT, owner_thread_id TEXT, anchor_message_id TEXT,
			title TEXT, state TEXT, next_fire_at_ms INTEGER, repeat_rule TEXT, timezone TEXT,
			revision INTEGER, last_occurrence_no INTEGER, last_fired_at_ms INTEGER, canceled_at_ms INTEGER,
			created_at_ms INTEGER, updated_at_ms INTEGER
		)`,
		`CREATE TABLE runtime_attempts (
			turn_id TEXT PRIMARY KEY, agent_id TEXT, session_id TEXT, client_user_message_id TEXT, started_at_ms INTEGER
		)`,
		`CREATE TABLE settings (
			agent_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, updated_at_ms INTEGER NOT NULL,
			PRIMARY KEY (agent_id, key)
		)`,
		// 1) Approved group topic conversation with trailing outbound message + provider_thread_id in threads.metadata_json.
		`INSERT INTO channel_sessions VALUES ('cs-1', 'telegram', 'telegram:999:-100123:42', 'group', 1, 1000, 3000, 2000, 3000, 'ag-1', 'Dev Topic', '', '', 'bot999', 'approved')`,
		`INSERT INTO threads VALUES ('th-1', 'cs-1', 'ws-1', 1000, 3000, 3000, '{"provider_thread_id":"agy-thread-abc","runtime":"antigravity"}', 'ag-1')`,
		`INSERT INTO consumer_cursors VALUES ('th-1', 1, 2500)`,
		`INSERT INTO messages VALUES ('m-1', 1, 'inbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', 'pm-1', 2000, 2000, NULL, 'alice', 'u1', 'Alice', 'human', '#Dev Topic:th-1', 'group', '', 'hello', 1, 1, '', '', '', '', '{}')`,
		`INSERT INTO messages VALUES ('m-2', 2, 'outbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', 'pm-2', NULL, NULL, 3000, 'Kana', '', 'Kana', 'agent', '#Dev Topic:th-1', 'group', 'm-1', 'reply', 0, 0, 'sent', '', '', '', '{}')`,
		`INSERT INTO messages VALUES ('m-handoff', 3, 'inbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', 'pm-3', 3100, 3100, NULL, 'sys', '', '', 'system', '#Dev Topic:th-1', 'group', '', 'old handoff', 0, 0, '', '', '', '', '{"system_message_kind":"handoff"}')`,
		`INSERT INTO inbound_attachments VALUES ('att-1', 'm-1', 'photo.png', 'image/png', 7, 'attachments/photo.png', 'downloaded', '')`,
		`INSERT INTO reminders VALUES ('rem-1', 'ag-1', 'th-1', 'm-1', 'Check deploy', 'scheduled', 9999000, 'daily 09:00', 'Asia/Shanghai', 2, 1, 5000, 0, 1000, 2000)`,
		`INSERT INTO runtime_attempts VALUES ('turn-1', 'ag-1', 'th-1', 'm-1', 2100)`,
		`INSERT INTO settings VALUES ('ag-1', 'review.reply', 'Pending review.', 1500)`,
		// 2) Denied Lark channel_session with NO threads/messages row (must still be preserved!).
		`INSERT INTO channel_sessions VALUES ('cs-denied', 'telegram', 'lark:bot:ou_bot:chat:oc_999:thread:0', 'group', 0, 1000, 1000, 1000, 0, 'ag-1', 'Denied Chat', '', '', 'bot999', 'denied')`,
	}
	for _, s := range stmts {
		if _, err := srcDB.Exec(s); err != nil {
			t.Fatalf("seed SQL failed (%s): %v", s, err)
		}
	}
	_ = srcDB.Close()

	installed := []v03.InstalledPlugin{
		{
			ID: "channel-telegram", Kind: "channel", StrictOptions: true,
			AllowedOptions: map[string]bool{"token": true, "tokenEnv": true},
		},
		{
			ID: "harness-antigravity", Kind: "harness", StrictOptions: true,
			AllowedOptions: map[string]bool{"model": true},
		},
		{
			ID: "bridge-starlink", Kind: "bridge", StrictOptions: true,
			AllowedOptions: map[string]bool{"server": true, "serverUrl": true, "token": true, "tokenEnv": true},
		},
	}

	// Run default migration (config + DB only; NO --copy-workspaces, NO --env-file).
	rep, err := v03.Run(ctx, v03.Options{
		FromDir:          srcDir,
		ToDir:            dstDir,
		InstalledPlugins: installed,
	})
	if err != nil {
		t.Fatalf("v03.Run failed: %v", err)
	}
	if rep.SourceSchema != "v0.3" || rep.SourceDBPath != srcDBPath {
		t.Fatalf("expected auto-detected v0.3 %s, got schema=%s path=%s", srcDBPath, rep.SourceSchema, rep.SourceDBPath)
	}
	if rep.ConversationsCreated != 2 || rep.MessagesCreated != 2 || rep.HandoffsDropped != 1 ||
		rep.AttachmentsCreated != 1 || rep.RemindersCreated != 1 || rep.AttemptsCreated != 1 ||
		rep.SettingsCreated != 2 || rep.AgentsMigrated != 1 || rep.BridgesMigrated != 1 {
		t.Fatalf("unexpected migration counts: %+v", rep)
	}
	// Default MUST NOT copy workspace or attachment files!
	if rep.WorkspaceFilesCopied != 0 || rep.AttachmentFilesCopied != 0 {
		t.Fatalf("expected zero workspace/attachment files copied by default, got ws=%d att=%d", rep.WorkspaceFilesCopied, rep.AttachmentFilesCopied)
	}
	if _, err := os.Stat(filepath.Join(dstDir, "workspaces")); !os.IsNotExist(err) {
		t.Fatal("destination workspaces directory must not be created when CopyWorkspaces is false")
	}

	// Verify migrated config.toml: idle_timeout=0, *_env preserved, strict options pruned, bridge server preserved without rewrite.
	cfg, err := config.NewFileStore(dstDir).Load()
	if err != nil {
		t.Fatalf("load migrated config: %v", err)
	}
	if len(cfg.Agents) != 1 || len(cfg.Bridges) != 1 {
		t.Fatalf("expected 1 agent and 1 bridge, got %+v", cfg)
	}
	ag := cfg.Agents[0]
	if ag.IdleTimeoutSeconds != 0 || ag.ReviewReply != "Pending review." {
		t.Fatalf("expected idle_timeout=0 and review_reply from settings, got %+v", ag)
	}
	if ag.Channels[0].PluginID != "channel-telegram" || ag.Channels[0].Options["tokenEnv"] != "TG_BOT_TOKEN" {
		t.Fatalf("expected preserved tokenEnv on channel-telegram, got %+v", ag.Channels[0])
	}
	if _, leaked := ag.Channels[0].Options["unusedFlag"]; leaked {
		t.Fatalf("expected strict-schema pruning of unusedFlag, got %+v", ag.Channels[0].Options)
	}
	br := cfg.Bridges[0]
	if br.PluginID != "bridge-starlink" || br.Options["server"] != "https://bazaar.example.com" || br.Options["tokenEnv"] != "STARLINK_TOKEN" {
		t.Fatalf("expected starlink bridge server + tokenEnv preserved without legacy BCS rewrite, got %+v", br)
	}
	if _, leaked := br.Options["obsoleteLegacyOpt"]; leaked {
		t.Fatalf("expected strict-schema pruning of obsoleteLegacyOpt, got %+v", br.Options)
	}

	// Verify destination SQLite DB: exact provider_thread_id preserved (ZERO address translation),
	// denied review status preserved, trailing-outbound cursor advanced, provider_thread setting migrated.
	dstDB, err := storage.Open(ctx, storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(dstDir, "node.sqlite3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()

	convStore := conversation.NewStore(dstDB)
	c1, err := convStore.GetConversation(ctx, "ag-1", "th-1")
	if err != nil {
		t.Fatalf("GetConversation th-1: %v", err)
	}
	if c1.ConversationKey != "telegram:999:-100123:42" || c1.ProviderTarget != "telegram:999:-100123:42" {
		t.Fatalf("expected zero address translation (exact 0.3 provider_thread_id), got key=%q providerTarget=%q", c1.ConversationKey, c1.ProviderTarget)
	}
	if c1.Kind != conversation.KindThread || c1.ChannelID != "tg-1" {
		t.Fatalf("expected thread kind & resolved channel tg-1, got kind=%q ch=%q", c1.Kind, c1.ChannelID)
	}
	if c1.DeliveredSeq != 2 || c1.LatestSeq != 2 {
		t.Fatalf("expected trailing-outbound cursor fix deliveredSeq=2 latestSeq=2, got delivered=%d latest=%d", c1.DeliveredSeq, c1.LatestSeq)
	}

	cDenied, err := convStore.GetConversation(ctx, "ag-1", "cs-denied")
	if err != nil {
		t.Fatalf("GetConversation cs-denied: %v", err)
	}
	if cDenied.ReviewStatus != conversation.ReviewDenied || cDenied.ConversationKey != "lark:bot:ou_bot:chat:oc_999:thread:0" {
		t.Fatalf("expected denied review and exact lark provider_thread_id, got %+v", cDenied)
	}

	// Verify migrated provider_thread setting in 0.4 settings table (dangerous_individual uses agent_id as actorID).
	var provThread string
	if err := dstDB.QueryRowContext(ctx, `SELECT v FROM settings WHERE agent_id = ? AND k = ?`, "ag-1", "provider_thread:ag-1:ag-h1").Scan(&provThread); err != nil {
		t.Fatalf("expected migrated provider_thread setting: %v", err)
	}
	if provThread != "agy-thread-abc" {
		t.Fatalf("expected agy-thread-abc, got %q", provThread)
	}

	// Re-running migration is 100% idempotent (0 created, all skipped).
	rep2, err := v03.Run(ctx, v03.Options{
		FromDir:          srcDir,
		ToDir:            dstDir,
		InstalledPlugins: installed,
	})
	if err != nil {
		t.Fatalf("second v03.Run failed: %v", err)
	}
	if rep2.ConversationsCreated != 0 || rep2.MessagesCreated != 0 || rep2.RemindersCreated != 0 || rep2.AttemptsCreated != 0 || rep2.SettingsCreated != 0 || rep2.AgentsMigrated != 0 || rep2.BridgesMigrated != 0 {
		t.Fatalf("expected idempotent re-run to create 0 items, got %+v", rep2)
	}

	// Explicit --env-file expands *_env into config when requested.
	envDst := t.TempDir()
	envFile := filepath.Join(srcDir, "runtime.env")
	if err := os.WriteFile(envFile, []byte("TG_BOT_TOKEN=\"123:EXPANDED\"\nSTARLINK_TOKEN=sl-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := v03.Run(ctx, v03.Options{
		FromDir:          srcDir,
		ToDir:            envDst,
		EnvFile:          envFile,
		InstalledPlugins: installed,
	}); err != nil {
		t.Fatalf("v03.Run with EnvFile failed: %v", err)
	}
	envCfg, err := config.NewFileStore(envDst).Load()
	if err != nil {
		t.Fatal(err)
	}
	if envCfg.Agents[0].Channels[0].Options["token"] != "123:EXPANDED" {
		t.Fatalf("expected expanded token when --env-file is passed, got %+v", envCfg.Agents[0].Channels[0].Options)
	}
	if envCfg.Bridges[0].Options["token"] != "sl-secret" {
		t.Fatalf("expected expanded starlink token, got %+v", envCfg.Bridges[0].Options)
	}
	if !strings.Contains(envCfg.Agents[0].ReviewReply, "Pending") {
		t.Fatalf("expected review_reply preserved, got %q", envCfg.Agents[0].ReviewReply)
	}
}

func TestMigratePreservesLegacySessionSandboxPolicyAndV02NotifiesRuntime(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	// 1. Legacy 0.3 session-mode agent with nested session.config.sandbox.policy = "danger-full-access".
	legacyCfg := `
[[contribs]]
package = "bazaar-contrib-agents"
  [[contribs.enabled]]
  entry = "agents"
    [[contribs.enabled.config.agents]]
    id = "sess-ag"
    name = "SessionAgent"
    mode = "session"
      [contribs.enabled.config.agents.session.config.sandbox]
      policy = "danger-full-access"
      [[contribs.enabled.config.agents.channels]]
      id = "tg-1"
      kind = "telegram"
      token_env = "TG_TOKEN"
      [[contribs.enabled.config.agents.harnesses]]
      id = "h-1"
      kind = "codex"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. Legacy v0.2 database with inbound_messages carrying explicit notifies_runtime = 0 and 1.
	srcDBPath := filepath.Join(srcDir, "bazaar.sqlite3")
	srcDB, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatal(err)
	}
	v02Stmts := []string{
		`CREATE TABLE consumer_cursors (session_id TEXT PRIMARY KEY, delivered_through_seq INTEGER)`,
		`CREATE TABLE inbound_messages (
			message_id TEXT PRIMARY KEY, seq INTEGER, session_id TEXT, channel_session_id TEXT,
			channel TEXT, provider_thread_id TEXT, provider_message_id TEXT,
			received_at_ms INTEGER, provider_time_ms INTEGER, sender TEXT,
			message_type TEXT, canonical_target TEXT, target_kind TEXT,
			reply_to_message_id TEXT, body TEXT, mentions_agent INTEGER,
			notifies_runtime INTEGER, metadata_json TEXT
		)`,
		`INSERT INTO consumer_cursors VALUES ('conv-silent', 0)`,
		`INSERT INTO inbound_messages VALUES ('m-silent', 1, 'conv-silent', 'conv-silent', 'telegram', 'telegram:1:-100:0', 'pm-1', 1000, 1000, 'alice', 'human', '#Group:conv-silent', 'group', '', 'ambient chatter', 0, 0, '{}')`,
		`INSERT INTO inbound_messages VALUES ('m-loud', 2, 'conv-loud', 'conv-loud', 'telegram', 'telegram:1:-200:0', 'pm-2', 2000, 2000, 'bob', 'human', '#Group2:conv-loud', 'group', '', '@bot help', 1, 1, '{}')`,
	}
	for _, s := range v02Stmts {
		if _, err := srcDB.Exec(s); err != nil {
			t.Fatalf("seed v0.2 SQL failed (%s): %v", s, err)
		}
	}
	_ = srcDB.Close()

	installed := []v03.InstalledPlugin{
		{ID: "channel-telegram", Kind: "channel", StrictOptions: true, AllowedOptions: map[string]bool{"token": true, "tokenEnv": true}},
		{ID: "harness-codex", Kind: "harness", StrictOptions: true, AllowedOptions: map[string]bool{}},
	}

	rep, err := v03.Run(ctx, v03.Options{
		FromDir:          srcDir,
		ToDir:            dstDir,
		SourceDBPath:     srcDBPath,
		InstalledPlugins: installed,
	})
	if err != nil {
		t.Fatalf("v03.Run failed: %v", err)
	}
	if rep.SourceSchema != "v0.2" {
		t.Fatalf("expected v0.2 schema, got %s", rep.SourceSchema)
	}

	cfg, err := config.NewFileStore(dstDir).Load()
	if err != nil {
		t.Fatalf("load migrated config: %v", err)
	}
	if len(cfg.Agents) != 1 || cfg.Agents[0].Mode != config.ModeSession || cfg.Agents[0].Sandbox != config.SandboxDangerFullAccess {
		t.Fatalf("expected nested session.config.sandbox.policy='danger-full-access' preserved, got %+v", cfg.Agents)
	}

	dstDB, err := storage.Open(ctx, storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(dstDir, "node.sqlite3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()

	var silentNotifies, loudNotifies int
	if err := dstDB.QueryRowContext(ctx, `SELECT notifies_runtime FROM messages WHERE id = 'm-silent'`).Scan(&silentNotifies); err != nil {
		t.Fatalf("query m-silent: %v", err)
	}
	if err := dstDB.QueryRowContext(ctx, `SELECT notifies_runtime FROM messages WHERE id = 'm-loud'`).Scan(&loudNotifies); err != nil {
		t.Fatalf("query m-loud: %v", err)
	}
	if silentNotifies != 0 || loudNotifies != 1 {
		t.Fatalf("expected m-silent notifies_runtime=0 and m-loud=1, got silent=%d loud=%d", silentNotifies, loudNotifies)
	}

	// Verify ListUnreadOwners only wakes conv-loud and NOT conv-silent!
	owners, err := conversation.NewStore(dstDB).ListUnreadOwners(ctx, "sess-ag")
	if err != nil {
		t.Fatalf("ListUnreadOwners: %v", err)
	}
	if len(owners) != 1 || owners[0].ConversationID != "conv-loud" {
		t.Fatalf("expected only conv-loud in unread owners, got %+v", owners)
	}
}
