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
		rep.SettingsCreated != 1 || rep.AgentsMigrated != 1 || rep.BridgesMigrated != 1 {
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
	dstDB, err := v03.OpenSQLite(ctx, filepath.Join(dstDir, "node.sqlite3"))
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
	if rep2.ConversationsCreated != 0 || rep2.ConversationsUpdated != 0 ||
		rep2.MessagesCreated != 0 || rep2.MessagesUpdated != 0 ||
		rep2.AttachmentsCreated != 0 || rep2.AttachmentsUpdated != 0 ||
		rep2.RemindersCreated != 0 || rep2.RemindersUpdated != 0 ||
		rep2.AttemptsCreated != 0 ||
		rep2.SettingsCreated != 0 || rep2.SettingsUpdated != 0 ||
		rep2.AgentsMigrated != 0 || rep2.BridgesMigrated != 0 {
		t.Fatalf("expected idempotent re-run to create and update 0 items, got %+v", rep2)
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

	dstDB, err := v03.OpenSQLite(ctx, filepath.Join(dstDir, "node.sqlite3"))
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

func TestMigrateV03IncrementalDBSyncUpdatesCursorsRemindersSettingsAndNeverRegresses(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	legacyCfg := `
[[agents]]
id = "ag-1"
name = "Kana"
mode = "dangerous_individual"
  [[agents.channels]]
  id = "tg-1"
  kind = "telegram"
  token_env = "TG_TOKEN"
  [[agents.harnesses]]
  id = "ag-h1"
  kind = "antigravity"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	srcDBPath := filepath.Join(srcDir, "bcn.sqlite3")
	execSrc := func(stmts ...string) {
		t.Helper()
		db, err := sql.Open("sqlite", srcDBPath)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for _, s := range stmts {
			if _, err := db.Exec(s); err != nil {
				t.Fatalf("src SQL failed (%s): %v", s, err)
			}
		}
	}

	execSrc(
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
		`CREATE TABLE settings (
			agent_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, updated_at_ms INTEGER NOT NULL,
			PRIMARY KEY (agent_id, key)
		)`,
		// 1) Active conversation that will receive read messages + outbound reply before cutover.
		`INSERT INTO channel_sessions VALUES ('cs-1', 'telegram', 'telegram:999:-100123:42', 'group', 1, 1000, 2000, 1500, 2000, 'ag-1', 'Old Topic', '', '', 'bot999', 'approved')`,
		`INSERT INTO threads VALUES ('th-1', 'cs-1', 'ws-1', 1000, 2000, 2000, '{"provider_thread_id":"thread-v1","runtime":"antigravity"}', 'ag-1')`,
		`INSERT INTO consumer_cursors VALUES ('th-1', 1, 1600)`,
		`INSERT INTO messages VALUES ('m-1', 1, 'inbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', 'pm-1', 1500, 1500, NULL, 'alice', 'u1', 'Alice', 'human', '#Old Topic:th-1', 'group', '', 'first', 1, 1, '', '', '', '', '{}')`,
		`INSERT INTO messages VALUES ('m-2', 2, 'outbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', '', NULL, NULL, 2000, 'Kana', '', 'Kana', 'agent', '#Old Topic:th-1', 'group', 'm-1', 'queued reply', 0, 0, 'queued', '', '', '', '{}')`,
		`INSERT INTO inbound_attachments VALUES ('att-1', 'm-1', 'doc.txt', 'text/plain', 0, '', 'pending', '')`,
		// 2) Conversation that will receive a genuinely unread message before cutover.
		`INSERT INTO channel_sessions VALUES ('cs-2', 'telegram', 'telegram:999:u2', 'dm', 1, 1000, 1500, 1500, 0, 'ag-1', 'Bob', 'bob', 'bob', 'bot999', 'approved')`,
		`INSERT INTO threads VALUES ('th-unread', 'cs-2', 'ws-1', 1000, 1500, 1500, '{}', 'ag-1')`,
		`INSERT INTO consumer_cursors VALUES ('th-unread', 3, 1600)`,
		`INSERT INTO messages VALUES ('m-u1', 3, 'inbound', 'ag-1', 'th-unread', 'cs-2', 'telegram', 'telegram:999:u2', 'pm-u1', 1500, 1500, NULL, 'bob', 'u2', 'Bob', 'human', 'dm:@bob', 'dm', '', 'hi', 1, 1, '', '', '', '', '{}')`,
		// 3) Conversation whose cursor advances WITHOUT new messages or updated_at_ms bump.
		`INSERT INTO channel_sessions VALUES ('cs-3', 'telegram', 'telegram:999:u3', 'dm', 1, 1000, 1500, 1500, 0, 'ag-1', 'Carol', 'carol', 'carol', 'bot999', 'approved')`,
		`INSERT INTO threads VALUES ('th-cursor', 'cs-3', 'ws-1', 1000, 1500, 1500, '{}', 'ag-1')`,
		`INSERT INTO consumer_cursors VALUES ('th-cursor', 0, 1000)`,
		`INSERT INTO messages VALUES ('m-c1', 4, 'inbound', 'ag-1', 'th-cursor', 'cs-3', 'telegram', 'telegram:999:u3', 'pm-c1', 1500, 1500, NULL, 'carol', 'u3', 'Carol', 'human', 'dm:@carol', 'dm', '', 'ping', 1, 1, '', '', '', '', '{}')`,
		// 4) Pending chat that gets approved & unfollowed before cutover.
		`INSERT INTO channel_sessions VALUES ('cs-pending', 'telegram', 'telegram:999:u4', 'dm', 1, 1000, 1000, 1000, 0, 'ag-1', 'Dave', 'dave', 'dave', 'bot999', 'pending')`,
		// 5) Reminders that fire / get canceled before cutover.
		`INSERT INTO reminders VALUES ('rem-fire', 'ag-1', 'th-1', 'm-1', 'Wait deploy', 'scheduled', 5000, '', 'UTC', 1, 0, 0, 0, 1000, 2000)`,
		`INSERT INTO reminders VALUES ('rem-cancel', 'ag-1', 'th-1', 'm-1', 'Old check', 'scheduled', 9000, '', 'UTC', 1, 0, 0, 0, 1000, 2000)`,
		// 6) Non-review.reply setting updated later on 0.3 (review.reply lives in AgentConfig.ReviewReply, F84).
		`INSERT INTO settings VALUES ('ag-1', 'review.reply', 'v1', 2000)`,
		`INSERT INTO settings VALUES ('ag-1', 'custom.pref', 'v1', 2000)`,
	)

	// Run 1: initial full migration while 0.3 is still running.
	rep1, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir})
	if err != nil {
		t.Fatalf("initial v03.Run failed: %v", err)
	}
	if rep1.ConversationsCreated != 4 || rep1.MessagesCreated != 4 || rep1.RemindersCreated != 2 {
		t.Fatalf("unexpected initial report: %+v", rep1)
	}

	// Simulate continued 0.3 activity between initial migration and final cutover.
	execSrc(
		// th-1 receives seq 5 (read) + seq 6 (outbound reply), finishes m-2 & att-1, renames topic, rotates provider_thread.
		`INSERT INTO messages VALUES ('m-3', 5, 'inbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', 'pm-3', 3500, 3500, NULL, 'alice', 'u1', 'Alice', 'human', '#New Topic:th-1', 'group', '', 'second', 1, 1, '', '', '', '', '{}')`,
		`INSERT INTO messages VALUES ('m-4', 6, 'outbound', 'ag-1', 'th-1', 'cs-1', 'telegram', 'telegram:999:-100123:42', 'pm-4', NULL, NULL, 4000, 'Kana', '', 'Kana', 'agent', '#New Topic:th-1', 'group', 'm-3', 'done', 0, 0, 'sent', '', '', '', '{}')`,
		`UPDATE consumer_cursors SET delivered_through_seq = 5, updated_at_ms = 3600 WHERE thread_id = 'th-1'`,
		`UPDATE channel_sessions SET target_display_name = 'New Topic', updated_at_ms = 4000, last_inbound_at_ms = 3500, last_outbound_at_ms = 4000 WHERE id = 'cs-1'`,
		`UPDATE threads SET updated_at_ms = 4500, metadata_json = '{"provider_thread_id":"thread-v2","runtime":"antigravity"}' WHERE id = 'th-1'`,
		`UPDATE messages SET delivery_state = 'sent', provider_message_id = 'pm-2' WHERE message_id = 'm-2'`,
		`UPDATE inbound_attachments SET state = 'downloaded', relative_path = 'attachments/doc.txt', size_bytes = 42 WHERE attachment_id = 'att-1'`,
		// th-unread receives seq 7 UNREAD (cursor remains 3).
		`INSERT INTO messages VALUES ('m-u2', 7, 'inbound', 'ag-1', 'th-unread', 'cs-2', 'telegram', 'telegram:999:u2', 'pm-u2', 4100, 4100, NULL, 'bob', 'u2', 'Bob', 'human', 'dm:@bob', 'dm', '', 'still unread', 1, 1, '', '', '', '', '{}')`,
		// th-cursor advances cursor only (no new messages, no updated_at_ms change).
		`UPDATE consumer_cursors SET delivered_through_seq = 4, updated_at_ms = 4200 WHERE thread_id = 'th-cursor'`,
		// cs-pending is approved and unfollowed.
		`UPDATE channel_sessions SET review = 'approved', following = 0, updated_at_ms = 4300 WHERE id = 'cs-pending'`,
		// rem-fire fires, rem-cancel is canceled, rem-new is scheduled.
		`UPDATE reminders SET state = 'fired', revision = 2, last_occurrence_no = 1, last_fired_at_ms = 5001, updated_at_ms = 5001 WHERE reminder_id = 'rem-fire'`,
		`UPDATE reminders SET state = 'canceled', revision = 2, canceled_at_ms = 5100, updated_at_ms = 5100 WHERE reminder_id = 'rem-cancel'`,
		`INSERT INTO reminders VALUES ('rem-new', 'ag-1', 'th-1', 'm-3', 'Post cutover check', 'scheduled', 8000, '', 'UTC', 1, 0, 0, 0, 5200, 5200)`,
		// custom.pref updated.
		`UPDATE settings SET value = 'v2', updated_at_ms = 5300 WHERE agent_id = 'ag-1' AND key = 'custom.pref'`,
	)

	// Run 2: final incremental --db-only catch-up before starting 0.4.
	rep2, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir, DBOnly: true})
	if err != nil {
		t.Fatalf("incremental v03.Run failed: %v", err)
	}
	if rep2.ConversationsCreated != 0 || rep2.ConversationsUpdated != 4 || rep2.ConversationsSkipped != 0 {
		t.Fatalf("expected 0 created / 4 updated / 0 skipped conversations, got %+v", rep2)
	}
	if rep2.MessagesCreated != 3 || rep2.MessagesUpdated != 1 || rep2.MessagesSkipped != 3 {
		t.Fatalf("expected 3 created / 1 updated / 3 skipped messages, got %+v", rep2)
	}
	if rep2.AttachmentsCreated != 0 || rep2.AttachmentsUpdated != 1 || rep2.AttachmentsSkipped != 0 {
		t.Fatalf("expected 1 updated attachment, got %+v", rep2)
	}
	if rep2.RemindersCreated != 1 || rep2.RemindersUpdated != 2 || rep2.RemindersSkipped != 0 {
		t.Fatalf("expected 1 created / 2 updated reminders, got %+v", rep2)
	}
	if rep2.SettingsCreated != 0 || rep2.SettingsUpdated != 2 || rep2.SettingsSkipped != 0 {
		t.Fatalf("expected 2 updated settings (custom.pref + provider_thread), got %+v", rep2)
	}

	dstDB, err := v03.OpenSQLite(ctx, filepath.Join(dstDir, "node.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()

	convStore := conversation.NewStore(dstDB)
	th1, err := convStore.GetConversation(ctx, "ag-1", "th-1")
	if err != nil || th1 == nil {
		t.Fatalf("GetConversation th-1: %v", err)
	}
	if th1.DeliveredSeq != 6 || th1.LatestSeq != 6 || th1.DisplayName != "New Topic" || th1.Target != "#New Topic:th-1" {
		t.Fatalf("unexpected th-1 after incremental sync: %+v", th1)
	}
	thUnread, err := convStore.GetConversation(ctx, "ag-1", "th-unread")
	if err != nil || thUnread == nil {
		t.Fatalf("GetConversation th-unread: %v", err)
	}
	if thUnread.DeliveredSeq != 3 || thUnread.LatestSeq != 7 {
		t.Fatalf("expected th-unread delivered=3 latest=7, got %+v", thUnread)
	}
	thCursor, err := convStore.GetConversation(ctx, "ag-1", "th-cursor")
	if err != nil || thCursor == nil {
		t.Fatalf("GetConversation th-cursor: %v", err)
	}
	if thCursor.DeliveredSeq != 4 || thCursor.LatestSeq != 4 {
		t.Fatalf("expected th-cursor delivered=4 latest=4, got %+v", thCursor)
	}
	csPending, err := convStore.GetConversation(ctx, "ag-1", "cs-pending")
	if err != nil || csPending == nil {
		t.Fatalf("GetConversation cs-pending: %v", err)
	}
	if csPending.ReviewStatus != conversation.ReviewApproved || csPending.Following {
		t.Fatalf("expected cs-pending approved & following=false, got %+v", csPending)
	}

	// Only th-unread should wake on 0.4 boot (th-1 and th-cursor MUST NOT replay read messages!).
	owners, err := convStore.ListUnreadOwners(ctx, "ag-1")
	if err != nil {
		t.Fatalf("ListUnreadOwners: %v", err)
	}
	if len(owners) != 1 || owners[0].ConversationID != "th-unread" {
		t.Fatalf("expected only th-unread in unread owners, got %+v", owners)
	}

	// Verify updated outbound message, attachment, reminders, and settings.
	m2, err := convStore.GetMessage(ctx, "ag-1", "m-2")
	if err != nil || m2 == nil || m2.DeliveryState != "sent" || m2.ProviderMsgID != "pm-2" {
		t.Fatalf("expected m-2 updated to sent/pm-2, got %+v err=%v", m2, err)
	}
	m1, err := convStore.GetMessage(ctx, "ag-1", "m-1")
	if err != nil || m1 == nil || len(m1.Attachments) != 1 || m1.Attachments[0].Status != "ready" || m1.Attachments[0].SizeBytes != 42 {
		t.Fatalf("expected att-1 updated and normalized to ready/42, got %+v err=%v", m1, err)
	}
	var fireStatus, cancelStatus, newStatus string
	if err := dstDB.QueryRowContext(ctx, `SELECT status FROM reminders WHERE id = 'rem-fire'`).Scan(&fireStatus); err != nil {
		t.Fatal(err)
	}
	if err := dstDB.QueryRowContext(ctx, `SELECT status FROM reminders WHERE id = 'rem-cancel'`).Scan(&cancelStatus); err != nil {
		t.Fatal(err)
	}
	if err := dstDB.QueryRowContext(ctx, `SELECT status FROM reminders WHERE id = 'rem-new'`).Scan(&newStatus); err != nil {
		t.Fatal(err)
	}
	if fireStatus != "fired" || cancelStatus != "canceled" || newStatus != "scheduled" {
		t.Fatalf("unexpected reminder statuses: fire=%q cancel=%q new=%q", fireStatus, cancelStatus, newStatus)
	}
	var customPref, provThread string
	if err := dstDB.QueryRowContext(ctx, `SELECT v FROM settings WHERE agent_id = 'ag-1' AND k = 'custom.pref'`).Scan(&customPref); err != nil {
		t.Fatal(err)
	}
	if err := dstDB.QueryRowContext(ctx, `SELECT v FROM settings WHERE agent_id = 'ag-1' AND k = 'provider_thread:ag-1:ag-h1'`).Scan(&provThread); err != nil {
		t.Fatal(err)
	}
	if customPref != "v2" || provThread != "thread-v2" {
		t.Fatalf("unexpected settings after incremental sync: custom.pref=%q provider_thread=%q", customPref, provThread)
	}
	// F84: review.reply MUST NOT be duplicated into DB settings where it would shadow AgentConfig.ReviewReply.
	var reviewSettingCount int
	if err := dstDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE agent_id = 'ag-1' AND k = 'review.reply'`).Scan(&reviewSettingCount); err != nil {
		t.Fatal(err)
	}
	if reviewSettingCount != 0 {
		t.Fatalf("expected review.reply absent from DB settings (F84), got count=%d", reviewSettingCount)
	}

	// Run 3: unchanged re-run must be 100% no-op (0 created, 0 updated).
	rep3, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir, DBOnly: true})
	if err != nil {
		t.Fatalf("unchanged re-run failed: %v", err)
	}
	if rep3.ConversationsCreated != 0 || rep3.ConversationsUpdated != 0 ||
		rep3.MessagesCreated != 0 || rep3.MessagesUpdated != 0 ||
		rep3.AttachmentsCreated != 0 || rep3.AttachmentsUpdated != 0 ||
		rep3.RemindersCreated != 0 || rep3.RemindersUpdated != 0 ||
		rep3.SettingsCreated != 0 || rep3.SettingsUpdated != 0 {
		t.Fatalf("expected unchanged re-run to create/update 0 items, got %+v", rep3)
	}

	// Run 4: simulate 0.4 advancing ahead of 0.3; accidental re-run MUST NOT regress 0.4 state.
	for _, stmt := range []string{
		`UPDATE conversations SET delivered_seq = 10, latest_seq = 10, display_name = '0.4 Renamed', updated_at = 99999 WHERE id = 'th-1'`,
		`UPDATE reminders SET status = 'canceled', revision = 5, canceled_at = 99999, updated_at = 99999 WHERE id = 'rem-new'`,
		`UPDATE settings SET v = 'thread-v4', updated_at = 99999 WHERE agent_id = 'ag-1' AND k = 'provider_thread:ag-1:ag-h1'`,
	} {
		if _, err := dstDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("advance 0.4 state (%s): %v", stmt, err)
		}
	}
	rep4, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir, DBOnly: true})
	if err != nil {
		t.Fatalf("re-run after 0.4 progress failed: %v", err)
	}
	if rep4.ConversationsUpdated != 0 || rep4.RemindersUpdated != 0 || rep4.SettingsUpdated != 0 {
		t.Fatalf("expected stale source re-run to update 0 items, got %+v", rep4)
	}
	th1After, err := convStore.GetConversation(ctx, "ag-1", "th-1")
	if err != nil || th1After == nil {
		t.Fatal(err)
	}
	if th1After.DeliveredSeq != 10 || th1After.LatestSeq != 10 || th1After.DisplayName != "0.4 Renamed" {
		t.Fatalf("0.4 conversation state regressed: %+v", th1After)
	}
	if err := dstDB.QueryRowContext(ctx, `SELECT status FROM reminders WHERE id = 'rem-new'`).Scan(&newStatus); err != nil {
		t.Fatal(err)
	}
	if newStatus != "canceled" {
		t.Fatalf("0.4 reminder state regressed: got %q", newStatus)
	}
	if err := dstDB.QueryRowContext(ctx, `SELECT v FROM settings WHERE agent_id = 'ag-1' AND k = 'provider_thread:ag-1:ag-h1'`).Scan(&provThread); err != nil {
		t.Fatal(err)
	}
	if provThread != "thread-v4" {
		t.Fatalf("0.4 setting regressed: got %q", provThread)
	}
}

func TestMigrateV02MissingTimestampsDoNotOverwriteDestinationOnRerun(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	legacyCfg := `
[[agents]]
id = "ag-v02"
name = "LegacyV02"
mode = "session"
  [[agents.channels]]
  id = "ch-1"
  kind = "telegram"
  [[agents.harnesses]]
  id = "h-1"
  kind = "codex"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	srcDBPath := filepath.Join(srcDir, "bazaar.sqlite3")
	srcDB, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE consumer_cursors (session_id TEXT PRIMARY KEY, delivered_through_seq INTEGER)`,
		`CREATE TABLE inbound_messages (
			message_id TEXT PRIMARY KEY, seq INTEGER, session_id TEXT, channel_session_id TEXT,
			channel TEXT, provider_thread_id TEXT, provider_message_id TEXT,
			received_at_ms INTEGER, provider_time_ms INTEGER, sender TEXT,
			message_type TEXT, canonical_target TEXT, target_kind TEXT,
			reply_to_message_id TEXT, body TEXT, mentions_agent INTEGER,
			notifies_runtime INTEGER, metadata_json TEXT
		)`,
		`INSERT INTO consumer_cursors VALUES ('conv-notime', 1)`,
		`INSERT INTO inbound_messages VALUES ('m-notime', 1, 'conv-notime', 'conv-notime', 'telegram', 'telegram:1:-100:0', 'pm-1', 0, 0, 'alice', 'human', '#Group:conv-notime', 'group', '', 'hello', 1, 1, '{}')`,
	} {
		if _, err := srcDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	_ = srcDB.Close()

	if _, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir, SourceDBPath: srcDBPath}); err != nil {
		t.Fatalf("initial v0.2 run failed: %v", err)
	}

	dstDB, err := v03.OpenSQLite(ctx, filepath.Join(dstDir, "node.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()

	// Record a 0.4 review denial and unfollow decision with a lower timestamp than current wall clock
	// to prove synthetic v0.2 fallback timestamps never trigger an update on rerun.
	if _, err := dstDB.ExecContext(ctx, `UPDATE conversations SET review_status = 'denied', following = 0, updated_at = 1000 WHERE id = 'conv-notime'`); err != nil {
		t.Fatal(err)
	}

	rep2, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir, SourceDBPath: srcDBPath, DBOnly: true})
	if err != nil {
		t.Fatalf("rerun v0.2 failed: %v", err)
	}
	if rep2.ConversationsUpdated != 0 || rep2.ConversationsSkipped != 1 {
		t.Fatalf("expected 0 updated / 1 skipped for unchanged timestamp-less v0.2 conversation, got %+v", rep2)
	}
	conv, err := conversation.NewStore(dstDB).GetConversation(ctx, "ag-v02", "conv-notime")
	if err != nil || conv == nil {
		t.Fatalf("GetConversation: %v", err)
	}
	if conv.ReviewStatus != conversation.ReviewDenied || conv.Following || conv.UpdatedAt != 1000 {
		t.Fatalf("synthetic v0.2 timestamp overwrote 0.4 decision: %+v", conv)
	}
}

func TestMigrateWeComConfigAndTopicConversations(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	legacyCfg := `
[[contribs]]
package = "bazaar-compute-node"
[[contribs.enabled]]
entry = "agent"
[contribs.enabled.config]
[[contribs.enabled.config.agents]]
id = "cloud"
name = "Cloud"
mode = "dangerous_individual"
  [[contribs.enabled.config.agents.channel]]
  kind = "wecom"
  bot_id = "aib_test_1"
  secret_env = "WECOM_BOT_SECRET"
  websocket_url = "wss://openws.work.weixin.qq.com"
  [[contribs.enabled.config.agents.harness]]
  kind = "codex"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	srcDBPath := filepath.Join(srcDir, "bcn.sqlite3")
	srcDB, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE channel_sessions (
			id TEXT PRIMARY KEY,
			agent_id TEXT,
			channel TEXT,
			provider_thread_id TEXT,
			target_kind TEXT,
			following INTEGER,
			review TEXT,
			target_display_name TEXT,
			target_handle TEXT,
			channel_identity TEXT,
			created_at_ms INTEGER,
			updated_at_ms INTEGER
		)`,
		`CREATE TABLE messages (
			message_id TEXT PRIMARY KEY,
			seq INTEGER,
			direction TEXT,
			agent_id TEXT,
			thread_id TEXT,
			channel_session_id TEXT,
			channel TEXT,
			provider_thread_id TEXT,
			provider_message_id TEXT,
			received_at_ms INTEGER,
			created_at_ms INTEGER,
			provider_time_ms INTEGER,
			sender TEXT,
			message_type TEXT,
			target TEXT,
			target_kind TEXT,
			reply_to_message_id TEXT,
			body TEXT,
			mentions_agent INTEGER,
			notifies_runtime INTEGER,
			metadata_json TEXT
		)`,
		`INSERT INTO channel_sessions VALUES ('c-dm', 'cloud', 'wecom', 'wecom:aib_test_1:zhangsan', 'dm', 1, 'approved', 'Zhang San', 'zhangsan', 'aib_test_1', 1000, 1000)`,
		`INSERT INTO channel_sessions VALUES ('c-grp', 'cloud', 'wecom', 'wecom:aib_test_1:wr_room_1', 'group', 1, 'approved', 'Room 1', '', 'aib_test_1', 1000, 1000)`,
		`INSERT INTO channel_sessions VALUES ('c-topic', 'cloud', 'wecom', 'wecom:aib_test_1:topic:topic_1', 'group', 1, 'approved', 'Engineering', '', 'aib_test_1', 1000, 1000)`,
		`INSERT INTO channel_sessions VALUES ('c-post', 'cloud', 'wecom', 'wecom:aib_test_1:topic:topic_1:post:post_1', 'group', 1, 'approved', 'Engineering · post_1', '', 'aib_test_1', 1000, 1000)`,
	} {
		if _, err := srcDB.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	_ = srcDB.Close()

	rep, err := v03.Run(ctx, v03.Options{
		FromDir: srcDir,
		ToDir:   dstDir,
		InstalledPlugins: []v03.InstalledPlugin{
			{
				ID:            "channel-wecom",
				Kind:          "channel",
				StrictOptions: true,
				AllowedOptions: map[string]bool{
					"botId":        true,
					"secret":       true,
					"secretEnv":    true,
					"websocketUrl": true,
					"apiBase":      true,
				},
			},
			{ID: "harness-codex", Kind: "harness"},
		},
	})
	if err != nil {
		t.Fatalf("v03.Run failed: %v", err)
	}
	if rep.ConversationsCreated != 4 {
		t.Fatalf("expected 4 migrated WeCom conversations, got %+v", rep)
	}

	cfg, err := config.NewFileStore(dstDir).Load()
	if err != nil {
		t.Fatalf("load migrated config: %v", err)
	}
	if len(cfg.Agents) != 1 || len(cfg.Agents[0].Channels) != 1 {
		t.Fatalf("unexpected migrated agents/channels: %+v", cfg.Agents)
	}
	ch := cfg.Agents[0].Channels[0]
	if ch.PluginID != "channel-wecom" {
		t.Fatalf("expected channel-wecom pluginId, got %q", ch.PluginID)
	}
	if ch.Options["botId"] != "aib_test_1" || ch.Options["secretEnv"] != "WECOM_BOT_SECRET" || ch.Options["websocketUrl"] != "wss://openws.work.weixin.qq.com" {
		t.Fatalf("unexpected normalized WeCom options: %+v", ch.Options)
	}

	dstDB, err := v03.OpenSQLite(ctx, filepath.Join(dstDir, "node.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()

	store := conversation.NewStore(dstDB)
	for id, want := range map[string]struct {
		kind string
		key  string
	}{
		"c-dm":    {kind: conversation.KindDM, key: "wecom:aib_test_1:zhangsan"},
		"c-grp":   {kind: conversation.KindGroup, key: "wecom:aib_test_1:wr_room_1"},
		"c-topic": {kind: conversation.KindGroup, key: "wecom:aib_test_1:topic:topic_1"},
		"c-post":  {kind: conversation.KindThread, key: "wecom:aib_test_1:topic:topic_1:post:post_1"},
	} {
		conv, err := store.GetConversation(ctx, "cloud", id)
		if err != nil || conv == nil {
			t.Fatalf("GetConversation(%s): %v", id, err)
		}
		if conv.Kind != want.kind || conv.ConversationKey != want.key || conv.ProviderTarget != want.key || conv.ChannelID != ch.ID {
			t.Fatalf("conv %s mismatch: got kind=%q key=%q target=%q ch=%q, want kind=%q key=%q ch=%q",
				id, conv.Kind, conv.ConversationKey, conv.ProviderTarget, conv.ChannelID, want.kind, want.key, ch.ID)
		}
	}
}
