package sqlmigrate

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func seedV1Database(t *testing.T, dbPath string) {
	t.Helper()
	db, err := openSQLite(dbPath, false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`CREATE TABLE "schema_migrations" (
		"version" INTEGER PRIMARY KEY,
		"migration_name" TEXT,
		"checksum" TEXT,
		"applied_at_ms" INTEGER,
		"duration_ms" INTEGER
	)`); err != nil {
		t.Fatal(err)
	}
	if err := legacyNodeMigrations[0].apply(context.Background(), tx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO "schema_migrations" VALUES (1, 'initial_node_schema', 'chk1', 1000, 1)`); err != nil {
		t.Fatal(err)
	}

	seedStmts := []string{
		`INSERT INTO "node_state" ("singleton_key", "node_id", "schema_version", "workspace_id", "created_at_ms", "updated_at_ms")
		 VALUES (1, 'node-1', 1, 'ws-owner-1', 1000, 1000)`,
		`INSERT INTO "channel_sessions" ("id", "channel", "provider_thread_id", "target_kind", "following", "created_at_ms", "updated_at_ms")
		 VALUES ('cs-tg', 'telegram', 'telegram:bot123:chat456', 'dm', 1, 1000, 1000),
		        ('cs-lark', 'lark', 'lark:bot:app789:oc_abc', 'group', 1, 1000, 1000)`,
		`INSERT INTO "bcn_sessions" ("id", "channel_session_id", "workspace_id", "created_at_ms", "updated_at_ms", "last_activity_at_ms")
		 VALUES ('th-tg', 'cs-tg', 'ws-owner-1', 1000, 1000, 1000)`,
		`INSERT INTO "runtime_sessions" ("id", "bcn_session_id", "channel_session_id", "runtime", "created_at_ms", "updated_at_ms")
		 VALUES ('rs-1', 'th-tg', 'cs-tg', 'codex', 1000, 1000)`,
		`INSERT INTO "runtime_turns" ("turn_id", "session_id", "client_user_message_id", "state", "started_at_ms")
		 VALUES ('turn-keep', 'rs-1', 'm1', 'completed', 1100),
		        ('turn-drop', 'rs-1', NULL, 'completed', 1200)`,
		`INSERT INTO "inbound_messages" (
			"message_id", "seq", "session_id", "channel_session_id", "channel", "provider_thread_id",
			"provider_message_id", "provider_time_ms", "received_at_ms", "sender", "message_type",
			"canonical_target", "target_kind", "reply_to_provider_message_id", "body",
			"mentions_agent", "notifies_runtime"
		) VALUES
		('m1', 1, 'th-tg', 'cs-tg', 'telegram', 'telegram:bot123:chat456', 'pm-1', 2000, 2001, 'erin', 'text', 'dm:cs-tg', 'dm', NULL, 'hello searchable alpha', 1, 1),
		('m2', 2, 'th-tg', 'cs-tg', 'telegram', 'telegram:bot123:chat456', 'pm-2', 2100, 2101, 'erin', 'text', 'dm:cs-tg', 'dm', 'pm-1', 'reply to alpha', 1, 1),
		('m3', 3, 'th-tg', 'cs-tg', 'telegram', 'telegram:bot123:chat456', 'pm-3', 2200, 2201, 'erin', 'text', 'dm:cs-tg', 'dm', 'pm-missing', 'orphan reply', 0, 1)`,
		`INSERT INTO "inbound_attachments" ("attachment_id", "message_id", "ordinal", "name", "kind", "state")
		 VALUES ('att-1', 'm1', 0, 'doc.txt', 'file', 'ready')`,
		`INSERT INTO "outbound_messages" (
			"outbound_message_id", "command_id", "session_id", "channel_session_id", "target",
			"body", "state", "snapshot_seq", "current_inbound_seq", "created_at_ms", "provider_attempted_at_ms"
		) VALUES
		('out-sent', 'cmd-1', 'th-tg', 'cs-tg', 'dm:cs-tg', 'reply sent bravo', 'sent', 1, 1, 2050, 2051),
		('out-draft', 'cmd-2', 'th-tg', 'cs-tg', 'dm:cs-tg', 'abandoned draft', 'draft', 2, 2, 2150, NULL)`,
		`INSERT INTO "consumer_cursors" ("session_id", "delivered_through_seq", "inbox_snapshot_seq", "updated_at_ms")
		 VALUES ('th-tg', 2, 2, 2105)`,
		`INSERT INTO "runtime_events" ("event_id", "created_at_ms", "level", "event_name", "metadata_json")
		 VALUES ('ev-1', 2000, 'info', 'codex.turn.progress', '{"provider_method":"turn/progress"}'),
		        ('ev-2', 2001, 'info', 'codex.turn.progress', '{"provider_method":"item/started"}')`,
	}
	for _, stmt := range seedStmts {
		if _, err := tx.Exec(stmt); err != nil {
			t.Fatalf("seed %s: %v", stmt, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLMigrateV1ToLatestWithRealData(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "bcn.sqlite3")
	seedV1Database(t, dbPath)

	// Dry-run plans all 31 legacy steps + 4 inherited baselines + messages v2 without modifying DB.
	plan, err := Migrate(context.Background(), dbPath, Options{DryRun: true})
	if err != nil {
		t.Fatalf("DryRun err = %v", err)
	}
	if !plan.Changed || len(plan.Applied) != 36 {
		t.Fatalf("DryRun planned %d steps (want 36): %v", len(plan.Applied), plan.Applied)
	}

	// Apply full chain v1 -> v32 + business modules + messages v2.
	res, err := Migrate(context.Background(), dbPath, Options{})
	if err != nil {
		t.Fatalf("Migrate(v1->latest) err = %v", err)
	}
	if !res.Changed || len(res.Applied) != 36 {
		t.Fatalf("Applied %d steps (want 36): %v", len(res.Applied), res.Applied)
	}

	db, err := openSQLite(dbPath, false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Legacy retired tables must be dropped.
	for _, dropped := range []string{"node_state", "runtime_turns", "runtime_sessions", "runtime_events", "inbound_messages", "outbound_messages", "bcn_sessions", "handoffs", "reminder_occurrences"} {
		var name string
		err := db.QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name=?`, dropped).Scan(&name)
		if err != sql.ErrNoRows {
			t.Fatalf("legacy table %q still exists (err=%v)", dropped, err)
		}
	}

	// runtime_attempts preserved non-null turn and got owner agent_id.
	var attCount int
	var attAgent string
	if err := db.QueryRow(`SELECT COUNT(*), MAX(agent_id) FROM runtime_attempts`).Scan(&attCount, &attAgent); err != nil || attCount != 1 || attAgent != "ws-owner-1" {
		t.Fatalf("runtime_attempts count=%d agent=%q err=%v", attCount, attAgent, err)
	}

	// channel_sessions backfilled agent_id, channel_identity (telegram & lark), and review='approved'.
	var tgIdent, tgReview, larkIdent, larkReview string
	if err := db.QueryRow(`SELECT channel_identity, review FROM channel_sessions WHERE id='cs-tg'`).Scan(&tgIdent, &tgReview); err != nil || tgIdent != "bot123" || tgReview != "approved" {
		t.Fatalf("cs-tg = (%q, %q) err=%v", tgIdent, tgReview, err)
	}
	if err := db.QueryRow(`SELECT channel_identity, review FROM channel_sessions WHERE id='cs-lark'`).Scan(&larkIdent, &larkReview); err != nil || larkIdent != "app789" || larkReview != "approved" {
		t.Fatalf("cs-lark = (%q, %q) err=%v", larkIdent, larkReview, err)
	}

	// Unified messages: 3 inbound + 1 sent outbound (draft dropped), ordered by time:
	// m1 (2000 -> seq 1), out-sent (2050 -> seq 2), m2 (2100 -> seq 3), m3 (2200 -> seq 4).
	var msgCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&msgCount); err != nil || msgCount != 4 {
		t.Fatalf("messages count = %d err=%v, want 4", msgCount, err)
	}
	var m2Seq int64
	var m2Reply, m2EditVer sql.NullString
	if err := db.QueryRow(`SELECT seq, reply_to_message_id, edit_version FROM messages WHERE message_id='m2'`).Scan(&m2Seq, &m2Reply, &m2EditVer); err != nil {
		t.Fatal(err)
	}
	if m2Seq != 3 || !m2Reply.Valid || m2Reply.String != "m1" || !m2EditVer.Valid || m2EditVer.String != "" {
		t.Fatalf("m2 = seq=%d reply=%+v edit_ver=%+v", m2Seq, m2Reply, m2EditVer)
	}
	var m3Reply sql.NullString
	if err := db.QueryRow(`SELECT reply_to_message_id FROM messages WHERE message_id='m3'`).Scan(&m3Reply); err != nil || m3Reply.Valid {
		t.Fatalf("m3 orphan reply was not cleared: %+v err=%v", m3Reply, err)
	}

	// consumer_cursors remapped delivered_through_seq from old inbound seq 2 -> unified seq 3.
	var delivered int64
	if err := db.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id='th-tg'`).Scan(&delivered); err != nil || delivered != 3 {
		t.Fatalf("consumer_cursors.delivered_through_seq = %d err=%v, want 3", delivered, err)
	}

	// FTS5 trigram search index rebuilt over migrated messages.
	var hitID string
	if err := db.QueryRow(`SELECT message_id FROM messages WHERE seq IN (SELECT rowid FROM message_search WHERE message_search MATCH '{ body } : "searchable"')`).Scan(&hitID); err != nil || hitID != "m1" {
		t.Fatalf("FTS5 search hit = %q err=%v, want m1", hitID, err)
	}

	// messages v2 unique index allows edited inbound message with distinct edit_version.
	if _, err := db.Exec(`
		INSERT INTO messages (
			message_id, seq, direction, agent_id, thread_id, channel_session_id,
			channel, provider_thread_id, provider_message_id, received_at_ms,
			sender, message_type, target, target_kind, body, mentions_agent,
			notifies_runtime, edit_version, edit_of_message_id
		) VALUES (
			'm1-edit', 5, 'inbound', 'ws-owner-1', 'th-tg', 'cs-tg',
			'telegram', 'telegram:bot123:chat456', 'pm-1', 2300,
			'erin', 'text', 'dm:cs-tg', 'dm', 'edited alpha', 1, 1, 'v2', 'm1'
		)`); err != nil {
		t.Fatalf("messages v2 edit insert failed: %v", err)
	}

	// Second Migrate run is a pure no-op.
	again, err := Migrate(context.Background(), dbPath, Options{})
	if err != nil || again.Changed || len(again.Applied) != 0 {
		t.Fatalf("idempotent re-migrate = %+v err=%v", again, err)
	}
}

func TestSQLMigrateMidChainRemindersHandoffsAndPeerDMMerge(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mid.sqlite3")
	db, err := openSQLite(dbPath, false)
	if err != nil {
		t.Fatal(err)
	}

	// Bring a fresh DB cleanly up to v18, then seed v18 data to exercise v19, v26, and v27.
	tx, err := db.Begin()
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	if _, err := tx.Exec(ddlLedgerMigrations); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ddlLedgerTables); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`CREATE TABLE "schema_migrations" ("version" INTEGER PRIMARY KEY, "migration_name" TEXT)`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 18; i++ {
		m := legacyNodeMigrations[i]
		if m.version == 13 {
			// Insert workspace_id before v13 runs.
			if _, err := tx.Exec(`INSERT INTO "node_state" ("singleton_key", "workspace_id") VALUES (1, 'ag-1')`); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.apply(context.Background(), tx); err != nil {
			t.Fatalf("prepare v%d (%s): %v", m.version, m.name, err)
		}
		if err := recordLedgerTx(context.Background(), tx, pkgLegacyNodeMigrations, m.version, m.name, 0); err != nil {
			t.Fatal(err)
		}
	}

	// Seed v18 state for v19 (reminder_occurrences), v26 (handoff messages), and v27 (peer DM merge).
	midStmts := []string{
		`INSERT INTO "channel_sessions" ("id", "channel", "provider_thread_id", "target_kind", "following", "agent_id")
		 VALUES ('cs-peer', 'telegram', 'telegram:bot1:u42:dm', 'dm', 1, 'ag-1'),
		        ('cs-handle', 'telegram', 'telegram:bot1:@erin:dm', 'dm', 1, 'ag-1')`,
		`INSERT INTO "bcn_sessions" ("id", "channel_session_id", "workspace_id", "agent_id")
		 VALUES ('th-peer', 'cs-peer', 'ag-1', 'ag-1'),
		        ('th-handle', 'cs-handle', 'ag-1', 'ag-1')`,
		`INSERT INTO "messages" (
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "received_at_ms",
			"sender", "message_type", "target", "target_kind", "body", "mentions_agent",
			"notifies_runtime", "metadata_json"
		) VALUES
		('m-anchor', 1, 'inbound', 'ag-1', 'th-peer', 'cs-peer', 'telegram', 'telegram:bot1:u42:dm', 'p1', 1000, 'Erin', 'text', 'dm:cs-peer', 'dm', 'hi', 1, 1, '{}'),
		('m-handle', 2, 'inbound', 'ag-1', 'th-handle', 'cs-handle', 'telegram', 'telegram:bot1:@erin:dm', 'p2', 1100, 'Erin', 'text', 'dm:cs-handle', 'dm', 'via handle', 1, 1, '{}'),
		('m-handoff', 3, 'inbound', 'ag-1', 'th-peer', 'cs-peer', 'telegram', 'telegram:bot1:u42:dm', 'p3', 1200, 'system', 'text', 'dm:cs-peer', 'dm', 'handoff note', 0, 1, '{"system_message_kind":"handoff"}')`,
		`INSERT INTO "consumer_cursors" ("session_id", "delivered_through_seq", "updated_at_ms")
		 VALUES ('th-peer', 3, 1200), ('th-handle', 1, 1100)`,
		`INSERT INTO "reminders" ("reminder_id", "owner_session_id", "anchor_message_id", "title", "state", "repeat_rule", "agent_id")
		 VALUES ('rem12345678', 'th-peer', 'm-anchor', 'Check deploy <prod>', 'scheduled', 'daily@09:00', 'ag-1'),
		        ('rem-handoff', 'th-peer', 'm-handoff', 'Drop me', 'scheduled', NULL, 'ag-1')`,
		`INSERT INTO "reminder_occurrences" ("occurrence_id", "reminder_id", "owner_session_id", "occurrence_no", "anchor_message_id", "fired_at_ms", "next_fire_at_ms", "read_at_ms", "agent_id")
		 VALUES ('occ-1', 'rem12345678', 'th-peer', 1, 'm-anchor', 1500, 1700000000000, NULL, 'ag-1')`,
	}
	for _, stmt := range midStmts {
		if _, err := tx.Exec(stmt); err != nil {
			t.Fatalf("seed mid %s: %v", stmt, err)
		}
	}
	if err := tx.Commit(); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()

	// Run v19..v25 first by populating v22 target_handle and v23 sender_id after? Actually let's test v19 & v26 end-to-end here,
	// and populate target_handle + sender_id via a v26->latest pass below to also verify v27 peer DM merge!
	if _, err := Migrate(context.Background(), dbPath, Options{}); err != nil {
		t.Fatalf("Migrate(v18->latest) err = %v", err)
	}

	db, err = openSQLite(dbPath, false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Verify v19 converted unread reminder occurrence to system message without HTML escaping '<' or '>'.
	var remBody string
	if err := db.QueryRow(`SELECT body FROM messages WHERE message_id='occ-1'`).Scan(&remBody); err != nil {
		t.Fatalf("v19 reminder system message missing: %v", err)
	}
	if !strings.Contains(remBody, `🔔 Reminder #rem12345 (recurring · daily@09:00) — dm:cs-peer — "Check deploy <prod>"`) ||
		!strings.Contains(remBody, `Next iteration: 2023-11-14T22:13:20.000Z`) {
		t.Fatalf("unexpected v19 reminder body: %q", remBody)
	}

	// Verify v26 deleted handoff system message & its anchored reminder.
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages WHERE message_id='m-handoff'`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("v26 handoff message still present: count=%d err=%v", cnt, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM reminders WHERE reminder_id='rem-handoff'`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("v26 handoff-anchored reminder still present: count=%d err=%v", cnt, err)
	}

	// Now explicitly exercise v27 (merge_peer_dms) directly on a v26 DB with target_handle + sender_id populated.
	v27Path := filepath.Join(t.TempDir(), "v27.sqlite3")
	v27DB, err := openSQLite(v27Path, false)
	if err != nil {
		t.Fatal(err)
	}
	v27Tx, err := v27DB.Begin()
	if err != nil {
		v27DB.Close()
		t.Fatal(err)
	}
	_, _ = v27Tx.Exec(ddlLedgerMigrations)
	_, _ = v27Tx.Exec(ddlLedgerTables)
	_, _ = v27Tx.Exec(`CREATE TABLE "schema_migrations" ("version" INTEGER PRIMARY KEY, "migration_name" TEXT)`)
	for i := 0; i < 26; i++ {
		m := legacyNodeMigrations[i]
		if m.version == 13 {
			_, _ = v27Tx.Exec(`INSERT INTO "node_state" ("singleton_key", "workspace_id") VALUES (1, 'ag-1')`)
		}
		if err := m.apply(context.Background(), v27Tx); err != nil {
			t.Fatalf("prepare v%d: %v", m.version, err)
		}
		_ = recordLedgerTx(context.Background(), v27Tx, pkgLegacyNodeMigrations, m.version, m.name, 0)
	}
	for _, stmt := range []string{
		`INSERT INTO "channel_sessions" ("id", "channel", "provider_thread_id", "target_kind", "following", "agent_id", "target_handle", "target_handle_key")
		 VALUES ('cs-peer', 'telegram', 'telegram:bot1:u42:dm', 'dm', 1, 'ag-1', 'erin', 'erin'),
		        ('cs-handle-1', 'telegram', 'telegram:bot1:@erin:dm', 'dm', 1, 'ag-1', 'erin', 'erin'),
		        ('cs-handle-2', 'telegram', 'telegram:bot1:@erin_old:dm', 'dm', 1, 'ag-1', 'erin_old', 'erin_old'),
		        ('cs-handle-3', 'telegram', 'telegram:bot1:@erin_new:dm', 'dm', 1, 'ag-1', 'erin_new', 'erin_new')`,
		`INSERT INTO "threads" ("id", "channel_session_id", "workspace_id", "agent_id")
		 VALUES ('th-peer', 'cs-peer', 'ag-1', 'ag-1'),
		        ('th-handle-1', 'cs-handle-1', 'ag-1', 'ag-1'),
		        ('th-handle-2', 'cs-handle-2', 'ag-1', 'ag-1'),
		        ('th-handle-3', 'cs-handle-3', 'ag-1', 'ag-1')`,
		`INSERT INTO "messages" (
			"message_id", "seq", "direction", "agent_id", "thread_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "received_at_ms",
			"sender", "sender_id", "message_type", "target", "target_kind", "body",
			"mentions_agent", "notifies_runtime"
		) VALUES
		('m-old-unread', 50, 'inbound', 'ag-1', 'th-handle-2', 'cs-handle-2', 'telegram', 'telegram:bot1:@erin_old:dm', 'p-old', 1050, 'Erin_Old', 'u42', 'text', 'dm:cs-handle-2', 'dm', 'unread on second alias', 1, 1),
		('m-nocursor-unread', 60, 'inbound', 'ag-1', 'th-handle-3', 'cs-handle-3', 'telegram', 'telegram:bot1:@erin_new:dm', 'p-new', 1060, 'Erin_New', 'u42', 'text', 'dm:cs-handle-3', 'dm', 'unread on cursorless alias', 1, 1),
		('m-peer', 80, 'inbound', 'ag-1', 'th-peer', 'cs-peer', 'telegram', 'telegram:bot1:u42:dm', 'p1', 1100, 'Erin', 'u42', 'text', 'dm:cs-peer', 'dm', 'already read on peer', 1, 1),
		('m-first-alias', 90, 'inbound', 'ag-1', 'th-handle-1', 'cs-handle-1', 'telegram', 'telegram:bot1:@erin:dm', 'p2', 1200, 'Erin', 'u42', 'text', 'dm:cs-handle-1', 'dm', 'already read on first alias', 1, 1)`,
		`INSERT INTO "consumer_cursors" ("thread_id", "delivered_through_seq", "updated_at_ms")
		 VALUES ('th-peer', 100, 1200), ('th-handle-1', 100, 1200), ('th-handle-2', 40, 1050)`,
	} {
		if _, err := v27Tx.Exec(stmt); err != nil {
			t.Fatalf("seed v27: %v", err)
		}
	}
	if err := v27Tx.Commit(); err != nil {
		v27DB.Close()
		t.Fatal(err)
	}
	v27DB.Close()

	if _, err := Migrate(context.Background(), v27Path, Options{}); err != nil {
		t.Fatalf("Migrate(v26->latest) err = %v", err)
	}
	v27Check, err := openSQLite(v27Path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer v27Check.Close()

	var csCount int
	if err := v27Check.QueryRow(`SELECT COUNT(*) FROM channel_sessions`).Scan(&csCount); err != nil || csCount != 1 {
		t.Fatalf("v27 channel_sessions count = %d err=%v, want 1 merged session", csCount, err)
	}
	for _, mid := range []string{"m-old-unread", "m-nocursor-unread", "m-first-alias"} {
		var movedThread, movedTarget string
		if err := v27Check.QueryRow(`SELECT thread_id, target FROM messages WHERE message_id=?`, mid).Scan(&movedThread, &movedTarget); err != nil || movedThread != "th-peer" || movedTarget != "dm:cs-peer" {
			t.Fatalf("v27 %s = (%q, %q) err=%v, want (th-peer, dm:cs-peer)", mid, movedThread, movedTarget, err)
		}
	}
	var mergedCursor int64
	if err := v27Check.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id='th-peer'`).Scan(&mergedCursor); err != nil || mergedCursor != 49 {
		t.Fatalf("v27 merged cursor = %d err=%v, want 49 (before unread seq 50 on second alias)", mergedCursor, err)
	}
}

func TestSQLMigrateRejectsLedgerGapAndUnknownFutureVersion(t *testing.T) {
	gapPath := filepath.Join(t.TempDir(), "gap.sqlite3")
	db, err := openSQLite(gapPath, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, migration_name TEXT)`)
	_, _ = db.Exec(`INSERT INTO schema_migrations VALUES (1, 'initial_node_schema'), (3, 'message_log_indexes')`)
	db.Close()
	if _, err := Migrate(context.Background(), gapPath, Options{}); err == nil || !strings.Contains(err.Error(), "version gap") {
		t.Fatalf("gap err = %v, want version gap", err)
	}

	futurePath := filepath.Join(t.TempDir(), "future.sqlite3")
	fdb, err := openSQLite(futurePath, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fdb.Exec(ddlLedgerMigrations)
	_, _ = fdb.Exec(`INSERT INTO contrib_schema_migrations VALUES ('bazaar-contrib-messages', 99, 'future', 0, 0)`)
	fdb.Close()
	if _, err := Migrate(context.Background(), futurePath, Options{}); err == nil || !strings.Contains(err.Error(), "unknown applied migration version") {
		t.Fatalf("future err = %v, want unknown applied migration version", err)
	}
}

func TestSQLMigrateV18OutOfOrderTimestampsPreserveUnreadMessages(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "v18-ooo.sqlite3")
	db, err := openSQLite(dbPath, false)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	_, _ = tx.Exec(ddlLedgerMigrations)
	_, _ = tx.Exec(ddlLedgerTables)
	_, _ = tx.Exec(`CREATE TABLE "schema_migrations" ("version" INTEGER PRIMARY KEY, "migration_name" TEXT)`)
	for i := 0; i < 17; i++ {
		m := legacyNodeMigrations[i]
		if m.version == 13 {
			_, _ = tx.Exec(`INSERT INTO "node_state" ("singleton_key", "workspace_id") VALUES (1, 'ag-ooo')`)
		}
		if err := m.apply(context.Background(), tx); err != nil {
			t.Fatalf("prepare v%d: %v", m.version, err)
		}
		_ = recordLedgerTx(context.Background(), tx, pkgLegacyNodeMigrations, m.version, m.name, 0)
	}
	for _, stmt := range []string{
		`INSERT INTO "channel_sessions" ("id", "channel", "provider_thread_id", "target_kind", "following", "agent_id")
		 VALUES ('cs-a', 'telegram', 'telegram:bot1:chat-a', 'dm', 1, 'ag-ooo'),
		        ('cs-b', 'telegram', 'telegram:bot1:chat-b', 'dm', 1, 'ag-ooo')`,
		`INSERT INTO "bcn_sessions" ("id", "channel_session_id", "workspace_id", "agent_id")
		 VALUES ('th-a', 'cs-a', 'ag-ooo', 'ag-ooo'),
		        ('th-b', 'cs-b', 'ag-ooo', 'ag-ooo')`,
		// Session A: old seq 1 (read, t=2000 -> new seq 2), old seq 2 (unread, t=1000 -> new seq 1).
		// Session B: old seq 3 (read, t=4000 -> new seq 4), old seq 4 (read, t=3000 -> new seq 3).
		`INSERT INTO "inbound_messages" (
			"message_id", "seq", "session_id", "channel_session_id", "channel", "provider_thread_id",
			"provider_message_id", "provider_time_ms", "received_at_ms", "sender", "message_type",
			"canonical_target", "target_kind", "body", "mentions_agent", "notifies_runtime", "agent_id"
		) VALUES
		('a-read', 1, 'th-a', 'cs-a', 'telegram', 'telegram:bot1:chat-a', 'pa1', 2000, 2001, 'erin', 'text', 'dm:cs-a', 'dm', 'read later ts', 1, 1, 'ag-ooo'),
		('a-unread', 2, 'th-a', 'cs-a', 'telegram', 'telegram:bot1:chat-a', 'pa2', 1000, 2002, 'erin', 'text', 'dm:cs-a', 'dm', 'unread earlier ts', 1, 1, 'ag-ooo'),
		('b-read-1', 3, 'th-b', 'cs-b', 'telegram', 'telegram:bot1:chat-b', 'pb1', 4000, 4001, 'erin', 'text', 'dm:cs-b', 'dm', 'read later ts', 1, 1, 'ag-ooo'),
		('b-read-2', 4, 'th-b', 'cs-b', 'telegram', 'telegram:bot1:chat-b', 'pb2', 3000, 4002, 'erin', 'text', 'dm:cs-b', 'dm', 'read earlier ts', 1, 1, 'ag-ooo')`,
		`INSERT INTO "consumer_cursors" ("session_id", "delivered_through_seq", "updated_at_ms")
		 VALUES ('th-a', 1, 2001), ('th-b', 4, 4002)`,
	} {
		if _, err := tx.Exec(stmt); err != nil {
			t.Fatalf("seed v17: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()

	if _, err := Migrate(context.Background(), dbPath, Options{}); err != nil {
		t.Fatalf("Migrate(v17->latest) err = %v", err)
	}

	checkDB, err := openSQLite(dbPath, false)
	if err != nil {
		t.Fatal(err)
	}
	defer checkDB.Close()

	var unreadSeq, cursorA int64
	if err := checkDB.QueryRow(`SELECT seq FROM messages WHERE message_id='a-unread'`).Scan(&unreadSeq); err != nil {
		t.Fatal(err)
	}
	if err := checkDB.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id='th-a'`).Scan(&cursorA); err != nil {
		t.Fatal(err)
	}
	if unreadSeq != 1 || cursorA != 0 || !(unreadSeq > cursorA) {
		t.Fatalf("session A: unreadSeq=%d cursor=%d, want unreadSeq=1 > cursor=0", unreadSeq, cursorA)
	}

	var maxReadB, cursorB int64
	if err := checkDB.QueryRow(`SELECT MAX(seq) FROM messages WHERE thread_id='th-b'`).Scan(&maxReadB); err != nil {
		t.Fatal(err)
	}
	if err := checkDB.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id='th-b'`).Scan(&cursorB); err != nil {
		t.Fatal(err)
	}
	if cursorB != maxReadB {
		t.Fatalf("session B: cursor=%d maxRead=%d, want equal (no unread re-delivery)", cursorB, maxReadB)
	}
}
