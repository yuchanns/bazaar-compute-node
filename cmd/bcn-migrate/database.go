package main

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrations embed.FS

const legacyPackage = "bazaar-contrib-legacy-node-migrations"

func sqliteURI(path, mode string) string {
	q := url.Values{"mode": {mode}, "_pragma": {"busy_timeout(5000)"}, "_txlock": {"immediate"}}
	u := url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: q.Encode()}
	return u.String()
}

// migrateDatabase continues the legacy SQLite migration chain in one transaction.
// Existing migration ledger rows remain untouched.
func migrateDatabase(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", sqliteURI(path, "rw"))
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Databases created directly by the current schema have no legacy migration ledger,
	// though older 0.5 snapshots may still use integer message sequences.
	var hasHistory bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master
  WHERE name IN ('schema_migrations', 'contrib_schema_migrations'))`).Scan(&hasHistory); err != nil {
		return err
	}
	if !hasHistory {
		upgraded, err := upgradeMessagesSeqToUUIDv7(ctx, tx)
		if err != nil {
			return err
		}
		if !upgraded {
			return nil
		}
		return tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS contrib_schema_migrations (
  package TEXT NOT NULL, version INTEGER NOT NULL, name TEXT NOT NULL,
  applied_at_ms INTEGER NOT NULL, duration_ms INTEGER NOT NULL,
  PRIMARY KEY(package, version))`); err != nil {
		return err
	}
	var current int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM contrib_schema_migrations
  WHERE package IN (?, 'bazaar-contrib-node-migrations')`, legacyPackage).Scan(&current); err != nil {
		return err
	}
	if current == 0 {
		var hasOld bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='schema_migrations')`).Scan(&hasOld); err != nil {
			return err
		}
		if hasOld {
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM schema_migrations`).Scan(&current); err != nil {
				return err
			}
		}
		// Installations initialized directly at the business-module baselines inherit v32.
		if current == 0 {
			current = 32
		}
	}
	if current > 32 {
		return fmt.Errorf("unsupported SQLite migration version %d", current)
	}
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	for i, name := range files {
		version := i + 1
		if version <= current {
			continue
		}
		script, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		started := time.Now()
		if _, err := tx.ExecContext(ctx, string(script)); err != nil {
			return fmt.Errorf("SQLite migration %s: %w", name, err)
		}
		label := strings.TrimSuffix(filepath.Base(name)[3:], ".sql")
		if _, err := tx.ExecContext(ctx, `INSERT INTO contrib_schema_migrations VALUES (?, ?, ?, ?, ?)`,
			legacyPackage, version, label, time.Now().UnixMilli(), time.Since(started).Milliseconds()); err != nil {
			return err
		}
	}
	// The legacy business modules inherit v32; their only later change is messages v2.
	for _, mod := range []struct{ pkg, name string }{
		{"messages", "messages_node_schema"}, {"agent", "agent_schema"},
		{"collaboration", "collaboration_schema"}, {"reminder", "reminder_schema"},
	} {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO contrib_schema_migrations VALUES (?, 1, ?, ?, 0)`,
			"bazaar-contrib-"+mod.pkg, mod.name, time.Now().UnixMilli()); err != nil {
			return err
		}
	}
	var messagesVersion int
	if err := tx.QueryRowContext(ctx, `SELECT MAX(version) FROM contrib_schema_migrations WHERE package='bazaar-contrib-messages'`).Scan(&messagesVersion); err != nil {
		return err
	}
	if messagesVersion < 2 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE messages ADD COLUMN edit_version TEXT NOT NULL DEFAULT '';
   ALTER TABLE messages ADD COLUMN edit_of_message_id TEXT;
   DROP INDEX idx_messages_inbound_provider_identity;
   CREATE UNIQUE INDEX idx_messages_inbound_provider_identity
    ON messages(agent_id, channel, provider_thread_id, provider_message_id, edit_version)
    WHERE direction='inbound';
   INSERT INTO contrib_schema_migrations VALUES ('bazaar-contrib-messages', 2, 'messages_node_inbound_edits', ?, 0)`,
			time.Now().UnixMilli()); err != nil {
			return err
		}
	}
	if messagesVersion < 3 {
		started := time.Now()
		if _, err := upgradeMessagesSeqToUUIDv7(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO contrib_schema_migrations VALUES ('bazaar-contrib-messages', 3, 'messages_uuidv7_seq', ?, ?)`,
			time.Now().UnixMilli(), time.Since(started).Milliseconds()); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func sqliteTableColumns(ctx context.Context, tx *sql.Tx, table string) (map[string]string, error) {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := map[string]string{}
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[strings.ToLower(name)] = strings.ToUpper(colType)
	}
	return cols, rows.Err()
}

func isTextCol(colType string) bool {
	return strings.Contains(colType, "TEXT") || strings.Contains(colType, "CHAR")
}

// upgradeMessagesSeqToUUIDv7 converts integer messages.seq and
// consumer_cursors.delivered_through_seq columns to order-preserving UUIDv7 strings
// and moves SQLite FTS5 content_rowid to a dedicated search_id integer primary key.
func upgradeMessagesSeqToUUIDv7(ctx context.Context, tx *sql.Tx) (bool, error) {
	msgCols, err := sqliteTableColumns(ctx, tx, "messages")
	if err != nil {
		return false, err
	}
	cursorCols, err := sqliteTableColumns(ctx, tx, "consumer_cursors")
	if err != nil {
		return false, err
	}
	_, hasSearchID := msgCols["search_id"]
	needMessages := len(msgCols) > 0 && (!hasSearchID || !isTextCol(msgCols["seq"]))
	needCursors := len(cursorCols) > 0 && !isTextCol(cursorCols["delivered_through_seq"])
	if !needMessages && !needCursors {
		return false, nil
	}
	if needMessages {
		editVersionExpr := "''"
		if _, ok := msgCols["edit_version"]; ok {
			editVersionExpr = "COALESCE(edit_version, '')"
		}
		editOfExpr := "NULL"
		if _, ok := msgCols["edit_of_message_id"]; ok {
			editOfExpr = "edit_of_message_id"
		}
		script := `
DROP TRIGGER IF EXISTS message_search_insert;
DROP TRIGGER IF EXISTS message_search_delete;
DROP TRIGGER IF EXISTS message_search_update;
DROP TABLE IF EXISTS message_search;

ALTER TABLE messages RENAME TO _messages_legacy_seq;

CREATE TABLE messages (
    search_id INTEGER PRIMARY KEY,
    message_id TEXT NOT NULL UNIQUE,
    seq TEXT NOT NULL UNIQUE CHECK (seq <> ''),
    direction TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
    agent_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    channel_session_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    provider_thread_id TEXT NOT NULL,
    provider_message_id TEXT,
    provider_time_ms INTEGER,
    received_at_ms INTEGER,
    sender TEXT,
    message_type TEXT NOT NULL,
    target TEXT NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('dm', 'group')),
    reply_to_message_id TEXT,
    body TEXT NOT NULL,
    mentions_agent INTEGER CHECK (mentions_agent IN (0, 1)),
    notifies_runtime INTEGER CHECK (notifies_runtime IN (0, 1)),
    provider_payload_ref TEXT,
    delivery_state TEXT CHECK (delivery_state IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    provider_receipt_ref TEXT,
    created_at_ms INTEGER,
    provider_attempted_at_ms INTEGER,
    completed_at_ms INTEGER,
    error_kind TEXT,
    error_message TEXT,
    metadata_json TEXT,
    attachments_json TEXT,
    sender_id TEXT,
    sender_display_name TEXT,
    edit_version TEXT NOT NULL DEFAULT '',
    edit_of_message_id TEXT,
    CHECK (
        (
            direction = 'inbound'
            AND received_at_ms IS NOT NULL
            AND mentions_agent IS NOT NULL
            AND notifies_runtime IS NOT NULL
            AND delivery_state IS NULL
            AND provider_receipt_ref IS NULL
            AND created_at_ms IS NULL
            AND provider_attempted_at_ms IS NULL
            AND completed_at_ms IS NULL
            AND error_kind IS NULL
            AND error_message IS NULL
            AND attachments_json IS NULL
        ) OR (
            direction = 'outbound'
            AND delivery_state IS NOT NULL
            AND created_at_ms IS NOT NULL
            AND provider_attempted_at_ms IS NOT NULL
            AND received_at_ms IS NULL
            AND mentions_agent IS NULL
            AND notifies_runtime IS NULL
            AND provider_payload_ref IS NULL
            AND attachments_json IS NOT NULL
        )
    )
);

INSERT INTO messages (
    message_id, seq, direction, agent_id, thread_id, channel_session_id, channel,
    provider_thread_id, provider_message_id, provider_time_ms, received_at_ms, sender,
    message_type, target, target_kind, reply_to_message_id, body, mentions_agent,
    notifies_runtime, provider_payload_ref, delivery_state, provider_receipt_ref,
    created_at_ms, provider_attempted_at_ms, completed_at_ms, error_kind, error_message,
    metadata_json, attachments_json, sender_id, sender_display_name, edit_version, edit_of_message_id
)
SELECT
    message_id,
    CASE
        WHEN typeof(seq) IN ('integer', 'real') THEN
            printf('%08x-%04x-7%03x-8000-000000000000',
                (CAST(seq AS INTEGER) >> 28) & 4294967295,
                (CAST(seq AS INTEGER) >> 12) & 65535,
                CAST(seq AS INTEGER) & 4095)
        ELSE CAST(seq AS TEXT)
    END,
    direction, agent_id, thread_id, channel_session_id, channel,
    provider_thread_id, provider_message_id, provider_time_ms, received_at_ms, sender,
    message_type, target, target_kind, reply_to_message_id, body, mentions_agent,
    notifies_runtime, provider_payload_ref, delivery_state, provider_receipt_ref,
    created_at_ms, provider_attempted_at_ms, completed_at_ms, error_kind, error_message,
    metadata_json, attachments_json, sender_id, sender_display_name, ` + editVersionExpr + `, ` + editOfExpr + `
FROM _messages_legacy_seq
ORDER BY CASE WHEN typeof(seq) IN ('integer', 'real') THEN 0 ELSE 1 END, seq ASC;

DROP TABLE _messages_legacy_seq;

CREATE INDEX idx_messages_agent_direction_seq ON messages (agent_id, direction, seq);
CREATE INDEX idx_messages_agent_thread_seq ON messages (agent_id, thread_id, seq);
CREATE INDEX idx_messages_outbound_state_created
    ON messages (agent_id, delivery_state, created_at_ms)
    WHERE direction = 'outbound';
CREATE INDEX idx_messages_reply_to_message ON messages (reply_to_message_id);
CREATE INDEX idx_messages_agent_thread_target_seq ON messages (agent_id, thread_id, target, seq);
CREATE INDEX idx_messages_agent_search_time
    ON messages (agent_id, COALESCE(provider_time_ms, received_at_ms, created_at_ms), seq);
CREATE UNIQUE INDEX idx_messages_inbound_provider_identity
    ON messages (agent_id, channel, provider_thread_id, provider_message_id, edit_version)
    WHERE direction = 'inbound';

CREATE VIRTUAL TABLE message_search USING fts5(
    body,
    content = 'messages',
    content_rowid = 'search_id',
    tokenize = 'trigram'
);

CREATE TRIGGER message_search_insert AFTER INSERT ON messages BEGIN
    INSERT INTO message_search(rowid, body) VALUES (new.search_id, new.body);
END;

CREATE TRIGGER message_search_delete AFTER DELETE ON messages BEGIN
    INSERT INTO message_search(message_search, rowid, body) VALUES ('delete', old.search_id, old.body);
END;

CREATE TRIGGER message_search_update AFTER UPDATE OF body, search_id ON messages BEGIN
    INSERT INTO message_search(message_search, rowid, body) VALUES ('delete', old.search_id, old.body);
    INSERT INTO message_search(rowid, body) VALUES (new.search_id, new.body);
END;

INSERT INTO message_search(message_search) VALUES('rebuild');
`
		if _, err := tx.ExecContext(ctx, script); err != nil {
			return false, fmt.Errorf("SQLite migration messages_uuidv7_seq (messages): %w", err)
		}
	}
	if needCursors {
		script := `
ALTER TABLE consumer_cursors RENAME TO _consumer_cursors_legacy_seq;

CREATE TABLE consumer_cursors (
    thread_id TEXT PRIMARY KEY,
    delivered_through_seq TEXT NOT NULL DEFAULT '',
    last_check_at_ms INTEGER,
    last_read_at_ms INTEGER,
    updated_at_ms INTEGER NOT NULL
);

INSERT INTO consumer_cursors (thread_id, delivered_through_seq, last_check_at_ms, last_read_at_ms, updated_at_ms)
SELECT
    thread_id,
    CASE
        WHEN typeof(delivered_through_seq) IN ('integer', 'real') THEN
            CASE
                WHEN CAST(delivered_through_seq AS INTEGER) <= 0 THEN ''
                ELSE printf('%08x-%04x-7%03x-8000-000000000000',
                    (CAST(delivered_through_seq AS INTEGER) >> 28) & 4294967295,
                    (CAST(delivered_through_seq AS INTEGER) >> 12) & 65535,
                    CAST(delivered_through_seq AS INTEGER) & 4095)
            END
        WHEN delivered_through_seq IS NULL OR delivered_through_seq = '0' THEN ''
        ELSE CAST(delivered_through_seq AS TEXT)
    END,
    last_check_at_ms, last_read_at_ms, updated_at_ms
FROM _consumer_cursors_legacy_seq;

DROP TABLE _consumer_cursors_legacy_seq;
`
		if _, err := tx.ExecContext(ctx, script); err != nil {
			return false, fmt.Errorf("SQLite migration messages_uuidv7_seq (consumer_cursors): %w", err)
		}
	}
	return true, nil
}
