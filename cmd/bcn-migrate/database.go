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

// migrateDatabase upgrades a SQLite node database to the current schema in one
// transaction, continuing any legacy migration chain and narrowing message seq
// uniqueness to per-thread scope while preserving existing seq and cursor values.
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
	var hasHistory bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master
  WHERE name IN ('schema_migrations', 'contrib_schema_migrations'))`).Scan(&hasHistory); err != nil {
		return err
	}
	if hasHistory {
		if err := migrateLegacyHistory(ctx, tx); err != nil {
			return err
		}
	}
	if err := migrateThreadScopedSeq(ctx, tx, hasHistory); err != nil {
		return err
	}
	return tx.Commit()
}

func migrateLegacyHistory(ctx context.Context, tx *sql.Tx) error {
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
	// The legacy business modules inherit v32; later schema steps live in messages v2+.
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
	return nil
}

func indexColumns(ctx context.Context, tx *sql.Tx, indexName string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `PRAGMA index_info("`+strings.ReplaceAll(indexName, `"`, `""`)+`")`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var seqno, cid int
		var name sql.NullString
		if err := rows.Scan(&seqno, &cid, &name); err != nil {
			return nil, err
		}
		cols = append(cols, name.String)
	}
	return cols, rows.Err()
}

func needsThreadScopedSeqMigration(ctx context.Context, tx *sql.Tx) (bool, error) {
	var hasMessages bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages')`).Scan(&hasMessages); err != nil {
		return false, err
	}
	if !hasMessages {
		return false, nil
	}

	rows, err := tx.QueryContext(ctx, `PRAGMA index_list(messages)`)
	if err != nil {
		return false, err
	}
	var uniqueIndexes []string
	for rows.Next() {
		var seq, unique, partial int
		var name, origin string
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			rows.Close()
			return false, err
		}
		if unique == 1 && partial == 0 {
			uniqueIndexes = append(uniqueIndexes, name)
		}
	}
	if err := rows.Close(); err != nil {
		return false, err
	}
	if err := rows.Err(); err != nil {
		return false, err
	}

	var hasGlobalSeqUnique, hasThreadSeqUnique bool
	for _, idx := range uniqueIndexes {
		cols, err := indexColumns(ctx, tx, idx)
		if err != nil {
			return false, err
		}
		if len(cols) == 1 && cols[0] == "seq" {
			hasGlobalSeqUnique = true
		}
		if len(cols) == 2 && cols[0] == "thread_id" && cols[1] == "seq" {
			hasThreadSeqUnique = true
		}
	}

	var ftsSQL sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='message_search'`).Scan(&ftsSQL); err != nil && err != sql.ErrNoRows {
		return false, err
	}
	ftsUsesSeqRowID := strings.Contains(strings.ToLower(ftsSQL.String), "content_rowid")

	return hasGlobalSeqUnique || !hasThreadSeqUnique || ftsUsesSeqRowID, nil
}

// migrateThreadScopedSeq narrows messages.seq uniqueness from global UNIQUE(seq)
// to UNIQUE(thread_id, seq) and detaches message_search FTS5 from content_rowid='seq'
// onto SQLite's implicit messages.rowid. All existing seq values and consumer_cursors
// rows are preserved verbatim.
func migrateThreadScopedSeq(ctx context.Context, tx *sql.Tx, recordLedger bool) error {
	needed, err := needsThreadScopedSeqMigration(ctx, tx)
	if err != nil || !needed {
		return err
	}
	started := time.Now()
	if _, err := tx.ExecContext(ctx, `
DROP TRIGGER IF EXISTS message_search_insert;
DROP TRIGGER IF EXISTS message_search_delete;
DROP TRIGGER IF EXISTS message_search_update;
DROP TABLE IF EXISTS message_search;

CREATE TABLE _messages_thread_seq (
    message_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL CHECK (seq > 0),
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
    UNIQUE (thread_id, seq),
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

INSERT INTO _messages_thread_seq (
    message_id, seq, direction, agent_id, thread_id, channel_session_id,
    channel, provider_thread_id, provider_message_id, provider_time_ms,
    received_at_ms, sender, message_type, target, target_kind,
    reply_to_message_id, body, mentions_agent, notifies_runtime,
    provider_payload_ref, delivery_state, provider_receipt_ref,
    created_at_ms, provider_attempted_at_ms, completed_at_ms,
    error_kind, error_message, metadata_json, attachments_json,
    sender_id, sender_display_name, edit_version, edit_of_message_id
)
SELECT
    message_id, seq, direction, agent_id, thread_id, channel_session_id,
    channel, provider_thread_id, provider_message_id, provider_time_ms,
    received_at_ms, sender, message_type, target, target_kind,
    reply_to_message_id, body, mentions_agent, notifies_runtime,
    provider_payload_ref, delivery_state, provider_receipt_ref,
    created_at_ms, provider_attempted_at_ms, completed_at_ms,
    error_kind, error_message, metadata_json, attachments_json,
    sender_id, sender_display_name, edit_version, edit_of_message_id
FROM messages
ORDER BY thread_id ASC, seq ASC;

DROP TABLE messages;
ALTER TABLE _messages_thread_seq RENAME TO messages;

CREATE INDEX idx_messages_agent_direction_seq ON messages (agent_id, direction, seq);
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
    tokenize = 'trigram'
);

CREATE TRIGGER message_search_insert AFTER INSERT ON messages BEGIN
    INSERT INTO message_search(rowid, body) VALUES (new.rowid, new.body);
END;

CREATE TRIGGER message_search_delete AFTER DELETE ON messages BEGIN
    INSERT INTO message_search(message_search, rowid, body) VALUES ('delete', old.rowid, old.body);
END;

CREATE TRIGGER message_search_update AFTER UPDATE OF body ON messages BEGIN
    INSERT INTO message_search(message_search, rowid, body) VALUES ('delete', old.rowid, old.body);
    INSERT INTO message_search(rowid, body) VALUES (new.rowid, new.body);
END;

INSERT INTO message_search(message_search) VALUES ('rebuild');
`); err != nil {
		return fmt.Errorf("migrate messages to thread-scoped seq: %w", err)
	}
	if recordLedger {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO contrib_schema_migrations VALUES ('bazaar-contrib-messages', 3, 'messages_node_thread_scoped_seq', ?, ?)`,
			time.Now().UnixMilli(), time.Since(started).Milliseconds()); err != nil {
			return err
		}
	}
	return nil
}
