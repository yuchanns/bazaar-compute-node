package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

const legacyIntSeqExpr = `CASE
	WHEN typeof(%[1]s) IN ('integer', 'real') THEN
		printf('%%08x-%%04x-7%%03x-8000-000000000000',
			(CAST(%[1]s AS INTEGER) >> 28) & 4294967295,
			(CAST(%[1]s AS INTEGER) >> 12) & 65535,
			CAST(%[1]s AS INTEGER) & 4095)
	ELSE CAST(%[1]s AS TEXT)
END`

const legacyIntCursorExpr = `CASE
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
END`

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func tableColumns(ctx context.Context, q queryer, table string) (map[string]string, error) {
	rows, err := q.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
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

func isTextColType(colType string) bool {
	return strings.Contains(colType, "TEXT") || strings.Contains(colType, "CHAR")
}

func needsSeqMigration(ctx context.Context, q queryer) (messagesNeed, cursorsNeed bool, msgCols map[string]string, err error) {
	msgCols, err = tableColumns(ctx, q, "messages")
	if err != nil {
		return false, false, nil, err
	}
	if len(msgCols) > 0 {
		if _, hasSearchID := msgCols["search_id"]; !hasSearchID || !isTextColType(msgCols["seq"]) {
			messagesNeed = true
		}
	}
	cursorCols, err := tableColumns(ctx, q, "consumer_cursors")
	if err != nil {
		return false, false, nil, err
	}
	if len(cursorCols) > 0 && !isTextColType(cursorCols["delivered_through_seq"]) {
		cursorsNeed = true
	}
	return messagesNeed, cursorsNeed, msgCols, nil
}

// migrateSchema upgrades an existing SQLite database from legacy integer message
// sequence numbers (and FTS5 content_rowid='seq') to monotonic UUIDv7 sequences
// with a dedicated integer search_id primary key, preserving message order,
// read/unread cursor boundaries, IDs, reply references, reminder anchors, and FTS5.
func migrateSchema(ctx context.Context, db *sql.DB) error {
	messagesNeed, cursorsNeed, _, err := needsSeqMigration(ctx, db)
	if err != nil || (!messagesNeed && !cursorsNeed) {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	messagesNeed, cursorsNeed, msgCols, err := needsSeqMigration(ctx, tx)
	if err != nil || (!messagesNeed && !cursorsNeed) {
		return err
	}
	if messagesNeed {
		if err := upgradeMessagesTable(ctx, tx, msgCols); err != nil {
			return fmt.Errorf("sqlite: upgrade messages seq: %w", err)
		}
	}
	if cursorsNeed {
		if err := upgradeConsumerCursorsTable(ctx, tx); err != nil {
			return fmt.Errorf("sqlite: upgrade consumer_cursors seq: %w", err)
		}
	}
	return tx.Commit()
}

func upgradeMessagesTable(ctx context.Context, tx *sql.Tx, msgCols map[string]string) error {
	editVersionExpr := "''"
	if _, ok := msgCols["edit_version"]; ok {
		editVersionExpr = "COALESCE(edit_version, '')"
	}
	editOfExpr := "NULL"
	if _, ok := msgCols["edit_of_message_id"]; ok {
		editOfExpr = "edit_of_message_id"
	}
	seqExpr := fmt.Sprintf(legacyIntSeqExpr, "seq")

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
    message_id, ` + seqExpr + `, direction, agent_id, thread_id, channel_session_id, channel,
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
	_, err := tx.ExecContext(ctx, script)
	return err
}

func upgradeConsumerCursorsTable(ctx context.Context, tx *sql.Tx) error {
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
SELECT thread_id, ` + legacyIntCursorExpr + `, last_check_at_ms, last_read_at_ms, updated_at_ms
FROM _consumer_cursors_legacy_seq;

DROP TABLE _consumer_cursors_legacy_seq;
`
	_, err := tx.ExecContext(ctx, script)
	return err
}
