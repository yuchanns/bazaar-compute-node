package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

type dialectKind string

const (
	dialectKindSQLite   dialectKind = "sqlite"
	dialectKindPostgres dialectKind = "postgres"
	dialectKindMySQL    dialectKind = "mysql"
)

type columnUpgrade struct {
	table      string
	column     string
	defaultVal string
}

// coreColumnUpgrades lists additive columns introduced after the initial v0.4 schema
// so existing installations upgrade idempotently during Migrate.
var coreColumnUpgrades = []columnUpgrade{
	{table: "conversations", column: "provider_target", defaultVal: ""},
	{table: "messages", column: "metadata_json", defaultVal: "{}"},
}

func migrateWithKind(ctx context.Context, db *sql.DB, kind dialectKind) error {
	if db == nil {
		return errors.New("storage: nil *sql.DB")
	}
	stmts := coreStatements(kind)
	for i, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			// MySQL lacks IF NOT EXISTS on CREATE INDEX in some older versions; ignore duplicate key index error cleanly.
			if kind == dialectKindMySQL && strings.Contains(strings.ToLower(err.Error()), "duplicate key name") {
				continue
			}
			return fmt.Errorf("migration statement %d failed: %w", i+1, err)
		}
	}
	for _, upg := range coreColumnUpgrades {
		if err := ensureColumnWithKind(ctx, db, kind, upg); err != nil {
			return fmt.Errorf("migration column upgrade %s.%s failed: %w", upg.table, upg.column, err)
		}
	}
	return nil
}

func hasColumnWithKind(ctx context.Context, db *sql.DB, kind dialectKind, table, column string) (bool, error) {
	switch kind {
	case dialectKindSQLite:
		rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
		if err != nil {
			return false, err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				cid     int
				name    string
				typ     string
				notNull int
				dflt    sql.NullString
				pk      int
			)
			if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
				return false, err
			}
			if strings.EqualFold(name, column) {
				return true, nil
			}
		}
		return false, rows.Err()
	case dialectKindPostgres:
		var one int
		err := db.QueryRowContext(ctx,
			`SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2 LIMIT 1`,
			table, column,
		).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	case dialectKindMySQL:
		var one int
		err := db.QueryRowContext(ctx,
			`SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ? LIMIT 1`,
			table, column,
		).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	default:
		return false, fmt.Errorf("unsupported dialect %q", kind)
	}
}

func columnUpgradeStatements(kind dialectKind, u columnUpgrade) []string {
	escapedDefault := strings.ReplaceAll(u.defaultVal, "'", "''")
	if kind == dialectKindMySQL {
		// MySQL forbids literal defaults on TEXT columns and rejects adding NOT NULL TEXT
		// without a default to a populated table under strict SQL modes.
		return []string{
			fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s TEXT NULL`, u.table, u.column),
			fmt.Sprintf(`UPDATE %s SET %s = '%s' WHERE %s IS NULL`, u.table, u.column, escapedDefault, u.column),
			fmt.Sprintf(`ALTER TABLE %s MODIFY COLUMN %s TEXT NOT NULL`, u.table, u.column),
		}
	}
	return []string{
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s TEXT NOT NULL DEFAULT '%s'`, u.table, u.column, escapedDefault),
	}
}

func ensureColumnWithKind(ctx context.Context, db *sql.DB, kind dialectKind, u columnUpgrade) error {
	exists, err := hasColumnWithKind(ctx, db, kind, u.table, u.column)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	stmts := columnUpgradeStatements(kind, u)
	for i, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			low := strings.ToLower(err.Error())
			if i == 0 && (strings.Contains(low, "duplicate column") || strings.Contains(low, "already exists")) {
				continue
			}
			return err
		}
	}
	return nil
}

func coreStatements(kind dialectKind) []string {
	autoInc := "INTEGER PRIMARY KEY AUTOINCREMENT"
	textPK := "TEXT PRIMARY KEY"
	varKey := "TEXT"
	shortKey := "TEXT"
	medKey := "TEXT"
	bigInt := "INTEGER"
	if kind == dialectKindPostgres {
		autoInc = "BIGSERIAL PRIMARY KEY"
		bigInt = "BIGINT"
	} else if kind == dialectKindMySQL {
		const binCollate = "CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
		autoInc = "BIGINT AUTO_INCREMENT PRIMARY KEY"
		textPK = "VARCHAR(191) " + binCollate + " PRIMARY KEY"
		varKey = "VARCHAR(191) " + binCollate
		// Compact key widths keep multi-column InnoDB utf8mb4 PKs and indexes well below 3,072 bytes,
		// and utf8mb4_bin enforces case-sensitive identity/key comparisons matching SQLite and PostgreSQL.
		shortKey = "VARCHAR(64) " + binCollate
		medKey = "VARCHAR(128) " + binCollate
		bigInt = "BIGINT"
	}

	idxPrefix := "CREATE INDEX IF NOT EXISTS"
	if kind == dialectKindMySQL {
		idxPrefix = "CREATE INDEX"
	}

	// MySQL forbids literal defaults on TEXT columns; all INSERT statements bind these columns explicitly.
	textWithDefault := func(def string) string {
		if kind == dialectKindMySQL {
			return "TEXT NOT NULL"
		}
		return fmt.Sprintf("TEXT NOT NULL DEFAULT '%s'", def)
	}
	binText := "TEXT NOT NULL DEFAULT ''"
	if kind == dialectKindMySQL {
		binText = "TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"
	}

	return []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS conversations (
			id %s,
			agent_id %s NOT NULL,
			channel_id %s NOT NULL,
			target %s NOT NULL,
			conversation_key %s NOT NULL,
			provider_target %s,
			parent_conversation_id %s NOT NULL DEFAULT '',
			kind %s NOT NULL,
			display_name %s,
			target_handle %s NOT NULL DEFAULT '',
			target_handle_key %s NOT NULL DEFAULT '',
			channel_identity %s NOT NULL DEFAULT '',
			review_status %s NOT NULL DEFAULT 'pending',
			following %s NOT NULL DEFAULT 0,
			delivered_seq %s NOT NULL DEFAULT 0,
			latest_seq %s NOT NULL DEFAULT 0,
			last_inbound_at %s NOT NULL DEFAULT 0,
			last_outbound_at %s NOT NULL DEFAULT 0,
			created_at %s NOT NULL,
			updated_at %s NOT NULL
		)`, textPK, varKey, varKey, varKey, varKey, textWithDefault(""), varKey, varKey, textWithDefault(""), varKey, varKey, varKey, varKey, bigInt, bigInt, bigInt, bigInt, bigInt, bigInt, bigInt),

		fmt.Sprintf(`%s idx_conversations_agent_target ON conversations (agent_id, target)`, idxPrefix),
		fmt.Sprintf(`%s idx_conversations_agent_key ON conversations (agent_id, channel_id, conversation_key)`, idxPrefix),
		fmt.Sprintf(`%s idx_conversations_handle ON conversations (agent_id, kind, target_handle_key)`, idxPrefix),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS messages (
			id %s,
			conversation_id %s NOT NULL,
			agent_id %s NOT NULL,
			seq %s NOT NULL,
			target %s NOT NULL,
			provider_msg_id %s NOT NULL DEFAULT '',
			provider_msg_ids_json %s,
			sender_id %s NOT NULL DEFAULT '',
			sender_handle %s NOT NULL DEFAULT '',
			sender_name %s,
			sender_type %s NOT NULL,
			body %s,
			reply_to_id %s NOT NULL DEFAULT '',
			edit_of_id %s NOT NULL DEFAULT '',
			edit_version %s NOT NULL DEFAULT 0,
			mentions_agent %s NOT NULL DEFAULT 0,
			notifies_runtime %s NOT NULL DEFAULT 1,
			is_outbound %s NOT NULL DEFAULT 0,
			delivery_state %s NOT NULL DEFAULT '',
			error_message %s,
			metadata_json %s,
			created_at %s NOT NULL
		)`, textPK, varKey, varKey, bigInt, varKey, varKey, textWithDefault("[]"), varKey, varKey, textWithDefault(""), varKey, textWithDefault(""), varKey, varKey, bigInt, bigInt, bigInt, bigInt, varKey, textWithDefault(""), textWithDefault("{}"), bigInt),

		fmt.Sprintf(`%s idx_messages_conv_seq ON messages (conversation_id, seq)`, idxPrefix),
		fmt.Sprintf(`%s idx_messages_conv_notify ON messages (conversation_id, notifies_runtime, seq)`, idxPrefix),
		fmt.Sprintf(`%s idx_messages_agent_created ON messages (agent_id, created_at)`, idxPrefix),
		fmt.Sprintf(`%s idx_messages_provider_dedup ON messages (conversation_id, provider_msg_id, edit_version)`, idxPrefix),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS message_attachments (
			id %s,
			message_id %s NOT NULL,
			conversation_id %s NOT NULL,
			attachment_id %s NOT NULL DEFAULT '',
			filename %s,
			content_type %s NOT NULL DEFAULT '',
			size_bytes %s NOT NULL DEFAULT 0,
			sha256 %s NOT NULL DEFAULT '',
			local_path %s,
			status %s NOT NULL DEFAULT 'pending',
			error_reason %s,
			created_at %s NOT NULL
		)`, textPK, varKey, varKey, varKey, textWithDefault(""), varKey, bigInt, varKey, textWithDefault(""), varKey, textWithDefault(""), bigInt),

		fmt.Sprintf(`%s idx_attachments_msg ON message_attachments (message_id)`, idxPrefix),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS drafts (
			agent_id %s NOT NULL,
			conversation_id %s NOT NULL,
			target %s NOT NULL,
			body %s,
			reply_to_id %s NOT NULL DEFAULT '',
			attachments_json %s,
			snapshot_seq %s NOT NULL DEFAULT 0,
			updated_at %s NOT NULL,
			PRIMARY KEY (agent_id, conversation_id)
		)`, varKey, varKey, varKey, textWithDefault(""), varKey, textWithDefault("[]"), bigInt, bigInt),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS reminders (
			id %s,
			agent_id %s NOT NULL,
			conversation_id %s NOT NULL,
			target %s NOT NULL,
			anchor_message_id %s NOT NULL,
			anchor_sender_id %s NOT NULL DEFAULT '',
			title TEXT NOT NULL,
			status %s NOT NULL DEFAULT 'scheduled',
			fire_at %s NOT NULL,
			repeat_rule %s NOT NULL DEFAULT '',
			tz %s NOT NULL DEFAULT 'UTC',
			revision %s NOT NULL DEFAULT 1,
			last_occurrence_no %s NOT NULL DEFAULT 0,
			fired_at %s NOT NULL DEFAULT 0,
			canceled_at %s NOT NULL DEFAULT 0,
			created_at %s NOT NULL,
			updated_at %s NOT NULL
		)`, textPK, varKey, varKey, varKey, varKey, varKey, varKey, bigInt, varKey, varKey, bigInt, bigInt, bigInt, bigInt, bigInt, bigInt),

		fmt.Sprintf(`%s idx_reminders_status_fire ON reminders (status, fire_at)`, idxPrefix),
		fmt.Sprintf(`%s idx_reminders_conv ON reminders (agent_id, conversation_id)`, idxPrefix),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS runtime_attempts (
			turn_id %s,
			agent_id %s NOT NULL,
			session_id %s NOT NULL,
			client_message_id %s NOT NULL DEFAULT '',
			started_at %s NOT NULL
		)`, textPK, varKey, varKey, varKey, bigInt),

		fmt.Sprintf(`%s idx_runtime_attempts_session ON runtime_attempts (agent_id, session_id, started_at)`, idxPrefix),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS settings (
			agent_id %s NOT NULL,
			k %s NOT NULL,
			v TEXT NOT NULL,
			updated_at %s NOT NULL,
			PRIMARY KEY (agent_id, k)
		)`, varKey, medKey, bigInt),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS audit_events (
			seq %s,
			run_id %s NOT NULL,
			event_type %s NOT NULL,
			agent_id %s NOT NULL DEFAULT '',
			actor_id %s NOT NULL DEFAULT '',
			plugin_id %s NOT NULL DEFAULT '',
			payload_json %s,
			created_at %s NOT NULL
		)`, autoInc, varKey, varKey, varKey, varKey, varKey, textWithDefault("{}"), bigInt),

		fmt.Sprintf(`%s idx_audit_type_created ON audit_events (event_type, created_at)`, idxPrefix),

		// Dialect-agnostic plugin storage tables (§6.2).
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS plugin_kv (
			plugin_id %s NOT NULL,
			instance_id %s NOT NULL,
			k %s NOT NULL,
			v TEXT NOT NULL,
			expires_at %s NOT NULL DEFAULT 0,
			PRIMARY KEY (plugin_id, instance_id, k)
		)`, shortKey, medKey, varKey, bigInt),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS plugin_docs (
			plugin_id %s NOT NULL,
			instance_id %s NOT NULL,
			collection %s NOT NULL,
			doc_id %s NOT NULL,
			body TEXT NOT NULL,
			updated_at %s NOT NULL,
			PRIMARY KEY (plugin_id, instance_id, collection, doc_id)
		)`, shortKey, medKey, shortKey, medKey, bigInt),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS plugin_doc_indexes (
			plugin_id %s NOT NULL,
			instance_id %s NOT NULL,
			collection %s NOT NULL,
			field %s NOT NULL,
			val_hash %s NOT NULL DEFAULT '',
			val_text %s,
			val_num DOUBLE PRECISION,
			doc_id %s NOT NULL,
			PRIMARY KEY (plugin_id, instance_id, collection, field, doc_id)
		)`, shortKey, medKey, shortKey, shortKey, shortKey, binText, medKey),

		fmt.Sprintf(`%s idx_plugin_doc_idx_lookup ON plugin_doc_indexes (plugin_id, instance_id, collection, field, val_hash, val_num)`, idxPrefix),
	}
}
