// Package sqlitedialect provides the SQLite Dialect, FTS5 trigram TextSearchDialect, and
// SQLite schema DDL used exclusively by the standalone CLI binaries (cmd/bcn, cmd/bcn-migrate)
// and Go tests. Core SDK packages (package bcn, internal/storage, internal/node/*) never import it.
package sqlitedialect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
)

// Dialect implements BCN's SQLite Dialect and optional FTS5 trigram TextSearchDialect
// without importing any SQLite driver.
type Dialect struct {
	// UseBuiltinLower forces SQLite's built-in ASCII LOWER() instead of custom unicode_lower().
	UseBuiltinLower bool
	// DisableFTS5 skips creating and querying the optional messages_fts FTS5 trigram index.
	DisableFTS5 bool

	fts5Ready atomic.Bool
}

// New returns a new driver-free SQLite Dialect.
func New() *Dialect { return &Dialect{} }

func (*Dialect) Rebind(query string) string { return query }

func (d *Dialect) LowerExpr(column string) string {
	if d != nil && d.UseBuiltinLower {
		return "LOWER(" + column + ")"
	}
	return "unicode_lower(" + column + ")"
}

func (*Dialect) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	placeholders := make([]string, len(columns))
	for i := range placeholders {
		placeholders[i] = "?"
	}
	updates := make([]string, len(updateColumns))
	for i, col := range updateColumns {
		updates[i] = col + " = excluded." + col
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s) ON CONFLICT(%s) DO UPDATE SET %s",
		table,
		strings.Join(columns, ", "),
		strings.Join(placeholders, ", "),
		strings.Join(conflictColumns, ", "),
		strings.Join(updates, ", "),
	)
}

func (*Dialect) SupportsForUpdate() bool { return false }

// TextSearchPredicate accelerates >=3-rune message body search fragments via SQLite FTS5 trigram
// while pairing with exact LowerExpr LIKE verification so Unicode & punctuation semantics match 0.3.
func (d *Dialect) TextSearchPredicate(tableAlias, column string, fragments []string) (string, []any, bool) {
	if d == nil || !d.fts5Ready.Load() || column != "body" || len(fragments) == 0 {
		return "", nil, false
	}
	var ftsTerms []string
	for _, frag := range fragments {
		lowered := strings.ToLower(frag)
		if len([]rune(lowered)) >= 3 {
			escaped := strings.ReplaceAll(lowered, `"`, `""`)
			ftsTerms = append(ftsTerms, `"`+escaped+`"`)
		}
	}
	if len(ftsTerms) == 0 {
		return "", nil, false
	}
	var clauses []string
	var args []any
	clauses = append(clauses, tableAlias+`.rowid IN (SELECT rowid FROM messages_fts WHERE messages_fts MATCH ?)`)
	args = append(args, strings.Join(ftsTerms, " "))
	lowerCol := d.LowerExpr(tableAlias + "." + column)
	for _, frag := range fragments {
		clauses = append(clauses, lowerCol+` LIKE ? ESCAPE '!'`)
		args = append(args, "%"+escapeLikePattern(strings.ToLower(frag))+"%")
	}
	return strings.Join(clauses, " AND "), args, true
}

func escapeLikePattern(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '!' || r == '%' || r == '_' {
			b.WriteByte('!')
		}
		b.WriteRune(r)
	}
	return b.String()
}

type columnUpgrade struct {
	table      string
	column     string
	defaultVal string
}

var sqliteColumnUpgrades = []columnUpgrade{
	{table: "conversations", column: "provider_target", defaultVal: ""},
	{table: "messages", column: "metadata_json", defaultVal: "{}"},
}

// Migrate creates or idempotently upgrades the standalone SQLite tables and optional FTS5 index.
func (d *Dialect) Migrate(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("sqlitedialect: nil *sql.DB")
	}
	for i, stmt := range sqliteCoreStatements() {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("sqlitedialect: migration statement %d failed: %w", i+1, err)
		}
	}
	for _, upg := range sqliteColumnUpgrades {
		if err := ensureSQLiteColumn(ctx, db, upg); err != nil {
			return fmt.Errorf("sqlitedialect: column upgrade %s.%s failed: %w", upg.table, upg.column, err)
		}
	}
	if d == nil || d.DisableFTS5 {
		return nil
	}
	if err := ensureSQLiteMessagesFTS5(ctx, db, d.LowerExpr); err == nil {
		d.fts5Ready.Store(true)
	}
	return nil
}

func hasSQLiteColumn(ctx context.Context, db *sql.DB, table, column string) (bool, error) {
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
}

func ensureSQLiteColumn(ctx context.Context, db *sql.DB, u columnUpgrade) error {
	exists, err := hasSQLiteColumn(ctx, db, u.table, u.column)
	if err != nil || exists {
		return err
	}
	escapedDefault := strings.ReplaceAll(u.defaultVal, "'", "''")
	stmt := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s TEXT NOT NULL DEFAULT '%s'`, u.table, u.column, escapedDefault)
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		low := strings.ToLower(err.Error())
		if strings.Contains(low, "duplicate column") || strings.Contains(low, "already exists") {
			return nil
		}
		return err
	}
	return nil
}

func sqliteCoreStatements() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS conversations (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			channel_id TEXT NOT NULL,
			target TEXT NOT NULL,
			conversation_key TEXT NOT NULL,
			provider_target TEXT NOT NULL DEFAULT '',
			parent_conversation_id TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL,
			display_name TEXT NOT NULL DEFAULT '',
			target_handle TEXT NOT NULL DEFAULT '',
			target_handle_key TEXT NOT NULL DEFAULT '',
			channel_identity TEXT NOT NULL DEFAULT '',
			review_status TEXT NOT NULL DEFAULT 'pending',
			following INTEGER NOT NULL DEFAULT 0,
			delivered_seq INTEGER NOT NULL DEFAULT 0,
			latest_seq INTEGER NOT NULL DEFAULT 0,
			last_inbound_at INTEGER NOT NULL DEFAULT 0,
			last_outbound_at INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_conversations_agent_target ON conversations (agent_id, target)`,
		`CREATE INDEX IF NOT EXISTS idx_conversations_agent_key ON conversations (agent_id, channel_id, conversation_key)`,
		`CREATE INDEX IF NOT EXISTS idx_conversations_handle ON conversations (agent_id, kind, target_handle_key)`,

		`CREATE TABLE IF NOT EXISTS messages (
			id TEXT PRIMARY KEY,
			conversation_id TEXT NOT NULL,
			agent_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			target TEXT NOT NULL,
			provider_msg_id TEXT NOT NULL DEFAULT '',
			provider_msg_ids_json TEXT NOT NULL DEFAULT '[]',
			sender_id TEXT NOT NULL DEFAULT '',
			sender_handle TEXT NOT NULL DEFAULT '',
			sender_name TEXT NOT NULL DEFAULT '',
			sender_type TEXT NOT NULL,
			body TEXT NOT NULL DEFAULT '',
			reply_to_id TEXT NOT NULL DEFAULT '',
			edit_of_id TEXT NOT NULL DEFAULT '',
			edit_version INTEGER NOT NULL DEFAULT 0,
			mentions_agent INTEGER NOT NULL DEFAULT 0,
			notifies_runtime INTEGER NOT NULL DEFAULT 1,
			is_outbound INTEGER NOT NULL DEFAULT 0,
			delivery_state TEXT NOT NULL DEFAULT '',
			error_message TEXT NOT NULL DEFAULT '',
			metadata_json TEXT NOT NULL DEFAULT '{}',
			created_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_conv_seq ON messages (conversation_id, seq)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_conv_notify ON messages (conversation_id, notifies_runtime, seq)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_agent_created ON messages (agent_id, created_at)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_provider_dedup ON messages (conversation_id, provider_msg_id, edit_version)`,

		`CREATE TABLE IF NOT EXISTS message_attachments (
			id TEXT PRIMARY KEY,
			message_id TEXT NOT NULL,
			conversation_id TEXT NOT NULL,
			attachment_id TEXT NOT NULL DEFAULT '',
			filename TEXT NOT NULL DEFAULT '',
			content_type TEXT NOT NULL DEFAULT '',
			size_bytes INTEGER NOT NULL DEFAULT 0,
			sha256 TEXT NOT NULL DEFAULT '',
			local_path TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'pending',
			error_reason TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_attachments_msg ON message_attachments (message_id)`,

		`CREATE TABLE IF NOT EXISTS reminders (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			conversation_id TEXT NOT NULL,
			target TEXT NOT NULL,
			anchor_message_id TEXT NOT NULL,
			anchor_sender_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'scheduled',
			fire_at INTEGER NOT NULL,
			repeat_rule TEXT NOT NULL DEFAULT '',
			tz TEXT NOT NULL DEFAULT 'UTC',
			revision INTEGER NOT NULL DEFAULT 1,
			last_occurrence_no INTEGER NOT NULL DEFAULT 0,
			fired_at INTEGER NOT NULL DEFAULT 0,
			canceled_at INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_status_fire ON reminders (status, fire_at)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_conv ON reminders (agent_id, conversation_id)`,

		`CREATE TABLE IF NOT EXISTS runtime_attempts (
			turn_id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			session_id TEXT NOT NULL,
			client_message_id TEXT NOT NULL DEFAULT '',
			started_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_runtime_attempts_session ON runtime_attempts (agent_id, session_id, started_at)`,

		`CREATE TABLE IF NOT EXISTS settings (
			agent_id TEXT NOT NULL,
			k TEXT NOT NULL,
			v TEXT NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY (agent_id, k)
		)`,

		`CREATE TABLE IF NOT EXISTS plugin_kv (
			plugin_id TEXT NOT NULL,
			instance_id TEXT NOT NULL,
			k TEXT NOT NULL,
			v TEXT NOT NULL,
			expires_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (plugin_id, instance_id, k)
		)`,

		`CREATE TABLE IF NOT EXISTS plugin_docs (
			plugin_id TEXT NOT NULL,
			instance_id TEXT NOT NULL,
			collection TEXT NOT NULL,
			doc_id TEXT NOT NULL,
			body TEXT NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY (plugin_id, instance_id, collection, doc_id)
		)`,

		`CREATE TABLE IF NOT EXISTS plugin_doc_indexes (
			plugin_id TEXT NOT NULL,
			instance_id TEXT NOT NULL,
			collection TEXT NOT NULL,
			field TEXT NOT NULL,
			val_hash TEXT NOT NULL DEFAULT '',
			val_text TEXT NOT NULL DEFAULT '',
			val_num DOUBLE PRECISION,
			doc_id TEXT NOT NULL,
			PRIMARY KEY (plugin_id, instance_id, collection, field, doc_id)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_plugin_doc_idx_lookup ON plugin_doc_indexes (plugin_id, instance_id, collection, field, val_hash, val_num)`,
	}
}

func ensureSQLiteMessagesFTS5(ctx context.Context, db *sql.DB, lowerExpr func(string) string) error {
	var probe string
	if err := db.QueryRowContext(ctx, `SELECT `+lowerExpr(`'A'`)).Scan(&probe); err != nil {
		return err
	}

	lowerNewBody := lowerExpr("new.body")
	lowerBody := lowerExpr("body")

	var tableSQL, triggerSQL string
	tableErr := db.QueryRowContext(ctx, `SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'table' AND name = 'messages_fts' LIMIT 1`).Scan(&tableSQL)
	if tableErr != nil && !errors.Is(tableErr, sql.ErrNoRows) {
		return tableErr
	}
	trigErr := db.QueryRowContext(ctx, `SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'trigger' AND name = 'messages_fts_ai' LIMIT 1`).Scan(&triggerSQL)
	if trigErr != nil && !errors.Is(trigErr, sql.ErrNoRows) {
		return trigErr
	}
	lowTable := strings.ToLower(tableSQL)
	if tableErr == nil && trigErr == nil &&
		strings.Contains(lowTable, "case_sensitive 1") &&
		!strings.Contains(lowTable, "content=") &&
		strings.Contains(strings.ToLower(triggerSQL), strings.ToLower(lowerNewBody)) {
		return nil
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmts := []string{
		`DROP TRIGGER IF EXISTS messages_fts_ai`,
		`DROP TRIGGER IF EXISTS messages_fts_ad`,
		`DROP TRIGGER IF EXISTS messages_fts_au`,
		`DROP TABLE IF EXISTS messages_fts`,
		`CREATE VIRTUAL TABLE messages_fts USING fts5(body, tokenize='trigram case_sensitive 1')`,
		`CREATE TRIGGER messages_fts_ai AFTER INSERT ON messages BEGIN
			INSERT INTO messages_fts(rowid, body) VALUES (new.rowid, ` + lowerNewBody + `);
		END`,
		`CREATE TRIGGER messages_fts_ad AFTER DELETE ON messages BEGIN
			DELETE FROM messages_fts WHERE rowid = old.rowid;
		END`,
		`CREATE TRIGGER messages_fts_au AFTER UPDATE OF body ON messages BEGIN
			DELETE FROM messages_fts WHERE rowid = old.rowid;
			INSERT INTO messages_fts(rowid, body) VALUES (new.rowid, ` + lowerNewBody + `);
		END`,
		`INSERT INTO messages_fts(rowid, body) SELECT rowid, ` + lowerBody + ` FROM messages`,
	}
	for _, stmt := range stmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return tx.Commit()
}
