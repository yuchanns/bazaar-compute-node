// Package sqlitetest provides test-only SQLite fixtures (Dialect, DDL migration, and
// modernc.org/sqlite opener) exclusively for Go unit and integration tests.
// Production packages must never import this package.
package sqlitetest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sqlite "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

const (
	schemaModuleName     = "bcn_core"
	currentSchemaVersion = 2
)

func init() {
	_ = sqlite.RegisterDeterministicScalarFunction("unicode_lower", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		switch v := args[0].(type) {
		case string:
			return strings.ToLower(v), nil
		case []byte:
			return strings.ToLower(string(v)), nil
		default:
			return strings.ToLower(fmt.Sprint(v)), nil
		}
	})
}

func assertTesting() {
	if !testing.Testing() {
		panic("sqlitetest: test-only package must not be used outside go test")
	}
}

// Dialect implements storage.Dialect and storage.TextSearchDialect for SQLite tests.
type Dialect struct {
	// UseBuiltinLower forces SQLite's built-in ASCII LOWER() instead of custom unicode_lower().
	UseBuiltinLower bool
	// DisableFTS5 skips creating and querying the optional messages_fts FTS5 trigram index.
	DisableFTS5 bool

	fts5Ready atomic.Bool
}

// NewDialect returns a test SQLite Dialect.
func NewDialect() *Dialect {
	assertTesting()
	return &Dialect{}
}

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
// while pairing with exact LowerExpr LIKE verification.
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

var memDBSeq atomic.Uint64

// Target builds a modernc.org/sqlite storage.Target for path (or ":memory:") for tests.
func Target(dsn string) (storage.Target, error) {
	assertTesting()
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return storage.Target{}, fmt.Errorf("sqlitetest: DSN/path is required")
	}
	uri := dsn
	readURI := ""
	if dsn == ":memory:" {
		uri = fmt.Sprintf("file:bcn_mem_%d?mode=memory&cache=shared&_pragma=foreign_keys(1)", memDBSeq.Add(1))
	} else if !strings.HasPrefix(dsn, "file:") {
		absPath, err := filepath.Abs(dsn)
		if err != nil {
			return storage.Target{}, err
		}
		if dir := filepath.Dir(absPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return storage.Target{}, err
			}
		}
		slashed := filepath.ToSlash(absPath)
		if !strings.HasPrefix(slashed, "/") {
			slashed = "/" + slashed
		}
		base := "file:" + (&url.URL{Path: slashed}).EscapedPath()
		pragmas := "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
		uri = base + "?" + pragmas
		readURI = base + "?" + pragmas + "&_pragma=query_only(1)"
	}
	maxReaders := max(4, runtime.NumCPU())
	return storage.Target{
		DriverName:       "sqlite",
		DSN:              uri,
		ReadDSN:          readURI,
		Dialect:          NewDialect(),
		MaxOpenConns:     1,
		MaxIdleConns:     1,
		ReadMaxOpenConns: maxReaders,
		ReadMaxIdleConns: min(2, maxReaders),
		CacheKey:         "sqlite:" + dsn,
	}, nil
}

// Open opens and migrates a pure-Go SQLite database for tests.
func Open(ctx context.Context, dsn string) (*storage.DB, error) {
	assertTesting()
	t, err := Target(dsn)
	if err != nil {
		return nil, err
	}
	// Migrate on writer before opening reader connections so WAL/DDL setup is atomic.
	readDSN := t.ReadDSN
	t.ReadDSN = ""
	db, err := storage.Open(ctx, t)
	if err != nil {
		return nil, err
	}
	if d, ok := t.Dialect.(*Dialect); ok {
		if err := d.Migrate(ctx, db.SQL); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	if readDSN != "" {
		r, err := sql.Open("sqlite", readDSN)
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		r.SetMaxOpenConns(t.ReadMaxOpenConns)
		r.SetMaxIdleConns(t.ReadMaxIdleConns)
		if err := r.PingContext(ctx); err != nil {
			_ = r.Close()
			_ = db.Close()
			return nil, err
		}
		db.ReadSQL = r
	}
	return db, nil
}

type columnUpgrade struct {
	table      string
	column     string
	sqlType    string
	defaultSQL string
}

var columnUpgrades = []columnUpgrade{
	{table: "conversations", column: "provider_target", sqlType: "TEXT", defaultSQL: "NOT NULL DEFAULT ''"},
	{table: "messages", column: "metadata_json", sqlType: "TEXT", defaultSQL: "NOT NULL DEFAULT '{}'"},
	{table: "messages", column: "provider_time_ms", sqlType: "INTEGER", defaultSQL: "DEFAULT NULL"},
	{table: "messages", column: "received_at_ms", sqlType: "INTEGER", defaultSQL: "DEFAULT NULL"},
	{table: "messages", column: "provider_attempted_at_ms", sqlType: "INTEGER", defaultSQL: "DEFAULT NULL"},
	{table: "messages", column: "completed_at_ms", sqlType: "INTEGER", defaultSQL: "DEFAULT NULL"},
	{table: "messages", column: "provider_receipt_ref", sqlType: "TEXT", defaultSQL: "NOT NULL DEFAULT ''"},
	{table: "messages", column: "error_kind", sqlType: "TEXT", defaultSQL: "NOT NULL DEFAULT ''"},
	{table: "message_attachments", column: "ordinal", sqlType: "INTEGER", defaultSQL: "NOT NULL DEFAULT 0"},
	{table: "message_attachments", column: "kind", sqlType: "TEXT", defaultSQL: "NOT NULL DEFAULT ''"},
}

// Migrate creates or idempotently upgrades the test SQLite tables, ledger, and optional FTS5 index atomically.
func (d *Dialect) Migrate(ctx context.Context, db *sql.DB) error {
	assertTesting()
	if db == nil {
		return errors.New("sqlitetest: nil *sql.DB")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: begin migration tx: %w", storage.ErrMigration, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		module TEXT PRIMARY KEY,
		version INTEGER NOT NULL,
		name TEXT NOT NULL,
		applied_at INTEGER NOT NULL
	)`); err != nil {
		return fmt.Errorf("%w: create schema_migrations: %w", storage.ErrMigration, err)
	}

	var appliedVersion int
	err = tx.QueryRowContext(ctx, `SELECT version FROM schema_migrations WHERE module = ?`, schemaModuleName).Scan(&appliedVersion)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: read schema_migrations: %w", storage.ErrMigration, err)
	}
	if appliedVersion > currentSchemaVersion {
		return fmt.Errorf("%w: unknown applied schema version %d for %s (supported <= %d)", storage.ErrMigration, appliedVersion, schemaModuleName, currentSchemaVersion)
	}

	for i, stmt := range coreTableStatements() {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%w: migration statement %d failed: %w", storage.ErrMigration, i+1, err)
		}
	}
	for _, upg := range columnUpgrades {
		if err := ensureColumnTx(ctx, tx, upg); err != nil {
			return fmt.Errorf("%w: column upgrade %s.%s failed: %w", storage.ErrMigration, upg.table, upg.column, err)
		}
	}
	if appliedVersion < currentSchemaVersion {
		if err := normalizeLegacyDataTx(ctx, tx); err != nil {
			return fmt.Errorf("%w: normalize legacy data failed: %w", storage.ErrMigration, err)
		}
		for _, dropStmt := range []string{
			`DROP INDEX IF EXISTS idx_messages_provider_dedup`,
			`DROP INDEX IF EXISTS idx_reminders_status_fire`,
		} {
			if _, err := tx.ExecContext(ctx, dropStmt); err != nil {
				return fmt.Errorf("%w: drop legacy index failed: %w", storage.ErrMigration, err)
			}
		}
	}
	for i, stmt := range coreIndexStatements() {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%w: index statement %d failed: %w", storage.ErrMigration, i+1, err)
		}
	}

	ftsEnabled := false
	if d != nil && !d.DisableFTS5 {
		if err := ensureMessagesFTS5Tx(ctx, tx, d.LowerExpr); err != nil {
			return fmt.Errorf("%w: ensure messages_fts failed: %w", storage.ErrMigration, err)
		}
		ftsEnabled = true
	}

	if appliedVersion < currentSchemaVersion {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations (module, version, name, applied_at) VALUES (?, ?, ?, ?)
			 ON CONFLICT(module) DO UPDATE SET version = excluded.version, name = excluded.name, applied_at = excluded.applied_at`,
			schemaModuleName, currentSchemaVersion, "strict_03_parity", time.Now().UTC().UnixMilli(),
		); err != nil {
			return fmt.Errorf("%w: record schema version: %w", storage.ErrMigration, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%w: commit migration tx: %w", storage.ErrMigration, err)
	}
	if d != nil && ftsEnabled {
		d.fts5Ready.Store(true)
	}
	return nil
}

func hasColumnTx(ctx context.Context, tx *sql.Tx, table, column string) (bool, error) {
	rows, err := tx.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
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

func ensureColumnTx(ctx context.Context, tx *sql.Tx, u columnUpgrade) error {
	exists, err := hasColumnTx(ctx, tx, u.table, u.column)
	if err != nil || exists {
		return err
	}
	stmt := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s %s`, u.table, u.column, u.sqlType, u.defaultSQL)
	if _, err := tx.ExecContext(ctx, stmt); err != nil {
		low := strings.ToLower(err.Error())
		if strings.Contains(low, "duplicate column") || strings.Contains(low, "already exists") {
			return nil
		}
		return err
	}
	return nil
}

func normalizeLegacyDataTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `UPDATE message_attachments SET status = 'downloading' WHERE status = 'pending'`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE messages SET edit_version = '' WHERE edit_version = 0 OR edit_version = '0'`); err != nil {
		return err
	}
	var total, distinct int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(DISTINCT seq) FROM messages`).Scan(&total, &distinct); err != nil {
		return err
	}
	if total > distinct {
		rows, err := tx.QueryContext(ctx, `SELECT id, conversation_id, seq FROM messages ORDER BY created_at ASC, seq ASC, id ASC`)
		if err != nil {
			return err
		}
		type rowRec struct {
			id     string
			convID string
			oldSeq int64
		}
		var recs []rowRec
		for rows.Next() {
			var r rowRec
			if err := rows.Scan(&r.id, &r.convID, &r.oldSeq); err != nil {
				rows.Close()
				return err
			}
			recs = append(recs, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		cRows, err := tx.QueryContext(ctx, `SELECT id, delivered_seq, latest_seq FROM conversations`)
		if err != nil {
			return err
		}
		type convCursor struct {
			delivered int64
			latest    int64
		}
		cursors := make(map[string]convCursor)
		for cRows.Next() {
			var cid string
			var d, l int64
			if err := cRows.Scan(&cid, &d, &l); err != nil {
				cRows.Close()
				return err
			}
			cursors[cid] = convCursor{delivered: d, latest: l}
		}
		if err := cRows.Err(); err != nil {
			cRows.Close()
			return err
		}
		cRows.Close()

		newDelivered := make(map[string]int64, len(cursors))
		newLatest := make(map[string]int64, len(cursors))
		if _, err := tx.ExecContext(ctx, `UPDATE messages SET seq = -rowid`); err != nil {
			return err
		}
		for i, r := range recs {
			newSeq := int64(i + 1)
			if _, err := tx.ExecContext(ctx, `UPDATE messages SET seq = ? WHERE id = ?`, newSeq, r.id); err != nil {
				return err
			}
			cur := cursors[r.convID]
			if cur.delivered > 0 && r.oldSeq <= cur.delivered && newSeq > newDelivered[r.convID] {
				newDelivered[r.convID] = newSeq
			}
			if newSeq > newLatest[r.convID] {
				newLatest[r.convID] = newSeq
			}
		}
		for cid := range cursors {
			if _, err := tx.ExecContext(ctx, `UPDATE conversations SET delivered_seq = ?, latest_seq = ? WHERE id = ?`, newDelivered[cid], newLatest[cid], cid); err != nil {
				return err
			}
		}
	}
	return nil
}

func coreTableStatements() []string {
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
			review_status TEXT NOT NULL DEFAULT 'pending' CHECK (review_status IN ('pending', 'approved', 'denied')),
			following INTEGER NOT NULL DEFAULT 0 CHECK (following IN (0, 1)),
			delivered_seq INTEGER NOT NULL DEFAULT 0,
			latest_seq INTEGER NOT NULL DEFAULT 0,
			last_inbound_at INTEGER NOT NULL DEFAULT 0,
			last_outbound_at INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		)`,

		`CREATE TABLE IF NOT EXISTS messages (
			id TEXT PRIMARY KEY,
			conversation_id TEXT NOT NULL,
			agent_id TEXT NOT NULL,
			seq INTEGER NOT NULL UNIQUE CHECK (seq > 0),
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
			edit_version TEXT NOT NULL DEFAULT '',
			mentions_agent INTEGER NOT NULL DEFAULT 0 CHECK (mentions_agent IN (0, 1)),
			notifies_runtime INTEGER NOT NULL DEFAULT 1 CHECK (notifies_runtime IN (0, 1)),
			is_outbound INTEGER NOT NULL DEFAULT 0 CHECK (is_outbound IN (0, 1)),
			delivery_state TEXT NOT NULL DEFAULT '' CHECK (delivery_state IN ('', 'pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
			error_message TEXT NOT NULL DEFAULT '',
			metadata_json TEXT NOT NULL DEFAULT '{}',
			provider_time_ms INTEGER DEFAULT NULL,
			received_at_ms INTEGER DEFAULT NULL,
			provider_attempted_at_ms INTEGER DEFAULT NULL,
			completed_at_ms INTEGER DEFAULT NULL,
			provider_receipt_ref TEXT NOT NULL DEFAULT '',
			error_kind TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			CHECK ((is_outbound = 0 AND delivery_state = '') OR (is_outbound = 1 AND delivery_state != ''))
		)`,

		`CREATE TABLE IF NOT EXISTS message_attachments (
			id TEXT PRIMARY KEY,
			message_id TEXT NOT NULL,
			conversation_id TEXT NOT NULL,
			attachment_id TEXT NOT NULL DEFAULT '',
			ordinal INTEGER NOT NULL DEFAULT 0,
			filename TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL DEFAULT '',
			content_type TEXT NOT NULL DEFAULT '',
			size_bytes INTEGER NOT NULL DEFAULT 0,
			sha256 TEXT NOT NULL DEFAULT '',
			local_path TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'downloading' CHECK (status IN ('downloading', 'ready', 'failed')),
			error_reason TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL
		)`,

		`CREATE TABLE IF NOT EXISTS reminders (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			conversation_id TEXT NOT NULL,
			target TEXT NOT NULL,
			anchor_message_id TEXT NOT NULL,
			anchor_sender_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'scheduled' CHECK (status IN ('scheduled', 'fired', 'canceled')),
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

		`CREATE TABLE IF NOT EXISTS runtime_attempts (
			turn_id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			session_id TEXT NOT NULL,
			client_message_id TEXT NOT NULL DEFAULT '',
			started_at INTEGER NOT NULL
		)`,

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
	}
}

func coreIndexStatements() []string {
	return []string{
		`CREATE INDEX IF NOT EXISTS idx_conversations_agent_target ON conversations (agent_id, target)`,
		`CREATE INDEX IF NOT EXISTS idx_conversations_agent_key ON conversations (agent_id, channel_id, conversation_key)`,
		`CREATE INDEX IF NOT EXISTS idx_conversations_handle ON conversations (agent_id, kind, target_handle_key)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_seq_unique ON messages (seq)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_conv_seq ON messages (conversation_id, seq)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_conv_notify ON messages (conversation_id, notifies_runtime, seq)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_agent_created ON messages (agent_id, created_at)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_provider_dedup ON messages (conversation_id, provider_msg_id, edit_version) WHERE is_outbound = 0 AND provider_msg_id != ''`,
		`CREATE INDEX IF NOT EXISTS idx_attachments_msg ON message_attachments (message_id)`,
		`CREATE INDEX IF NOT EXISTS idx_attachments_msg_ordinal ON message_attachments (message_id, ordinal, id)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_status_fire ON reminders (status, fire_at, agent_id, id)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_conv ON reminders (agent_id, conversation_id)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_conv_status ON reminders (agent_id, conversation_id, status, updated_at, id)`,
		`CREATE INDEX IF NOT EXISTS idx_runtime_attempts_session ON runtime_attempts (agent_id, session_id, started_at)`,
		`CREATE INDEX IF NOT EXISTS idx_plugin_doc_idx_lookup ON plugin_doc_indexes (plugin_id, instance_id, collection, field, val_hash, val_num)`,
	}
}

func ensureMessagesFTS5Tx(ctx context.Context, tx *sql.Tx, lowerExpr func(string) string) error {
	var probe string
	if err := tx.QueryRowContext(ctx, `SELECT `+lowerExpr(`'A'`)).Scan(&probe); err != nil {
		return err
	}

	lowerNewBody := lowerExpr("new.body")
	lowerBody := lowerExpr("body")

	var tableSQL, triggerSQL string
	tableErr := tx.QueryRowContext(ctx, `SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'table' AND name = 'messages_fts' LIMIT 1`).Scan(&tableSQL)
	if tableErr != nil && !errors.Is(tableErr, sql.ErrNoRows) {
		return tableErr
	}
	trigErr := tx.QueryRowContext(ctx, `SELECT COALESCE(sql, '') FROM sqlite_master WHERE type = 'trigger' AND name = 'messages_fts_ai' LIMIT 1`).Scan(&triggerSQL)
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
	return nil
}
