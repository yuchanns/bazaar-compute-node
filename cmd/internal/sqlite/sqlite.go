// Package sqlite provides the standalone CLI's SQLite Dialect, schema DDL, and
// modernc.org/sqlite opener. Placing it under cmd/internal restricts imports to
// cmd/bcn and cmd/bcn-migrate so core SDK packages remain 100% SQLite-free.
package sqlite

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
	"time"

	msqlite "modernc.org/sqlite"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

const (
	// startupMaintenanceBudget mirrors 0.3 contrib-sqlite/database.py:276 (60s shared open/reclaim budget).
	startupMaintenanceBudget = 60 * time.Second
	schemaModuleName         = "bcn_core"
	currentSchemaVersion     = 2
)

func init() {
	_ = msqlite.RegisterDeterministicScalarFunction("unicode_lower", 1, func(_ *msqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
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

// Dialect implements BCN's SQLite Dialect and optional FTS5 trigram TextSearchDialect
// for the standalone CLI binaries.
type Dialect struct {
	fts5Ready atomic.Bool
}

// NewDialect returns a standalone CLI SQLite Dialect.
func NewDialect() *Dialect { return &Dialect{} }

func (*Dialect) Rebind(query string) string { return query }

func (*Dialect) LowerExpr(column string) string { return "unicode_lower(" + column + ")" }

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
// while pairing with exact unicode_lower LIKE verification so Unicode & punctuation semantics match 0.3.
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

func isSharedTempDir(dir string) bool {
	clean := filepath.Clean(dir)
	if clean == "/tmp" || clean == "/private/tmp" || clean == "/var/tmp" {
		return true
	}
	if tmp := strings.TrimSpace(os.TempDir()); tmp != "" && clean == filepath.Clean(tmp) {
		return true
	}
	return false
}

func normalizeDSN(dsn string) (writerURI, readerURI, filePath string, err error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return "", "", "", fmt.Errorf("sqlite: DSN/path is required")
	}
	if dsn == ":memory:" || strings.HasPrefix(dsn, "file:") {
		return dsn, "", "", nil
	}
	absPath, err := filepath.Abs(dsn)
	if err != nil {
		return "", "", "", err
	}
	if dir := filepath.Dir(absPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", "", "", err
		}
		if runtime.GOOS != "windows" && !isSharedTempDir(dir) {
			if err := os.Chmod(dir, 0o700); err != nil {
				return "", "", "", err
			}
		}
	}
	slashed := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	base := "file:" + (&url.URL{Path: slashed}).EscapedPath()
	pragmas := "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	return base + "?" + pragmas, base + "?" + pragmas + "&_pragma=query_only(1)", absPath, nil
}

func reclaimStartup(ctx context.Context, db *sql.DB) error {
	var freelistCount int64
	if err := db.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&freelistCount); err != nil {
		return fmt.Errorf("%w: query SQLite freelist_count: %w", storage.ErrMigration, err)
	}
	if freelistCount > 0 {
		if _, err := db.ExecContext(ctx, `VACUUM`); err != nil {
			return fmt.Errorf("%w: SQLite startup VACUUM failed: %w", storage.ErrMigration, err)
		}
	}
	var busy, logPages, checkpointed int
	if err := db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logPages, &checkpointed); err != nil {
		return fmt.Errorf("%w: SQLite WAL checkpoint failed: %w", storage.ErrMigration, err)
	}
	if busy != 0 {
		return fmt.Errorf("%w: SQLite WAL checkpoint could not complete (busy=%d)", storage.ErrMigration, busy)
	}
	return nil
}

func openSQLitePools(ctx context.Context, dsn string) (writer *sql.DB, reader *sql.DB, dialect *Dialect, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	openCtx := ctx
	var cancel context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > startupMaintenanceBudget {
		openCtx, cancel = context.WithTimeout(ctx, startupMaintenanceBudget)
		defer cancel()
	}

	writerURI, readerURI, filePath, err := normalizeDSN(dsn)
	if err != nil {
		return nil, nil, nil, err
	}
	dialect = NewDialect()
	writer, err = sql.Open("sqlite", writerURI)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("sqlite: open %s: %w", dsn, err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	if err := writer.PingContext(openCtx); err != nil {
		_ = writer.Close()
		return nil, nil, nil, fmt.Errorf("sqlite: ping %s: %w", dsn, err)
	}

	if filePath != "" {
		if runtime.GOOS != "windows" {
			if err := os.Chmod(filePath, 0o600); err != nil {
				_ = writer.Close()
				return nil, nil, nil, fmt.Errorf("sqlite: chmod %s: %w", filePath, err)
			}
		}
		if err := reclaimStartup(openCtx, writer); err != nil {
			_ = writer.Close()
			return nil, nil, nil, err
		}
	}

	if err := dialect.Migrate(openCtx, writer); err != nil {
		_ = writer.Close()
		return nil, nil, nil, fmt.Errorf("sqlite: migrate %s: %w", dsn, err)
	}

	if readerURI != "" {
		reader, err = sql.Open("sqlite", readerURI)
		if err != nil {
			_ = writer.Close()
			return nil, nil, nil, fmt.Errorf("sqlite: open reader %s: %w", dsn, err)
		}
		maxReaders := max(4, runtime.NumCPU())
		reader.SetMaxOpenConns(maxReaders)
		reader.SetMaxIdleConns(min(2, maxReaders))
		if err := reader.PingContext(openCtx); err != nil {
			_ = reader.Close()
			_ = writer.Close()
			return nil, nil, nil, fmt.Errorf("sqlite: ping reader %s: %w", dsn, err)
		}
	}

	return writer, reader, dialect, nil
}

// OpenBCN opens and migrates a standalone SQLite *bcn.DB with WAL, synchronous=NORMAL,
// startup maintenance (0700/0600, freelist VACUUM, TRUNCATE checkpoint), dedicated concurrent
// query_only reader pool, transactional schema ledger, and FTS5.
func OpenBCN(ctx context.Context, dsn string) (*bcn.DB, error) {
	writer, reader, dialect, err := openSQLitePools(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &bcn.DB{
		SQL:     writer,
		ReadSQL: reader,
		Dialect: dialect,
		Key:     "sqlite:" + dsn,
	}, nil
}

// OpenStorage opens and migrates a standalone SQLite *storage.DB for CLI management and migration tools.
func OpenStorage(ctx context.Context, dsn, cacheKey string) (*storage.DB, error) {
	if cacheKey == "" {
		cacheKey = "sqlite:" + dsn
	}
	writer, reader, dialect, err := openSQLitePools(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &storage.DB{
		SQL:     writer,
		ReadSQL: reader,
		Dialect: dialect,
		Key:     cacheKey,
	}, nil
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

// Migrate creates or idempotently upgrades the standalone SQLite tables, indexes, ledger,
// and FTS5 index inside ONE atomic transaction, rejecting unknown higher schema versions (F66).
func (d *Dialect) Migrate(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("sqlite: nil *sql.DB")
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
	// When upgrading from an unversioned/pre-v2 DB, normalize legacy states/seqs and recreate indexes.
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

	if d != nil {
		if err := ensureMessagesFTS5Tx(ctx, tx, d.LowerExpr); err != nil {
			return fmt.Errorf("%w: ensure messages_fts failed: %w", storage.ErrMigration, err)
		}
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
	if d != nil {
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
	// Normalize legacy 'pending' attachment status to 0.3 'downloading'.
	if _, err := tx.ExecContext(ctx, `UPDATE message_attachments SET status = 'downloading' WHERE status = 'pending'`); err != nil {
		return err
	}
	// Normalize legacy integer 0 edit_version to empty string ''.
	if _, err := tx.ExecContext(ctx, `UPDATE messages SET edit_version = '' WHERE edit_version = 0 OR edit_version = '0'`); err != nil {
		return err
	}
	// If existing 0.4 rows have duplicate per-conversation seq values, renumber globally
	// in chronological order and remap conversation delivered_seq/latest_seq cursors.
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

		// Load current conversation cursors so we can map old per-conv cursors to new global seqs.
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
		// Temporarily shift seqs negative so updates cannot collide with existing positive seqs.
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
