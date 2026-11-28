package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
)

// Execer is satisfied by *sql.DB, *sql.Tx, *sql.Conn, and *DB.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect encapsulates the SQL syntax differences across database engines so core BCN
// packages remain free of database drivers and engine-specific SQL branches.
type Dialect interface {
	// Rebind converts '?' bind placeholders into the dialect's native placeholder syntax
	// (for example, $1, $2, ... for PostgreSQL).
	Rebind(query string) string
	// LowerExpr returns a SQL expression that lower-cases column (e.g. "LOWER(col)" or "unicode_lower(col)").
	LowerExpr(column string) string
	// UpsertSQL builds an INSERT ... ON CONFLICT / ON DUPLICATE KEY UPDATE statement using '?' placeholders.
	UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string
	// InsertReturningID executes an INSERT statement (using '?' placeholders) and returns
	// the generated auto-increment integer value for idColumn.
	InsertReturningID(ctx context.Context, exec Execer, query, idColumn string, args ...any) (int64, error)
	// SupportsForUpdate reports whether SELECT ... FOR UPDATE row locking is supported inside transactions.
	SupportsForUpdate() bool
	// Migrate runs idempotent schema creation/upgrades on db (may return nil when DDL is managed externally).
	Migrate(ctx context.Context, db *sql.DB) error
}

// TextSearchDialect is an optional Dialect extension enabling engine-native substring/full-text
// search indexing (such as SQLite FTS5 trigram, PostgreSQL pg_trgm, or MySQL ngram FULLTEXT).
// Returning handled=false falls back to standard ANSI LowerExpr LIKE filtering.
type TextSearchDialect interface {
	TextSearchPredicate(tableAlias, column string, fragments []string) (whereClause string, args []any, handled bool)
}

// NoMigrate wraps d so Migrate is a no-op while delegating all other Dialect methods
// (including optional TextSearchDialect support when implemented by d).
func NoMigrate(d Dialect) Dialect {
	if d == nil {
		return nil
	}
	if ts, ok := d.(TextSearchDialect); ok {
		return noMigrateTextSearchDialect{Dialect: d, ts: ts}
	}
	return noMigrateDialect{Dialect: d}
}

type noMigrateDialect struct {
	Dialect
}

func (noMigrateDialect) Migrate(context.Context, *sql.DB) error { return nil }

type noMigrateTextSearchDialect struct {
	Dialect
	ts TextSearchDialect
}

func (noMigrateTextSearchDialect) Migrate(context.Context, *sql.DB) error { return nil }

func (d noMigrateTextSearchDialect) TextSearchPredicate(tableAlias, column string, fragments []string) (string, []any, bool) {
	return d.ts.TextSearchPredicate(tableAlias, column, fragments)
}

func buildConflictUpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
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

func buildMySQLUpsertSQL(table string, columns, updateColumns []string) string {
	placeholders := make([]string, len(columns))
	for i := range placeholders {
		placeholders[i] = "?"
	}
	updates := make([]string, len(updateColumns))
	for i, col := range updateColumns {
		updates[i] = col + " = VALUES(" + col + ")"
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
		table,
		strings.Join(columns, ", "),
		strings.Join(placeholders, ", "),
		strings.Join(updates, ", "),
	)
}

func rebindDollar(query string) string {
	var b strings.Builder
	b.Grow(len(query) + 16)
	idx := 1
	inSingle := false
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if ch == '\'' {
			inSingle = !inSingle
			b.WriteByte(ch)
			continue
		}
		if ch == '?' && !inSingle {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(idx))
			idx++
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func insertLastInsertID(ctx context.Context, exec Execer, rebind func(string) string, query string, args ...any) (int64, error) {
	res, err := exec.ExecContext(ctx, rebind(query), args...)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("storage: retrieve last insert id: %w", err)
	}
	return id, nil
}

// SQLiteDialect implements Dialect for SQLite without importing any SQLite driver.
// When Migrate succeeds and SQLite provides FTS5 with the trigram tokenizer, SQLiteDialect
// automatically accelerates >=3-rune message body searches via an FTS5 trigram virtual table.
type SQLiteDialect struct {
	// UseBuiltinLower forces SQLite's built-in ASCII LOWER() instead of custom unicode_lower().
	UseBuiltinLower bool
	// DisableFTS5 skips creating and querying the optional messages_fts FTS5 trigram index.
	DisableFTS5 bool

	fts5Ready atomic.Bool
}

// NewSQLiteDialect returns a new driver-free SQLiteDialect.
func NewSQLiteDialect() *SQLiteDialect { return &SQLiteDialect{} }

func (*SQLiteDialect) Rebind(query string) string { return query }

func (d *SQLiteDialect) LowerExpr(column string) string {
	if d != nil && d.UseBuiltinLower {
		return "LOWER(" + column + ")"
	}
	return "unicode_lower(" + column + ")"
}

func (*SQLiteDialect) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	return buildConflictUpsertSQL(table, columns, conflictColumns, updateColumns)
}

func (d *SQLiteDialect) InsertReturningID(ctx context.Context, exec Execer, query, _ string, args ...any) (int64, error) {
	return insertLastInsertID(ctx, exec, d.Rebind, query, args...)
}

func (*SQLiteDialect) SupportsForUpdate() bool { return false }

func (d *SQLiteDialect) Migrate(ctx context.Context, db *sql.DB) error {
	if err := migrateWithKind(ctx, db, dialectKindSQLite); err != nil {
		return err
	}
	if d == nil || d.DisableFTS5 {
		return nil
	}
	if err := ensureSQLiteMessagesFTS5(ctx, db, d.LowerExpr); err == nil {
		d.fts5Ready.Store(true)
	}
	return nil
}

// TextSearchPredicate accelerates >=3-rune message body search fragments via SQLite FTS5 trigram
// while pairing with exact LowerExpr LIKE verification so Unicode & punctuation semantics match 0.3.
func (d *SQLiteDialect) TextSearchPredicate(tableAlias, column string, fragments []string) (string, []any, bool) {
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

// PostgresDialect implements Dialect for PostgreSQL without importing any PostgreSQL driver.
type PostgresDialect struct{}

// NewPostgresDialect returns a new driver-free PostgresDialect.
func NewPostgresDialect() PostgresDialect { return PostgresDialect{} }

func (PostgresDialect) Rebind(query string) string { return rebindDollar(query) }

func (PostgresDialect) LowerExpr(column string) string { return "LOWER(" + column + ")" }

func (PostgresDialect) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	return buildConflictUpsertSQL(table, columns, conflictColumns, updateColumns)
}

func (d PostgresDialect) InsertReturningID(ctx context.Context, exec Execer, query, idColumn string, args ...any) (int64, error) {
	var id int64
	if err := exec.QueryRowContext(ctx, d.Rebind(query+" RETURNING "+idColumn), args...).Scan(&id); err != nil {
		return 0, fmt.Errorf("storage: insert returning %s: %w", idColumn, err)
	}
	return id, nil
}

func (PostgresDialect) SupportsForUpdate() bool { return true }

func (PostgresDialect) Migrate(ctx context.Context, db *sql.DB) error {
	return migrateWithKind(ctx, db, dialectKindPostgres)
}

// MySQLDialect implements Dialect for MySQL without importing any MySQL driver.
type MySQLDialect struct{}

// NewMySQLDialect returns a new driver-free MySQLDialect.
func NewMySQLDialect() MySQLDialect { return MySQLDialect{} }

func (MySQLDialect) Rebind(query string) string { return query }

func (MySQLDialect) LowerExpr(column string) string { return "LOWER(" + column + ")" }

func (MySQLDialect) UpsertSQL(table string, columns, _, updateColumns []string) string {
	return buildMySQLUpsertSQL(table, columns, updateColumns)
}

func (d MySQLDialect) InsertReturningID(ctx context.Context, exec Execer, query, _ string, args ...any) (int64, error) {
	return insertLastInsertID(ctx, exec, d.Rebind, query, args...)
}

func (MySQLDialect) SupportsForUpdate() bool { return true }

func (MySQLDialect) Migrate(ctx context.Context, db *sql.DB) error {
	return migrateWithKind(ctx, db, dialectKindMySQL)
}

func ensureSQLiteMessagesFTS5(ctx context.Context, db *sql.DB, lowerExpr func(string) string) error {
	// Verify the configured lowering SQL function (e.g. unicode_lower) is actually registered
	// on this connection before installing FTS5 triggers that invoke it.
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

	// Store normalized lowerExpr(body) text in a standalone case-sensitive trigram FTS5 table
	// so FTS5 prefiltering matches Go's strings.ToLower / unicode_lower() semantics exactly
	// (including Unicode folds such as Turkish İ -> i that SQLite's built-in trigram folder misses).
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

var (
	_ Dialect           = (*SQLiteDialect)(nil)
	_ TextSearchDialect = (*SQLiteDialect)(nil)
	_ Dialect           = PostgresDialect{}
	_ Dialect           = MySQLDialect{}
)
