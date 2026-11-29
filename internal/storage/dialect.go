package storage

import (
	"context"
	"database/sql"
)

// Execer is satisfied by *sql.DB, *sql.Tx, *sql.Conn, and *DB.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect encapsulates the SQL syntax differences across database engines so core BCN
// packages remain free of database drivers, DDL migrations, and concrete engine implementations.
type Dialect interface {
	// Rebind converts '?' bind placeholders into the dialect's native placeholder syntax
	// (for example, $1, $2, ... for PostgreSQL).
	Rebind(query string) string
	// LowerExpr returns a SQL expression that lower-cases column (e.g. "LOWER(col)" or "unicode_lower(col)").
	LowerExpr(column string) string
	// UpsertSQL builds an INSERT ... ON CONFLICT / ON DUPLICATE KEY UPDATE statement using '?' placeholders.
	UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string
	// SupportsForUpdate reports whether SELECT ... FOR UPDATE row locking is supported inside transactions.
	SupportsForUpdate() bool
}

// TextSearchDialect is an optional Dialect extension enabling engine-native substring/full-text
// search indexing (such as SQLite FTS5 trigram, PostgreSQL pg_trgm, or MySQL ngram FULLTEXT).
// Returning handled=false falls back to standard ANSI LowerExpr LIKE filtering.
type TextSearchDialect interface {
	TextSearchPredicate(tableAlias, column string, fragments []string) (whereClause string, args []any, handled bool)
}
