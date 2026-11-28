package bcn

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// DBScope identifies which subsystem is requesting a database connection through DBSource.DB(ctx).
type DBScope string

const (
	// DBScopeNode identifies node-level lifecycle calls such as startup schema migration.
	DBScopeNode DBScope = DBScope(storage.DBScopeNode)
	// DBScopeConversation covers conversation-coupled tables (conversations, messages,
	// message_attachments, drafts, reminders, runtime_attempts, and settings), which share
	// SQL joins and transactions and therefore always resolve together.
	DBScopeConversation DBScope = DBScope(storage.DBScopeConversation)
	// DBScopeAudit covers the audit_events table.
	DBScopeAudit DBScope = DBScope(storage.DBScopeAudit)
	// DBScopePlugin covers plugin storage tables (plugin_kv, plugin_docs, plugin_doc_indexes).
	DBScopePlugin DBScope = DBScope(storage.DBScopePlugin)
)

// ErrRouteRequired may be returned by a multi-tenant DBSource when ctx carries no routing metadata.
// BCN treats ErrRouteRequired gracefully on startup migration, node-level audit events, and idle background scans.
var ErrRouteRequired = storage.ErrRouteRequired

// WithRouteMeta attaches a defensive deep copy of meta to ctx for multi-tenant DBSource routing.
func WithRouteMeta(ctx context.Context, meta map[string]any) context.Context {
	return storage.WithRouteMeta(ctx, meta)
}

// RouteMetaFromContext returns a defensive deep copy of the routing metadata stored in ctx, or nil if absent.
func RouteMetaFromContext(ctx context.Context) map[string]any {
	return storage.RouteMetaFromContext(ctx)
}

// RouteKeyFromMeta derives a canonical deterministic routing key from meta (empty when meta is empty).
func RouteKeyFromMeta(meta map[string]any) string {
	return storage.RouteKeyFromMeta(meta)
}

// WithDBScope attaches scope to ctx before invoking DBSource.DB(ctx).
func WithDBScope(ctx context.Context, scope DBScope) context.Context {
	return storage.WithDBScope(ctx, storage.DBScope(scope))
}

// DBScopeFromContext returns the subsystem DBScope stored in ctx, or empty string if unset.
func DBScopeFromContext(ctx context.Context) DBScope {
	return DBScope(storage.DBScopeFromContext(ctx))
}

// Execer is satisfied by *sql.DB, *sql.Tx, and *sql.Conn.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect encapsulates the SQL syntax differences across database engines without binding BCN
// to any SQL driver or ORM. Callers may use the built-in zero-driver SQLiteDialect, PostgresDialect,
// or MySQLDialect, wrap one with NoMigrate, or supply a custom Dialect implementation.
type Dialect interface {
	Rebind(query string) string
	LowerExpr(column string) string
	UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string
	InsertReturningID(ctx context.Context, exec Execer, query, idColumn string, args ...any) (int64, error)
	SupportsForUpdate() bool
	Migrate(ctx context.Context, db *sql.DB) error
}

// TextSearchDialect is an optional Dialect extension enabling engine-native substring or full-text
// search acceleration (such as SQLite FTS5 trigram, PostgreSQL pg_trgm, or MySQL ngram FULLTEXT).
type TextSearchDialect interface {
	TextSearchPredicate(tableAlias, column string, fragments []string) (whereClause string, args []any, handled bool)
}

// NoMigrate wraps d so Migrate is a no-op while preserving all other Dialect methods
// (including TextSearchDialect when implemented by d).
func NoMigrate(d Dialect) Dialect {
	if d == nil {
		return nil
	}
	if ts, ok := d.(TextSearchDialect); ok {
		return noMigrateTextSearchDialect{Dialect: d, ts: ts}
	}
	return noMigrateDialect{Dialect: d}
}

type noMigrateDialect struct{ Dialect }

func (noMigrateDialect) Migrate(context.Context, *sql.DB) error { return nil }

type noMigrateTextSearchDialect struct {
	Dialect
	ts TextSearchDialect
}

func (noMigrateTextSearchDialect) Migrate(context.Context, *sql.DB) error { return nil }

func (d noMigrateTextSearchDialect) TextSearchPredicate(tableAlias, column string, fragments []string) (string, []any, bool) {
	return d.ts.TextSearchPredicate(tableAlias, column, fragments)
}

// SQLiteDialect implements Dialect (and optional FTS5 trigram TextSearchDialect) for SQLite
// without importing any SQLite driver.
type SQLiteDialect struct {
	inner *storage.SQLiteDialect
}

// NewSQLiteDialect returns a zero-driver SQLite Dialect using unicode_lower() and optional FTS5 trigram acceleration.
func NewSQLiteDialect() *SQLiteDialect {
	return &SQLiteDialect{inner: storage.NewSQLiteDialect()}
}

// WithBuiltinLower configures SQLiteDialect to use SQLite's built-in ASCII LOWER() instead of custom unicode_lower().
func (d *SQLiteDialect) WithBuiltinLower() *SQLiteDialect {
	d.inner.UseBuiltinLower = true
	return d
}

// WithoutFTS5 disables SQLite FTS5 trigram virtual table creation and query acceleration.
func (d *SQLiteDialect) WithoutFTS5() *SQLiteDialect {
	d.inner.DisableFTS5 = true
	return d
}

func (d *SQLiteDialect) Rebind(query string) string     { return d.inner.Rebind(query) }
func (d *SQLiteDialect) LowerExpr(column string) string { return d.inner.LowerExpr(column) }
func (d *SQLiteDialect) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	return d.inner.UpsertSQL(table, columns, conflictColumns, updateColumns)
}
func (d *SQLiteDialect) InsertReturningID(ctx context.Context, exec Execer, query, idColumn string, args ...any) (int64, error) {
	return d.inner.InsertReturningID(ctx, exec, query, idColumn, args...)
}
func (d *SQLiteDialect) SupportsForUpdate() bool                    { return d.inner.SupportsForUpdate() }
func (d *SQLiteDialect) Migrate(ctx context.Context, db *sql.DB) error { return d.inner.Migrate(ctx, db) }
func (d *SQLiteDialect) TextSearchPredicate(tableAlias, column string, fragments []string) (string, []any, bool) {
	return d.inner.TextSearchPredicate(tableAlias, column, fragments)
}

// PostgresDialect implements Dialect for PostgreSQL without importing any PostgreSQL driver.
type PostgresDialect struct {
	inner storage.PostgresDialect
}

// NewPostgresDialect returns a zero-driver PostgreSQL Dialect.
func NewPostgresDialect() PostgresDialect {
	return PostgresDialect{inner: storage.NewPostgresDialect()}
}

func (d PostgresDialect) Rebind(query string) string     { return d.inner.Rebind(query) }
func (d PostgresDialect) LowerExpr(column string) string { return d.inner.LowerExpr(column) }
func (d PostgresDialect) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	return d.inner.UpsertSQL(table, columns, conflictColumns, updateColumns)
}
func (d PostgresDialect) InsertReturningID(ctx context.Context, exec Execer, query, idColumn string, args ...any) (int64, error) {
	return d.inner.InsertReturningID(ctx, exec, query, idColumn, args...)
}
func (d PostgresDialect) SupportsForUpdate() bool                    { return d.inner.SupportsForUpdate() }
func (d PostgresDialect) Migrate(ctx context.Context, db *sql.DB) error { return d.inner.Migrate(ctx, db) }

// MySQLDialect implements Dialect for MySQL without importing any MySQL driver.
type MySQLDialect struct {
	inner storage.MySQLDialect
}

// NewMySQLDialect returns a zero-driver MySQL Dialect.
func NewMySQLDialect() MySQLDialect {
	return MySQLDialect{inner: storage.NewMySQLDialect()}
}

func (d MySQLDialect) Rebind(query string) string     { return d.inner.Rebind(query) }
func (d MySQLDialect) LowerExpr(column string) string { return d.inner.LowerExpr(column) }
func (d MySQLDialect) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	return d.inner.UpsertSQL(table, columns, conflictColumns, updateColumns)
}
func (d MySQLDialect) InsertReturningID(ctx context.Context, exec Execer, query, idColumn string, args ...any) (int64, error) {
	return d.inner.InsertReturningID(ctx, exec, query, idColumn, args...)
}
func (d MySQLDialect) SupportsForUpdate() bool                    { return d.inner.SupportsForUpdate() }
func (d MySQLDialect) Migrate(ctx context.Context, db *sql.DB) error { return d.inner.Migrate(ctx, db) }

// DB pairs a caller-provided *sql.DB pool with its SQL Dialect.
// *DB implements DBSource directly for single-database deployments.
type DB struct {
	SQL     *sql.DB
	Dialect Dialect
	Key     string
}

// NewDB wraps an existing *sql.DB pool and Dialect into a *DB (usable directly as a DBSource).
func NewDB(sqlDB *sql.DB, dialect Dialect) *DB {
	return &DB{SQL: sqlDB, Dialect: dialect}
}

// DB satisfies DBSource for static single-database usage.
func (d *DB) DB(context.Context) (*DB, error) {
	if d == nil || d.SQL == nil {
		return nil, errors.New("bcn: nil *sql.DB")
	}
	if d.Dialect == nil {
		return nil, errors.New("bcn: nil Dialect")
	}
	return d, nil
}

// Close closes the underlying *sql.DB connection pool.
func (d *DB) Close() error {
	if d == nil || d.SQL == nil {
		return nil
	}
	return d.SQL.Close()
}

// Migrate runs idempotent BCN schema creation and column upgrades via d.Dialect.
func (d *DB) Migrate(ctx context.Context) error {
	if d == nil || d.SQL == nil {
		return errors.New("bcn: nil *sql.DB")
	}
	if d.Dialect == nil {
		return errors.New("bcn: nil Dialect")
	}
	return d.Dialect.Migrate(ctx, d.SQL)
}

// DBSource resolves the active *DB for ctx (which may carry RouteMeta and DBScope)
// and releases any owned connection pools when Node.Close is called.
type DBSource interface {
	DB(ctx context.Context) (*DB, error)
	Close() error
}

// DBSourceFunc adapts a function into a DBSource whose Close is a no-op
// (convenient when borrowing externally managed *sql.DB pools).
type DBSourceFunc func(ctx context.Context) (*DB, error)

func (f DBSourceFunc) DB(ctx context.Context) (*DB, error) { return f(ctx) }
func (DBSourceFunc) Close() error                          { return nil }

// DBTarget describes a database connection opened via database/sql with a caller-registered driver.
type DBTarget struct {
	DriverName      string
	DSN             string
	Dialect         Dialect
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	CacheKey        string
	SkipMigrate     bool
}

// OpenDB opens a database connection using a caller-registered database/sql driver, verifies
// connectivity, and runs target.Dialect.Migrate unless target.SkipMigrate is true.
func OpenDB(ctx context.Context, target DBTarget) (*DB, error) {
	st, err := storage.Open(ctx, toInternalTarget(target))
	if err != nil {
		return nil, err
	}
	return &DB{
		SQL:     st.SQL,
		Dialect: target.Dialect,
		Key:     st.Key,
	}, nil
}

// DBResolver resolves a request context (carrying RouteMeta and DBScope) into a DBTarget.
type DBResolver interface {
	Resolve(ctx context.Context) (DBTarget, error)
}

// DBResolverFunc adapts a function into a DBResolver.
type DBResolverFunc func(ctx context.Context) (DBTarget, error)

func (f DBResolverFunc) Resolve(ctx context.Context) (DBTarget, error) { return f(ctx) }

// PoolManager caches and drains dynamically resolved *DB pools with bounded LRU eviction
// and implements DBSource directly.
type PoolManager struct {
	inner *storage.PoolManager
}

// NewPoolManager creates a PoolManager backed by resolver with at most maxPools open pools.
func NewPoolManager(resolver DBResolver, maxPools int) *PoolManager {
	if resolver == nil {
		return &PoolManager{}
	}
	pm := storage.NewPoolManager(storage.ResolverFunc(func(ctx context.Context) (storage.Target, error) {
		target, err := resolver.Resolve(ctx)
		if err != nil {
			return storage.Target{}, err
		}
		return toInternalTarget(target), nil
	}), maxPools)
	return &PoolManager{inner: pm}
}

// DB resolves ctx and returns a cached or freshly opened *DB pool.
func (m *PoolManager) DB(ctx context.Context) (*DB, error) {
	if m == nil || m.inner == nil {
		return nil, errors.New("bcn: nil PoolManager")
	}
	st, err := m.inner.DB(ctx)
	if err != nil {
		return nil, err
	}
	return &DB{
		SQL:     st.SQL,
		Dialect: unwrapPublicDialect(st.Dialect),
		Key:     st.Key,
	}, nil
}

// Invalidate evicts matching cache keys (or all pools when "*" is passed) and drains them cleanly.
func (m *PoolManager) Invalidate(keys ...string) {
	if m != nil && m.inner != nil {
		m.inner.Invalidate(keys...)
	}
}

// Close closes all cached pools and waits for any in-flight drains to finish.
func (m *PoolManager) Close() error {
	if m == nil || m.inner == nil {
		return nil
	}
	return m.inner.Close()
}

func toInternalTarget(t DBTarget) storage.Target {
	return storage.Target{
		DriverName:      t.DriverName,
		DSN:             t.DSN,
		Dialect:         wrapStorageDialect(t.Dialect),
		MaxOpenConns:    t.MaxOpenConns,
		MaxIdleConns:    t.MaxIdleConns,
		ConnMaxLifetime: t.ConnMaxLifetime,
		CacheKey:        t.CacheKey,
		SkipMigrate:     t.SkipMigrate,
	}
}

type dbSourceAdapter struct {
	src DBSource
}

var _ storage.DBSource = (*dbSourceAdapter)(nil)

func (a *dbSourceAdapter) DB(ctx context.Context) (*storage.DB, error) {
	db, err := a.src.DB(ctx)
	if err != nil {
		return nil, err
	}
	if db == nil || db.SQL == nil {
		return nil, errors.New("bcn: DBSource returned nil *sql.DB")
	}
	if db.Dialect == nil {
		return nil, errors.New("bcn: DBSource returned nil Dialect")
	}
	return &storage.DB{
		SQL:     db.SQL,
		Dialect: wrapStorageDialect(db.Dialect),
		Key:     db.Key,
	}, nil
}

func (a *dbSourceAdapter) Close() error {
	return a.src.Close()
}

type storageDialectAdapter struct {
	pub Dialect
}

func (a storageDialectAdapter) Rebind(q string) string     { return a.pub.Rebind(q) }
func (a storageDialectAdapter) LowerExpr(col string) string { return a.pub.LowerExpr(col) }
func (a storageDialectAdapter) UpsertSQL(table string, cols, conflictCols, updateCols []string) string {
	return a.pub.UpsertSQL(table, cols, conflictCols, updateCols)
}
func (a storageDialectAdapter) InsertReturningID(ctx context.Context, exec storage.Execer, query, idCol string, args ...any) (int64, error) {
	return a.pub.InsertReturningID(ctx, exec, query, idCol, args...)
}
func (a storageDialectAdapter) SupportsForUpdate() bool { return a.pub.SupportsForUpdate() }
func (a storageDialectAdapter) Migrate(ctx context.Context, db *sql.DB) error {
	return a.pub.Migrate(ctx, db)
}

type storageTextSearchDialectAdapter struct {
	storageDialectAdapter
	ts TextSearchDialect
}

func (a storageTextSearchDialectAdapter) TextSearchPredicate(tableAlias, column string, fragments []string) (string, []any, bool) {
	return a.ts.TextSearchPredicate(tableAlias, column, fragments)
}

func wrapStorageDialect(d Dialect) storage.Dialect {
	if d == nil {
		return nil
	}
	base := storageDialectAdapter{pub: d}
	if ts, ok := d.(TextSearchDialect); ok {
		return storageTextSearchDialectAdapter{storageDialectAdapter: base, ts: ts}
	}
	return base
}

func unwrapPublicDialect(d storage.Dialect) Dialect {
	switch x := d.(type) {
	case storageTextSearchDialectAdapter:
		return x.pub
	case storageDialectAdapter:
		return x.pub
	default:
		return nil
	}
}

var (
	_ Dialect           = (*SQLiteDialect)(nil)
	_ TextSearchDialect = (*SQLiteDialect)(nil)
	_ Dialect           = PostgresDialect{}
	_ Dialect           = MySQLDialect{}
	_ DBSource          = (*DB)(nil)
	_ DBSource          = DBSourceFunc(nil)
	_ DBSource          = (*PoolManager)(nil)
)
