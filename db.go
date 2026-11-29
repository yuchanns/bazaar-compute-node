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
	// DBScopeConversation covers conversation-coupled tables (conversations, messages,
	// message_attachments, reminders, runtime_attempts, and settings), which share
	// SQL joins and transactions and therefore always resolve together.
	DBScopeConversation DBScope = DBScope(storage.DBScopeConversation)
	// DBScopePlugin covers plugin storage tables (plugin_kv, plugin_docs, plugin_doc_indexes).
	DBScopePlugin DBScope = DBScope(storage.DBScopePlugin)
)

// ErrRouteRequired may be returned by a multi-tenant DBSource when ctx carries no routing metadata.
// BCN treats ErrRouteRequired gracefully on idle background scans.
var ErrRouteRequired = storage.ErrRouteRequired

// WithRouteMeta attaches a defensive copy of meta to ctx for multi-tenant DBSource routing.
func WithRouteMeta(ctx context.Context, meta map[string]string) context.Context {
	return storage.WithRouteMeta(ctx, meta)
}

// RouteMetaFromContext returns a defensive copy of the routing metadata stored in ctx, or nil if absent.
func RouteMetaFromContext(ctx context.Context) map[string]string {
	return storage.RouteMetaFromContext(ctx)
}

// RouteKeyFromMeta derives a canonical deterministic routing key from meta (empty when meta is empty).
func RouteKeyFromMeta(meta map[string]string) string {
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

// Dialect encapsulates the SQL syntax differences across database engines without binding BCN
// to any SQL driver, concrete database engine, or schema migration mechanism.
// Callers provide their own Dialect implementation and manage DDL migrations externally.
type Dialect interface {
	Rebind(query string) string
	LowerExpr(column string) string
	UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string
	SupportsForUpdate() bool
}

// TextSearchDialect is an optional Dialect extension enabling engine-native substring or full-text
// search acceleration (such as SQLite FTS5 trigram, PostgreSQL pg_trgm, or MySQL ngram FULLTEXT).
type TextSearchDialect interface {
	TextSearchPredicate(tableAlias, column string, fragments []string) (whereClause string, args []any, handled bool)
}

// DB pairs a caller-provided writer *sql.DB pool (and optional concurrent ReadSQL pool) with its SQL Dialect.
// *DB implements DBSource directly for single-database deployments.
type DB struct {
	SQL     *sql.DB
	ReadSQL *sql.DB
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

// Close closes the underlying *sql.DB connection pools.
func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	var errs []error
	if d.ReadSQL != nil && d.ReadSQL != d.SQL {
		if err := d.ReadSQL.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if d.SQL != nil {
		if err := d.SQL.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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
	DriverName       string
	DSN              string
	ReadDSN          string
	Dialect          Dialect
	MaxOpenConns     int
	MaxIdleConns     int
	ReadMaxOpenConns int
	ReadMaxIdleConns int
	ConnMaxLifetime  time.Duration
	CacheKey         string
}

// OpenDB opens a database connection using a caller-registered database/sql driver and verifies connectivity.
func OpenDB(ctx context.Context, target DBTarget) (*DB, error) {
	st, err := storage.Open(ctx, toInternalTarget(target))
	if err != nil {
		return nil, err
	}
	return &DB{
		SQL:     st.SQL,
		ReadSQL: st.ReadSQL,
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
		ReadSQL: st.ReadSQL,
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
		DriverName:       t.DriverName,
		DSN:              t.DSN,
		ReadDSN:          t.ReadDSN,
		Dialect:          wrapStorageDialect(t.Dialect),
		MaxOpenConns:     t.MaxOpenConns,
		MaxIdleConns:     t.MaxIdleConns,
		ReadMaxOpenConns: t.ReadMaxOpenConns,
		ReadMaxIdleConns: t.ReadMaxIdleConns,
		ConnMaxLifetime:  t.ConnMaxLifetime,
		CacheKey:         t.CacheKey,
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
		ReadSQL: db.ReadSQL,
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
func (a storageDialectAdapter) SupportsForUpdate() bool { return a.pub.SupportsForUpdate() }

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
	_ DBSource = (*DB)(nil)
	_ DBSource = DBSourceFunc(nil)
	_ DBSource = (*PoolManager)(nil)
)
