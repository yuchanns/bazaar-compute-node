package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// Target describes a database connection to open via database/sql with an explicit Dialect.
// Core packages never blank-import SQL drivers; callers register whichever driver they need.
type Target struct {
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

// Resolver resolves a contextual request into a concrete database Target.
type Resolver interface {
	Resolve(ctx context.Context) (Target, error)
}

// ResolverFunc adapts a function into a Resolver.
type ResolverFunc func(ctx context.Context) (Target, error)

func (f ResolverFunc) Resolve(ctx context.Context) (Target, error) { return f(ctx) }

// StaticResolver always returns a single configured Target.
type StaticResolver struct {
	Target Target
}

func (r StaticResolver) Resolve(context.Context) (Target, error) {
	return r.Target, nil
}

// DBSource resolves the active *DB for ctx (which may carry RouteMeta and DBScope)
// and releases owned connection pools when Close is called on node shutdown.
type DBSource interface {
	DB(ctx context.Context) (*DB, error)
	Close() error
}

// DBSourceFunc adapts a function into a DBSource whose Close is a no-op
// (convenient when borrowing externally managed *sql.DB pools).
type DBSourceFunc func(ctx context.Context) (*DB, error)

func (f DBSourceFunc) DB(ctx context.Context) (*DB, error) { return f(ctx) }
func (DBSourceFunc) Close() error                          { return nil }

// Querier abstracts query execution against a *sql.DB reader pool or read-only *sql.Tx
// with automatic dialect placeholder rebinding.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// ReadOptions configures (*DB).Read snapshot isolation and query execution budget (0.3 storage.Database.read).
type ReadOptions struct {
	Snapshot    bool
	QueryBudget time.Duration
}

// DB wraps a writer *sql.DB paired with an optional concurrent read-only *sql.DB pool and Dialect.
type DB struct {
	SQL     *sql.DB
	ReadSQL *sql.DB
	Dialect Dialect
	Key     string
}

// DB satisfies DBSource for static database handles.
func (d *DB) DB(context.Context) (*DB, error) {
	if d == nil || d.SQL == nil {
		return nil, errors.New("storage: nil database")
	}
	if d.Dialect == nil {
		return nil, errors.New("storage: nil database dialect")
	}
	return d, nil
}

// Open opens a single database pool using the caller-registered database/sql driver
// and verifies connectivity. Callers manage schema creation/migrations externally.
func Open(ctx context.Context, target Target) (*DB, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(target.DriverName) == "" {
		return nil, errors.New("storage: driver name is required")
	}
	if strings.TrimSpace(target.DSN) == "" {
		return nil, errors.New("storage: DSN is required")
	}
	if target.Dialect == nil {
		return nil, errors.New("storage: dialect is required")
	}

	raw, err := sql.Open(target.DriverName, target.DSN)
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", target.DriverName, err)
	}
	if target.MaxOpenConns > 0 {
		raw.SetMaxOpenConns(target.MaxOpenConns)
	}
	if target.MaxIdleConns > 0 {
		raw.SetMaxIdleConns(target.MaxIdleConns)
	}
	if target.ConnMaxLifetime > 0 {
		raw.SetConnMaxLifetime(target.ConnMaxLifetime)
	}
	if err := raw.PingContext(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("storage: ping %s: %w", target.DriverName, err)
	}

	var readRaw *sql.DB
	if strings.TrimSpace(target.ReadDSN) != "" {
		readRaw, err = sql.Open(target.DriverName, target.ReadDSN)
		if err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("storage: open reader %s: %w", target.DriverName, err)
		}
		if target.ReadMaxOpenConns > 0 {
			readRaw.SetMaxOpenConns(target.ReadMaxOpenConns)
		}
		if target.ReadMaxIdleConns > 0 {
			readRaw.SetMaxIdleConns(target.ReadMaxIdleConns)
		}
		if target.ConnMaxLifetime > 0 {
			readRaw.SetConnMaxLifetime(target.ConnMaxLifetime)
		}
		if err := readRaw.PingContext(ctx); err != nil {
			_ = readRaw.Close()
			_ = raw.Close()
			return nil, fmt.Errorf("storage: ping reader %s: %w", target.DriverName, err)
		}
	}

	return &DB{
		SQL:     raw,
		ReadSQL: readRaw,
		Dialect: target.Dialect,
		Key:     target.CacheKey,
	}, nil
}

// Reader returns the dedicated read-only pool if configured, otherwise the primary writer pool.
func (d *DB) Reader() *sql.DB {
	if d == nil {
		return nil
	}
	if d.ReadSQL != nil {
		return d.ReadSQL
	}
	return d.SQL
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

// Rebind translates '?' placeholders via d.Dialect.
func (d *DB) Rebind(query string) string {
	if d == nil || d.Dialect == nil {
		return query
	}
	return d.Dialect.Rebind(query)
}

// LowerExpr delegates lower-case column expression formatting to d.Dialect.
func (d *DB) LowerExpr(column string) string {
	if d == nil || d.Dialect == nil {
		return "LOWER(" + column + ")"
	}
	return d.Dialect.LowerExpr(column)
}

// UpsertSQL delegates upsert SQL generation to d.Dialect.
func (d *DB) UpsertSQL(table string, columns, conflictColumns, updateColumns []string) string {
	return d.Dialect.UpsertSQL(table, columns, conflictColumns, updateColumns)
}

// SupportsForUpdate reports whether SELECT ... FOR UPDATE is supported by d.Dialect.
func (d *DB) SupportsForUpdate() bool {
	if d == nil || d.Dialect == nil {
		return false
	}
	return d.Dialect.SupportsForUpdate()
}

func (d *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	res, err := d.SQL.ExecContext(ctx, d.Rebind(query), args...)
	return res, ClassifyError(err)
}

func (d *DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := d.Reader().QueryContext(ctx, d.Rebind(query), args...)
	return rows, ClassifyError(err)
}

func (d *DB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return d.Reader().QueryRowContext(ctx, d.Rebind(query), args...)
}

type reboundQuerier struct {
	db *DB
	q  Querier
}

func (r reboundQuerier) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := r.q.QueryContext(ctx, r.db.Rebind(query), args...)
	return rows, ClassifyError(err)
}

func (r reboundQuerier) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return r.q.QueryRowContext(ctx, r.db.Rebind(query), args...)
}

// Read executes fn on the read pool, optionally holding a single read-only snapshot transaction
// and enforcing opts.QueryBudget (mapped to ErrStorageQueryTimeout on budget expiration).
func (d *DB) Read(ctx context.Context, opts ReadOptions, fn func(ctx context.Context, q Querier) error) error {
	if d == nil || d.Reader() == nil {
		return fmt.Errorf("%w: nil database", ErrStorageClosed)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	readCtx := ctx
	var cancel context.CancelFunc
	if opts.QueryBudget > 0 {
		readCtx, cancel = context.WithTimeout(ctx, opts.QueryBudget)
		defer cancel()
	}
	wrapBudgetErr := func(err error) error {
		if err == nil {
			return nil
		}
		if opts.QueryBudget > 0 && errors.Is(readCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
			if errors.Is(err, ErrStorageQueryTimeout) {
				return err
			}
			return fmt.Errorf("%w: %w", ErrStorageQueryTimeout, err)
		}
		return ClassifyError(err)
	}
	pool := d.Reader()
	if opts.Snapshot {
		tx, err := pool.BeginTx(readCtx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return wrapBudgetErr(err)
		}
		defer func() { _ = tx.Rollback() }()
		if err := fn(readCtx, reboundQuerier{db: d, q: tx}); err != nil {
			return wrapBudgetErr(err)
		}
		return nil
	}
	if err := fn(readCtx, reboundQuerier{db: d, q: pool}); err != nil {
		return wrapBudgetErr(err)
	}
	return nil
}

// PoolManager manages a bounded LRU cache of *DB pools resolved via Resolver with smooth
// invalidation and graceful teardown on Close.
type PoolManager struct {
	resolver   Resolver
	maxPools   int
	drainDelay time.Duration

	wheel atomic.Pointer[timerwheel.Wheel]

	mu      sync.Mutex
	pools   map[string]*poolEntry
	closed  bool
	closeCh chan struct{}
	drains  sync.WaitGroup
}

type poolEntry struct {
	db         *DB
	driverName string
	dsn        string
	lastUsed   time.Time
}

// NewPoolManager creates a PoolManager backed by resolver.
func NewPoolManager(resolver Resolver, maxPools int) *PoolManager {
	if maxPools <= 0 {
		maxPools = 16
	}
	return &PoolManager{
		resolver:   resolver,
		maxPools:   maxPools,
		drainDelay: 100 * time.Millisecond,
		pools:      make(map[string]*poolEntry),
		closeCh:    make(chan struct{}),
	}
}

// SetTimerWheel configures the shared hierarchical TimerWheel used for connection pool drain delays.
func (m *PoolManager) SetTimerWheel(wheel *timerwheel.Wheel) {
	m.wheel.Store(wheel)
}

// DB resolves ctx and returns a cached or freshly opened *DB pool.
func (m *PoolManager) DB(ctx context.Context) (*DB, error) {
	target, err := m.resolver.Resolve(ctx)
	if err != nil {
		return nil, fmt.Errorf("storage: resolve db target: %w", err)
	}
	key := target.CacheKey
	if key == "" {
		key = target.DriverName + ":" + target.DSN
		target.CacheKey = key
	}

	var replaced *DB
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("storage: pool manager is closed")
	}
	if entry, ok := m.pools[key]; ok {
		if entry.driverName == target.DriverName && entry.dsn == target.DSN {
			entry.lastUsed = time.Now()
			m.mu.Unlock()
			return entry.db, nil
		}
		replaced = entry.db
		delete(m.pools, key)
	}
	m.mu.Unlock()
	if replaced != nil {
		m.drainClose(replaced)
	}

	db, err := Open(ctx, target)
	if err != nil {
		return nil, err
	}

	var evicted []*DB
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = db.Close()
		return nil, errors.New("storage: pool manager is closed")
	}
	if existing, ok := m.pools[key]; ok {
		if existing.driverName == target.DriverName && existing.dsn == target.DSN {
			existing.lastUsed = time.Now()
			m.mu.Unlock()
			_ = db.Close()
			return existing.db, nil
		}
		evicted = append(evicted, existing.db)
		delete(m.pools, key)
	}
	if len(m.pools) >= m.maxPools {
		evicted = append(evicted, m.evictOldestLocked())
	}
	m.pools[key] = &poolEntry{
		db:         db,
		driverName: target.DriverName,
		dsn:        target.DSN,
		lastUsed:   time.Now(),
	}
	m.mu.Unlock()

	for _, old := range evicted {
		m.drainClose(old)
	}
	return db, nil
}

// Invalidate removes matching cacheKeys (or all pools when "*" is passed) and drains them cleanly.
func (m *PoolManager) Invalidate(keys ...string) {
	if len(keys) == 0 {
		return
	}
	all := false
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if k == "*" {
			all = true
			break
		}
		set[k] = struct{}{}
	}

	var toClose []*DB
	m.mu.Lock()
	for k, entry := range m.pools {
		if all {
			toClose = append(toClose, entry.db)
			delete(m.pools, k)
		} else if _, ok := set[k]; ok {
			toClose = append(toClose, entry.db)
			delete(m.pools, k)
		}
	}
	m.mu.Unlock()

	for _, old := range toClose {
		m.drainClose(old)
	}
}

// Close closes all cached pools and waits for any draining pools to finish.
func (m *PoolManager) Close() error {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.closeCh)
	}
	var toClose []*DB
	for k, entry := range m.pools {
		toClose = append(toClose, entry.db)
		delete(m.pools, k)
	}
	m.mu.Unlock()

	var firstErr error
	for _, db := range toClose {
		if err := db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	m.drains.Wait()
	return firstErr
}

func (m *PoolManager) evictOldestLocked() *DB {
	var oldestKey string
	var oldestTime time.Time
	for k, e := range m.pools {
		if oldestKey == "" || e.lastUsed.Before(oldestTime) {
			oldestKey = k
			oldestTime = e.lastUsed
		}
	}
	if oldestKey == "" {
		return nil
	}
	db := m.pools[oldestKey].db
	delete(m.pools, oldestKey)
	return db
}

func (m *PoolManager) drainClose(db *DB) {
	if db == nil {
		return
	}
	wheel := m.wheel.Load()
	delay := m.drainDelay

	m.drains.Go(func() {
		if delay > 0 {
			waitedOnWheel := false
			if wheel != nil {
				if tm, err := wheel.Create(delay); err == nil {
					waitedOnWheel = true
					select {
					case <-tm.Done():
					case <-m.closeCh:
						tm.Cancel()
					}
				}
			}
			if !waitedOnWheel {
				t := time.NewTimer(delay)
				select {
				case <-t.C:
				case <-m.closeCh:
					t.Stop()
				}
			}
		}
		_ = db.Close()
	})
}

var (
	_ DBSource = (*DB)(nil)
	_ DBSource = (*PoolManager)(nil)
	_ DBSource = DBSourceFunc(nil)
)
