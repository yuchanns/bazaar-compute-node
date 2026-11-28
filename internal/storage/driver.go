package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	sqlite "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

func init() {
	// Register a deterministic Unicode-aware lower-casing function on modernc.org/sqlite
	// because SQLite's built-in LOWER() only folds ASCII characters.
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

// Dialect identifies the SQL backend compiled into the single bcn binary.
type Dialect string

const (
	DialectSQLite   Dialect = "sqlite"
	DialectPostgres Dialect = "postgres"
	DialectMySQL    Dialect = "mysql"
)

// Target describes a resolved database endpoint and pool parameters.
type Target struct {
	Driver          Dialect       `json:"driver"`
	DSN             string        `json:"dsn"`
	MaxOpenConns    int           `json:"maxOpenConns,omitempty"`
	MaxIdleConns    int           `json:"maxIdleConns,omitempty"`
	ConnMaxLifetime time.Duration `json:"connMaxLifetime,omitempty"`
	CacheKey        string        `json:"cacheKey,omitempty"`
}

// ResolveRequest provides caller context to a static or dynamic db-resolver.
type ResolveRequest struct {
	Scope string         `json:"scope,omitempty"`
	Role  string         `json:"role,omitempty"`
	Meta  map[string]any `json:"meta,omitempty"`
}

// Resolver resolves a logical database request into a concrete Target.
type Resolver interface {
	Resolve(ctx context.Context, req ResolveRequest) (Target, error)
}

// StaticResolver always returns a single configured Target.
type StaticResolver struct {
	Target Target
}

func (r StaticResolver) Resolve(_ context.Context, _ ResolveRequest) (Target, error) {
	return r.Target, nil
}

// DBSource resolves the currently active *DB pool (supporting both static *DB handles and dynamic PoolManager rotation).
type DBSource interface {
	DB(ctx context.Context) (*DB, error)
}

// DB wraps *sql.DB with dialect-aware placeholder rebinding and lifecycle tracking.
type DB struct {
	SQL     *sql.DB
	Dialect Dialect
	Key     string
}

// DB satisfies DBSource for static database handles.
func (d *DB) DB(context.Context) (*DB, error) {
	if d == nil {
		return nil, errors.New("storage: nil database")
	}
	return d, nil
}

// Open opens a single database pool, runs core + plugin migrations, and verifies connectivity.
func Open(ctx context.Context, target Target) (*DB, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	driverName, dsn, err := normalizeTarget(target)
	if err != nil {
		return nil, err
	}
	raw, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", target.Driver, err)
	}

	maxOpen := target.MaxOpenConns
	maxIdle := target.MaxIdleConns
	if target.Driver == DialectSQLite {
		// SQLite single-writer serialization avoids SQLITE_BUSY under concurrent goroutines.
		if maxOpen <= 0 {
			maxOpen = 1
		}
		if maxIdle <= 0 {
			maxIdle = 1
		}
	} else {
		if maxOpen <= 0 {
			maxOpen = 16
		}
		if maxIdle <= 0 {
			maxIdle = 4
		}
	}
	raw.SetMaxOpenConns(maxOpen)
	raw.SetMaxIdleConns(maxIdle)
	if target.ConnMaxLifetime > 0 {
		raw.SetConnMaxLifetime(target.ConnMaxLifetime)
	}

	if err := raw.PingContext(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("storage: ping %s: %w", target.Driver, err)
	}

	db := &DB{
		SQL:     raw,
		Dialect: target.Driver,
		Key:     target.CacheKey,
	}
	if err := db.Migrate(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("storage: migrate %s: %w", target.Driver, err)
	}
	return db, nil
}

// Close closes the underlying connection pool.
func (d *DB) Close() error {
	if d == nil || d.SQL == nil {
		return nil
	}
	return d.SQL.Close()
}

// Rebind converts '?' placeholders into '$1', '$2', ... for PostgreSQL.
func (d *DB) Rebind(query string) string {
	if d.Dialect != DialectPostgres {
		return query
	}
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

func (d *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return d.SQL.ExecContext(ctx, d.Rebind(query), args...)
}

func (d *DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return d.SQL.QueryContext(ctx, d.Rebind(query), args...)
}

func (d *DB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return d.SQL.QueryRowContext(ctx, d.Rebind(query), args...)
}

var memDBSeq atomic.Uint64

func normalizeTarget(t Target) (driverName string, dsn string, err error) {
	switch t.Driver {
	case DialectSQLite:
		if strings.TrimSpace(t.DSN) == "" {
			return "", "", errors.New("storage: sqlite DSN/path is required")
		}
		dsn = t.DSN
		if dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
			absPath, absErr := filepath.Abs(dsn)
			if absErr != nil {
				return "", "", fmt.Errorf("storage: resolve sqlite path: %w", absErr)
			}
			if dir := filepath.Dir(absPath); dir != "" && dir != "." {
				if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
					return "", "", fmt.Errorf("storage: create sqlite dir: %w", mkErr)
				}
			}
			slashed := filepath.ToSlash(absPath)
			if !strings.HasPrefix(slashed, "/") {
				slashed = "/" + slashed
			}
			dsn = "file:" + (&url.URL{Path: slashed}).EscapedPath() + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
		} else if dsn == ":memory:" {
			// Assign a unique named in-memory URI per Open call so connections within one pool
			// share the same in-memory DB while independent pools stay strictly isolated.
			dsn = fmt.Sprintf("file:bcn_mem_%d?mode=memory&cache=shared&_pragma=foreign_keys(1)", memDBSeq.Add(1))
		}
		return "sqlite", dsn, nil
	case DialectPostgres:
		if strings.TrimSpace(t.DSN) == "" {
			return "", "", errors.New("storage: postgres DSN is required")
		}
		return "pgx", t.DSN, nil
	case DialectMySQL:
		if strings.TrimSpace(t.DSN) == "" {
			return "", "", errors.New("storage: mysql DSN is required")
		}
		return "mysql", t.DSN, nil
	default:
		return "", "", fmt.Errorf("storage: unsupported driver %q", t.Driver)
	}
}

// PoolManager manages a bounded cache of *DB pools resolved via Resolver with smooth invalidation & swap.
type PoolManager struct {
	resolver   Resolver
	maxPools   int
	drainDelay time.Duration

	mu      sync.Mutex
	wheel   *timerwheel.Wheel
	pools   map[string]*poolEntry
	closed  bool
	closeCh chan struct{}
	drains  sync.WaitGroup
}

type poolEntry struct {
	db       *DB
	driver   Dialect
	dsn      string
	lastUsed time.Time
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
	m.mu.Lock()
	m.wheel = wheel
	m.mu.Unlock()
}

// DB resolves req and returns a cached or freshly opened *DB pool.
func (m *PoolManager) DB(ctx context.Context, req ResolveRequest) (*DB, error) {
	target, err := m.resolver.Resolve(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("storage: resolve db target: %w", err)
	}
	key := target.CacheKey
	if key == "" {
		key = string(target.Driver) + ":" + target.DSN
		target.CacheKey = key
	}

	var replaced *DB
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("storage: pool manager is closed")
	}
	if entry, ok := m.pools[key]; ok {
		if entry.driver == target.Driver && entry.dsn == target.DSN {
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
		if existing.driver == target.Driver && existing.dsn == target.DSN {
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
		db:       db,
		driver:   target.Driver,
		dsn:      target.DSN,
		lastUsed: time.Now(),
	}
	m.mu.Unlock()

	for _, old := range evicted {
		m.drainClose(old)
	}
	return db, nil
}

// Bind returns a DBSource that always resolves req through this PoolManager so consumers
// automatically pick up rotated pools after Invalidate without holding stale closed *DB handles.
func (m *PoolManager) Bind(req ResolveRequest) DBSource {
	return &boundDBSource{pm: m, req: req}
}

type boundDBSource struct {
	pm  *PoolManager
	req ResolveRequest
}

func (b *boundDBSource) DB(ctx context.Context) (*DB, error) {
	return b.pm.DB(ctx, b.req)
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
	m.mu.Lock()
	wheel := m.wheel
	delay := m.drainDelay
	m.mu.Unlock()

	m.drains.Go(func() {
		if delay > 0 {
			if wheel != nil {
				if tm, err := wheel.Create(delay); err == nil {
					select {
					case <-tm.Done():
					case <-m.closeCh:
						tm.Cancel()
					}
				}
			} else {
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
