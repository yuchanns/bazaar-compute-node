package db_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const probe = `
local spacenet = require "spacenet"
require "spacenet.manager"

spacenet.start(function()
	spacenet.launch("bcn_db")
	spacenet.dispatch("lua", function(_, _, op, ...)
		if op == "__batch" then
			local items = ...
			local results = {}
			local remaining = #items
			local waiter = coroutine.running()
			for i = 1, #items do
				local item = items[i]
				spacenet.fork(function()
					results[i] = {spacenet.call(".db", "lua", table.unpack(item))}
					remaining = remaining - 1
					if remaining == 0 then
						spacenet.wakeup(waiter)
					end
				end)
			end
			if remaining > 0 then
				spacenet.wait(waiter)
			end
			spacenet.retpack("ok", results)
			return
		end
		spacenet.retpack(spacenet.call(".db", "lua", op, ...))
	end)
	spacenet.register(".probe")
end)
`

type tenants map[string]*sql.DB

func (t tenants) Resolve(_ context.Context, metadata map[string]string) (*sql.DB, error) {
	if d, ok := t[metadata["tenant"]]; ok {
		return d, nil
	}
	return nil, fmt.Errorf("unknown tenant %q", metadata["tenant"])
}

var ops = []db.Op{
	{Name: "append", Write: true, Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
		var log string
		if err := q.QueryRowContext(ctx, d.Rebind(`SELECT COALESCE((SELECT log FROM entries ORDER BY id DESC LIMIT 1), '')`)).Scan(&log); err != nil {
			return nil, err
		}
		time.Sleep(time.Duration(args[1].(int64)) * time.Millisecond)
		log = strings.TrimPrefix(log+","+args[0].(string), ",")
		_, err := q.ExecContext(ctx, d.Rebind(`INSERT INTO entries (log) VALUES (?)`), log)
		return []any{log}, err
	}},
	{Name: "latest", Run: func(ctx context.Context, q db.Querier, d db.Dialect, _ []any) ([]any, error) {
		var log string
		err := q.QueryRowContext(ctx, d.Rebind(`SELECT COALESCE((SELECT log FROM entries ORDER BY id DESC LIMIT 1), '')`)).Scan(&log)
		return []any{log}, err
	}},
	{Name: "fail", Write: true, Run: func(ctx context.Context, q db.Querier, d db.Dialect, _ []any) ([]any, error) {
		if _, err := q.ExecContext(ctx, d.Rebind(`INSERT INTO entries (log) VALUES ('rolled back')`)); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("no such thread")
	}},
	{Name: "wait_budget", Run: func(ctx context.Context, _ db.Querier, _ db.Dialect, args []any) ([]any, error) {
		ms, _ := args[0].(int64)
		bounded, stop, err := db.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		defer stop()
		<-bounded.Done()
		return nil, context.Cause(bounded)
	}},
}

var schemas = dbtest.Schemas{
	SQLite:   `CREATE TABLE entries (id INTEGER PRIMARY KEY AUTOINCREMENT, log TEXT)`,
	Postgres: `CREATE TABLE entries (id BIGSERIAL PRIMARY KEY, log TEXT)`,
	MySQL:    `CREATE TABLE entries (id BIGINT AUTO_INCREMENT PRIMARY KEY, log TEXT)`,
}

func open(t *testing.T) (*sql.DB, dbtest.Dialect) {
	t.Helper()
	return dbtest.Open(t, schemas)
}

func start(t *testing.T, resolver db.Resolver, dialect db.Dialect) *spacenet.Node {
	t.Helper()
	node, err := spacenet.New(
		spacenet.WithContrib(db.Contrib(resolver, dialect, ops), contrib.New("probe", contrib.WithFS(fstest.MapFS{"service/probe.lua": {Data: []byte(probe)}}))),
		spacenet.WithStart("probe"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := call(t, node, "latest", map[string]any{"tenant": "a"}); err == nil {
			return node
		}
		if time.Now().After(deadline) {
			t.Fatal("db probe service did not become ready in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func call(t *testing.T, node *spacenet.Node, args ...any) ([]any, error) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return node.Call(ctx, ".probe", args...)
}

func TestConcurrentWritesLoseNothingAndReadsDoNotWait(t *testing.T) {
	a1, dialect := open(t)
	node := start(t, tenants{"a": a1}, dialect)
	a := map[string]any{"tenant": "a"}
	slow := make(chan error, 1)
	go func() {
		res, err := call(t, node, "append", a, "slow", int64(300))
		if err == nil && res[0] != "ok" {
			err = fmt.Errorf("%v", res)
		}
		slow <- err
	}()
	time.Sleep(50 * time.Millisecond)

	began := time.Now()
	if res, err := call(t, node, "latest", a); err != nil || res[0] != "ok" {
		t.Fatalf("read during a write = %v, %v", res, err)
	}
	if waited := time.Since(began); waited > 200*time.Millisecond {
		t.Fatalf("read waited %v behind the writer", waited)
	}

	const writers = 20
	errs := make(chan error, writers)
	for i := range writers {
		go func() {
			res, err := call(t, node, "append", a, fmt.Sprint(i), int64(1))
			if err == nil && res[0] != "ok" {
				err = fmt.Errorf("%v", res)
			}
			errs <- err
		}()
	}
	for range writers {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if err := <-slow; err != nil {
		t.Fatal(err)
	}
	res, _ := call(t, node, "latest", a)
	if entries := strings.Split(res[1].(string), ","); len(entries) != writers+1 {
		t.Fatalf("%d of %d writes kept: %v", len(entries), writers+1, entries)
	}
}

func TestMetadataPicksTheDatabaseAndErrorsComeBack(t *testing.T) {
	a1, dialect := open(t)
	b1, _ := open(t)
	node := start(t, tenants{"a": a1, "b": b1}, dialect)
	if _, err := call(t, node, "append", map[string]any{"tenant": "a"}, "only-a", int64(0)); err != nil {
		t.Fatal(err)
	}
	if res, _ := call(t, node, "latest", map[string]any{"tenant": "b"}); res[0] != "ok" || res[1] != "" {
		t.Fatalf("tenant b sees %v", res)
	}
	res, _ := call(t, node, "fail", map[string]any{"tenant": "a"})
	if res[0] != "error" || res[1] != "no such thread" {
		t.Fatalf("fail = %v", res)
	}
	if res, _ := call(t, node, "latest", map[string]any{"tenant": "a"}); res[1] != "only-a" {
		t.Fatalf("failed write was kept: %v", res)
	}
	if res, _ := call(t, node, "latest", map[string]any{"tenant": "c"}); res[0] != "error" {
		t.Fatalf("unknown tenant = %v", res)
	}
	if res, _ := call(t, node, "missing", map[string]any{}); res[0] != "error" {
		t.Fatalf("unknown operation = %v", res)
	}
}

type gatedResolver struct {
	base    tenants
	mu      sync.Mutex
	active  bool
	calls   int
	waitFor int
	release chan struct{}
}

func (g *gatedResolver) Resolve(ctx context.Context, metadata map[string]string) (*sql.DB, error) {
	g.mu.Lock()
	active := g.active
	var n int
	var release chan struct{}
	if active {
		g.calls++
		n = g.calls
		release = g.release
		if n > 1 && n-1 == g.waitFor {
			close(g.release)
		}
	}
	g.mu.Unlock()
	if active && n == 1 {
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.base.Resolve(ctx, metadata)
}

func TestWritesPreserveArrivalOrderDespiteResolverLatency(t *testing.T) {
	a1, dialect := open(t)
	resolver := &gatedResolver{
		base:    tenants{"a": a1},
		waitFor: 2,
		release: make(chan struct{}),
	}
	node := start(t, resolver, dialect)

	// Send three writes to the same scope in strict arrival order (first -> second -> third)
	// from one actor turn. The resolver holds the first Resolve until both later writes
	// have already entered Resolve, ensuring out-of-order resolver completion still
	// executes writes for the same scope in arrival order.
	resolver.mu.Lock()
	resolver.active = true
	resolver.mu.Unlock()

	res, err := call(t, node, "__batch", []any{
		[]any{"append", map[string]any{"tenant": "a"}, "first", int64(20)},
		[]any{"append", map[string]any{"tenant": "a"}, "second", int64(0)},
		[]any{"append", map[string]any{"tenant": "a"}, "third", int64(0)},
	})
	if err != nil || res[0] != "ok" {
		t.Fatalf("batch = %v, %v", res, err)
	}
	resolver.mu.Lock()
	resolver.active = false
	resolver.mu.Unlock()

	latest, err := call(t, node, "latest", map[string]any{"tenant": "a"})
	if err != nil || latest[0] != "ok" || latest[1] != "first,second,third" {
		t.Fatalf("latest = %v, %v; want first,second,third", latest, err)
	}

	// A delayed failing Resolve on an earlier write must not block later writes.
	resolver.mu.Lock()
	resolver.active = true
	resolver.calls = 0
	resolver.waitFor = 1
	resolver.release = make(chan struct{})
	resolver.mu.Unlock()

	res, err = call(t, node, "__batch", []any{
		[]any{"append", map[string]any{"tenant": "missing"}, "never", int64(0)},
		[]any{"append", map[string]any{"tenant": "a"}, "fourth", int64(0)},
	})
	if err != nil || res[0] != "ok" {
		t.Fatalf("batch after resolve error = %v, %v", res, err)
	}
	resolver.mu.Lock()
	resolver.active = false
	resolver.mu.Unlock()

	latest, err = call(t, node, "latest", map[string]any{"tenant": "a"})
	if err != nil || latest[0] != "ok" || latest[1] != "first,second,third,fourth" {
		t.Fatalf("latest after resolve error = %v, %v", latest, err)
	}
}

type blockingTenantResolver struct {
	base    tenants
	hold    string
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockingTenantResolver) Resolve(ctx context.Context, metadata map[string]string) (*sql.DB, error) {
	if metadata["tenant"] == r.hold {
		r.once.Do(func() { close(r.started) })
		select {
		case <-r.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return r.base.Resolve(ctx, metadata)
}

func TestSlowResolverOnOneScopeDoesNotBlockOtherScopeWrites(t *testing.T) {
	a1, dialect := open(t)
	b1, _ := open(t)
	resolver := &blockingTenantResolver{
		base:    tenants{"a": a1, "b": b1},
		hold:    "slow",
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	resolver.base["slow"] = a1
	node := start(t, resolver, dialect)

	slowDone := make(chan error, 1)
	go func() {
		res, err := call(t, node, "append", map[string]any{"tenant": "slow"}, "slow-write", int64(0))
		if err == nil && res[0] != "ok" {
			err = fmt.Errorf("%v", res)
		}
		slowDone <- err
	}()
	select {
	case <-resolver.started:
	case <-time.After(5 * time.Second):
		t.Fatal("slow resolver did not start")
	}

	began := time.Now()
	res, err := call(t, node, "append", map[string]any{"tenant": "b"}, "fast-write", int64(0))
	if err != nil || res[0] != "ok" {
		t.Fatalf("write to tenant b failed while tenant slow resolver blocked: %v, %v", res, err)
	}
	if waited := time.Since(began); waited > 2*time.Second {
		t.Fatalf("write to tenant b was head-of-line blocked for %v by slow resolver", waited)
	}

	close(resolver.release)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow write failed: %v", err)
	}
}

func TestWritesToDifferentDatabasesRunInParallel(t *testing.T) {
	a1, dialect := open(t)
	b1, _ := open(t)
	node := start(t, tenants{"a": a1, "b": b1}, dialect)
	slow := make(chan error, 1)
	go func() {
		res, err := call(t, node, "append", map[string]any{"tenant": "a"}, "slow-a", int64(300))
		if err == nil && res[0] != "ok" {
			err = fmt.Errorf("%v", res)
		}
		slow <- err
	}()
	time.Sleep(50 * time.Millisecond)

	began := time.Now()
	if res, err := call(t, node, "append", map[string]any{"tenant": "b"}, "fast-b", int64(0)); err != nil || res[0] != "ok" {
		t.Fatalf("write to tenant b = %v, %v", res, err)
	}
	if waited := time.Since(began); waited > 200*time.Millisecond {
		t.Fatalf("write to tenant b waited %v behind tenant a", waited)
	}
	if err := <-slow; err != nil {
		t.Fatal(err)
	}
}

type blockingKeyResolver struct {
	a, b    *sql.DB
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockingKeyResolver) Resolve(ctx context.Context, metadata map[string]string) (*sql.DB, error) {
	if metadata["a"] == "b\x00c=d" {
		r.once.Do(func() { close(r.started) })
		select {
		case <-r.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return r.a, nil
	}
	return r.b, nil
}

func TestDelimiterContainingMetadataMapsDoNotCollideWriteLanes(t *testing.T) {
	a1, dialect := open(t)
	b1, _ := open(t)
	resolver := &blockingKeyResolver{
		a:       a1,
		b:       b1,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	node := start(t, resolver, dialect)

	slowDone := make(chan error, 1)
	go func() {
		res, err := call(t, node, "append", map[string]any{"a": "b\x00c=d"}, "nul-val", int64(0))
		if err == nil && res[0] != "ok" {
			err = fmt.Errorf("%v", res)
		}
		slowDone <- err
	}()
	select {
	case <-resolver.started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked scope resolver did not start")
	}

	began := time.Now()
	res, err := call(t, node, "append", map[string]any{"a": "b", "c": "d"}, "split-kv", int64(0))
	if err != nil || res[0] != "ok" {
		t.Fatalf("write to {a:b,c:d} failed while {a:b\\x00c=d} blocked: %v, %v", res, err)
	}
	if waited := time.Since(began); waited > 2*time.Second {
		t.Fatalf("write to {a:b,c:d} was head-of-line blocked for %v by {a:b\\x00c=d}", waited)
	}

	close(resolver.release)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow write failed: %v", err)
	}
}

func TestWithTimeoutUsesSpaceNetWheel(t *testing.T) {
	a1, dialect := open(t)
	node := start(t, tenants{"a": a1}, dialect)
	res, err := call(t, node, "wait_budget", map[string]any{"tenant": "a"}, int64(40))
	if err != nil {
		t.Fatal(err)
	}
	if len(res) < 2 || res[0] != "error" || res[1] != context.DeadlineExceeded.Error() {
		t.Fatalf("wait_budget = %v, want error %q", res, context.DeadlineExceeded.Error())
	}
}

type rejectTxModifiersConnector struct {
	drv driver.Driver
	dsn string
}

func (c rejectTxModifiersConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return rejectTxModifiersConn{Conn: conn}, nil
}

func (c rejectTxModifiersConnector) Driver() driver.Driver { return c.drv }

type rejectTxModifiersConn struct {
	driver.Conn
}

func (c rejectTxModifiersConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.ReadOnly || opts.Isolation != 0 {
		return nil, errors.New("proxy: START TRANSACTION modifiers are not supported")
	}
	if bt, ok := c.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return c.Conn.Begin()
}

type plainTxDialect struct {
	dbtest.Dialect
	mu     sync.Mutex
	writes []bool
}

func (d *plainTxDialect) TxOptions(write bool) *sql.TxOptions {
	d.mu.Lock()
	d.writes = append(d.writes, write)
	d.mu.Unlock()
	return nil
}

func TestDialectTxOptionerOverridesBeginTxOptions(t *testing.T) {
	t.Setenv("BCN_TEST_POSTGRES", "")
	t.Setenv("BCN_TEST_MYSQL", "")
	baseDB, baseDialect := open(t)
	dsn := "file:" + filepath.Join(t.TempDir(), "plain.sqlite3") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"
	strictDB := sql.OpenDB(rejectTxModifiersConnector{drv: baseDB.Driver(), dsn: dsn})
	t.Cleanup(func() { strictDB.Close() })
	if _, err := strictDB.Exec(schemas.SQLite); err != nil {
		t.Fatal(err)
	}

	// Default dialect passes ReadOnly: true for read operations, which strictDB rejects.
	defaultNode := start(t, tenants{"a": strictDB}, baseDialect)
	res, err := call(t, defaultNode, "latest", map[string]any{"tenant": "a"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) < 2 || res[0] != "error" || !strings.Contains(fmt.Sprint(res[1]), "modifiers are not supported") {
		t.Fatalf("default dialect read on strictDB = %v, want modifier rejection error", res)
	}

	// Implementing TxOptioner lets the dialect request plain BeginTx(ctx, nil).
	customDialect := &plainTxDialect{Dialect: baseDialect}
	customNode := start(t, tenants{"a": strictDB}, customDialect)
	res, err = call(t, customNode, "append", map[string]any{"tenant": "a"}, "plain-tx", int64(0))
	if err != nil || len(res) < 2 || res[0] != "ok" || res[1] != "plain-tx" {
		t.Fatalf("custom dialect write = %v, %v", res, err)
	}
	res, err = call(t, customNode, "latest", map[string]any{"tenant": "a"})
	if err != nil || len(res) < 2 || res[0] != "ok" || res[1] != "plain-tx" {
		t.Fatalf("custom dialect read = %v, %v", res, err)
	}

	customDialect.mu.Lock()
	calls := append([]bool(nil), customDialect.writes...)
	customDialect.mu.Unlock()
	var sawWrite, sawRead bool
	for _, w := range calls {
		if w {
			sawWrite = true
		} else {
			sawRead = true
		}
	}
	if !sawWrite || !sawRead {
		t.Fatalf("TxOptions observed writes=%v, want both true and false", calls)
	}
}
