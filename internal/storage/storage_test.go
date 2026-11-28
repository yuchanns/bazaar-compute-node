package storage_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/storage/sqlitetest"
)

func TestSQLiteRelativeDSN(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	db, err := sqlitetest.Open(context.Background(), filepath.Join("rel", "data", "node.sqlite3"))
	if err != nil {
		t.Fatalf("open relative sqlite DSN failed: %v", err)
	}
	defer db.Close()

	wantPath := filepath.Join(dir, "rel", "data", "node.sqlite3")
	if _, err := os.Stat(wantPath); err != nil {
		t.Fatalf("expected sqlite DB at relative path %s: %v", wantPath, err)
	}
}

func TestDialectSyntaxHelpers(t *testing.T) {
	pg := &storage.DB{Dialect: storage.NewPostgresDialect()}
	got := pg.Rebind(`SELECT * FROM plugin_kv WHERE k = '?' AND plugin_id = ? AND instance_id = ?`)
	want := `SELECT * FROM plugin_kv WHERE k = '?' AND plugin_id = $1 AND instance_id = $2`
	if got != want {
		t.Fatalf("postgres rebind: got %q, want %q", got, want)
	}
	if !pg.SupportsForUpdate() {
		t.Fatal("expected postgres SupportsForUpdate=true")
	}
	if pg.LowerExpr("m.body") != "LOWER(m.body)" {
		t.Fatalf("unexpected postgres LowerExpr: %q", pg.LowerExpr("m.body"))
	}
	pgUpsert := pg.UpsertSQL("settings", []string{"agent_id", "k", "v"}, []string{"agent_id", "k"}, []string{"v"})
	if !strings.Contains(pgUpsert, "ON CONFLICT(agent_id, k) DO UPDATE SET v = excluded.v") {
		t.Fatalf("unexpected postgres upsert: %s", pgUpsert)
	}

	my := &storage.DB{Dialect: storage.NewMySQLDialect()}
	if !my.SupportsForUpdate() {
		t.Fatal("expected mysql SupportsForUpdate=true")
	}
	myUpsert := my.UpsertSQL("settings", []string{"agent_id", "k", "v"}, []string{"agent_id", "k"}, []string{"v"})
	if !strings.Contains(myUpsert, "ON DUPLICATE KEY UPDATE v = VALUES(v)") {
		t.Fatalf("unexpected mysql upsert: %s", myUpsert)
	}

	sq := storage.NewSQLiteDialect()
	if sq.SupportsForUpdate() {
		t.Fatal("expected sqlite SupportsForUpdate=false")
	}
	if sq.LowerExpr("m.body") != "unicode_lower(m.body)" {
		t.Fatalf("unexpected sqlite LowerExpr: %q", sq.LowerExpr("m.body"))
	}
	sqBuiltin := &storage.SQLiteDialect{UseBuiltinLower: true}
	if sqBuiltin.LowerExpr("m.body") != "LOWER(m.body)" {
		t.Fatalf("unexpected sqlite UseBuiltinLower LowerExpr: %q", sqBuiltin.LowerExpr("m.body"))
	}
	wrapped := storage.NoMigrate(sq)
	if _, ok := wrapped.(storage.TextSearchDialect); !ok {
		t.Fatal("NoMigrate must preserve optional TextSearchDialect capability")
	}
	if err := wrapped.Migrate(context.Background(), nil); err != nil {
		t.Fatalf("NoMigrate.Migrate should be no-op, got %v", err)
	}
}

func TestRouteMetaAndDBScopeContext(t *testing.T) {
	base := context.Background()
	if got := storage.RouteMetaFromContext(base); got != nil {
		t.Fatalf("expected nil route meta on base ctx, got %#v", got)
	}
	if got := storage.DBScopeFromContext(base); got != "" {
		t.Fatalf("expected empty db scope on base ctx, got %q", got)
	}

	origTypedMap := map[string]string{"tenant": "acme", "shard": "s1"}
	origTypedSlice := []map[string]any{{"k": "v1"}}
	origInts := []int{1, 2, 3}
	origBytes := []byte("abc")
	orig := map[string]any{
		"tenant":      "acme",
		"nested":      map[string]any{"region": "us"},
		"typedMap":    origTypedMap,
		"typedSlice":  origTypedSlice,
		"ints":        origInts,
		"bytes":       origBytes,
	}
	ctx := storage.WithDBScope(storage.WithRouteMeta(base, orig), storage.DBScopeConversation)
	// Mutating caller maps/slices after WithRouteMeta must not affect context snapshot.
	orig["tenant"] = "mutated"
	orig["nested"].(map[string]any)["region"] = "eu"
	origTypedMap["tenant"] = "mutated-typed"
	origTypedSlice[0]["k"] = "mutated-slice"
	origInts[0] = 999
	origBytes[0] = 'Z'

	got := storage.RouteMetaFromContext(ctx)
	if got["tenant"] != "acme" || got["nested"].(map[string]any)["region"] != "us" {
		t.Fatalf("route meta was not defensively cloned: %#v", got)
	}
	if got["typedMap"].(map[string]string)["tenant"] != "acme" {
		t.Fatalf("typed map was aliased: %#v", got["typedMap"])
	}
	if got["typedSlice"].([]map[string]any)[0]["k"] != "v1" {
		t.Fatalf("typed slice was aliased: %#v", got["typedSlice"])
	}
	if got["ints"].([]int)[0] != 1 {
		t.Fatalf("[]int was aliased: %#v", got["ints"])
	}
	if string(got["bytes"].([]byte)) != "abc" {
		t.Fatalf("[]byte was aliased: %#v", got["bytes"])
	}
	// Mutating returned snapshot must also not corrupt the stored context value.
	got["typedMap"].(map[string]string)["tenant"] = "tampered"
	got["typedSlice"].([]map[string]any)[0]["k"] = "tampered"
	got2 := storage.RouteMetaFromContext(ctx)
	if got2["typedMap"].(map[string]string)["tenant"] != "acme" || got2["typedSlice"].([]map[string]any)[0]["k"] != "v1" {
		t.Fatalf("mutating RouteMetaFromContext leaked back into context: %#v", got2)
	}
	if scope := storage.DBScopeFromContext(ctx); scope != storage.DBScopeConversation {
		t.Fatalf("got scope %q, want %q", scope, storage.DBScopeConversation)
	}
	key1 := storage.RouteKeyFromMeta(map[string]any{"b": 2, "a": 1})
	key2 := storage.RouteKeyFromMeta(map[string]any{"a": 1, "b": 2})
	if key1 == "" || key1 != key2 {
		t.Fatalf("expected deterministic canonical RouteKeyFromMeta, got %q vs %q", key1, key2)
	}
}

func TestSQLiteFTS5TrigramPredicate(t *testing.T) {
	ctx := context.Background()
	db, err := sqlitetest.Open(ctx, filepath.Join(t.TempDir(), "fts5.sqlite3"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()

	ts, ok := db.Dialect.(storage.TextSearchDialect)
	if !ok {
		t.Fatal("expected SQLiteDialect to implement TextSearchDialect")
	}
	clause, args, handled := ts.TextSearchPredicate("m", "body", []string{"deploy", "go"})
	if !handled {
		t.Fatal("expected SQLiteDialect FTS5 trigram TextSearchPredicate to handle >=3-rune fragments")
	}
	if !strings.Contains(clause, "messages_fts MATCH ?") || !strings.Contains(clause, "unicode_lower(m.body) LIKE ?") {
		t.Fatalf("unexpected FTS5 predicate clause: %s", clause)
	}
	if len(args) != 3 {
		t.Fatalf("expected 3 args (1 FTS + 2 LIKE), got %d: %#v", len(args), args)
	}
	// Short-only fragments (<3 runes) must fall back cleanly to LIKE.
	if _, _, shortHandled := ts.TextSearchPredicate("m", "body", []string{"go", "ci"}); shortHandled {
		t.Fatal("expected short-only fragments (<3 runes) to fall back to standard LIKE")
	}
}

func TestSQLiteMigrationsPluginKVCollectionsAndPoolInvalidation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath1 := filepath.Join(tmp, "node1.sqlite3")
	dbPath2 := filepath.Join(tmp, "node2.sqlite3")

	var current atomic.Int32
	current.Store(1)
	var seenScope atomic.Value

	resolver := storage.ResolverFunc(func(rctx context.Context) (storage.Target, error) {
		seenScope.Store(storage.DBScopeFromContext(rctx))
		dsn := dbPath1
		if current.Load() != 1 {
			dsn = dbPath2
		}
		target, err := sqlitetest.Target(dsn)
		if err != nil {
			return storage.Target{}, err
		}
		target.CacheKey = "primary"
		return target, nil
	})

	pm := storage.NewPoolManager(resolver, 4)
	defer pm.Close()

	db1, err := pm.DB(storage.WithDBScope(ctx, storage.DBScopeNode))
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	if got, _ := seenScope.Load().(storage.DBScope); got != storage.DBScopeNode {
		t.Fatalf("expected DBScopeNode in resolver ctx, got %q", got)
	}
	// Migrations must be idempotent.
	if err := db1.Migrate(ctx); err != nil {
		t.Fatalf("second migrate failed: %v", err)
	}

	// Test PluginKVStore.
	kv := storage.NewPluginKVStore(db1)
	if err := kv.Set(ctx, "p1", "i1", "k:a", "alpha", 0); err != nil {
		t.Fatal(err)
	}
	if err := kv.Set(ctx, "p1", "i1", "k:b", "beta", 0); err != nil {
		t.Fatal(err)
	}
	if err := kv.Set(ctx, "p1", "i1", "k:short", "gone", 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	val, ok, err := kv.Get(ctx, "p1", "i1", "k:a")
	if err != nil || !ok || val != "alpha" {
		t.Fatalf("unexpected kv get: val=%q ok=%v err=%v", val, ok, err)
	}
	// Isolated namespace: different instance cannot see p1/i1 keys.
	if _, ok, _ := kv.Get(ctx, "p1", "i2", "k:a"); ok {
		t.Fatal("cross-instance KV leak")
	}
	time.Sleep(40 * time.Millisecond)
	if _, ok, _ := kv.Get(ctx, "p1", "i1", "k:short"); ok {
		t.Fatal("expired KV item should not be returned")
	}
	items, err := kv.List(ctx, "p1", "i1", "k:", 10)
	if err != nil || len(items) != 2 {
		t.Fatalf("unexpected kv list: %+v err=%v", items, err)
	}

	// Test PluginCollectionStore.
	schemas := map[string]map[string]string{
		"threads": {"chatId": "string", "seq": "number", "pinned": "boolean"},
	}
	cols := storage.NewPluginCollectionStore(db1, schemas)
	if err := cols.Put(ctx, "p1", "i1", "threads", "t1", map[string]any{"chatId": "c1", "seq": 10, "pinned": true, "title": "first"}); err != nil {
		t.Fatal(err)
	}
	if err := cols.Put(ctx, "p1", "i1", "threads", "t2", map[string]any{"chatId": "c1", "seq": 20, "pinned": false, "title": "second"}); err != nil {
		t.Fatal(err)
	}
	if err := cols.Put(ctx, "p1", "i1", "threads", "t3", map[string]any{"chatId": "c2", "seq": 5, "pinned": true, "title": "other"}); err != nil {
		t.Fatal(err)
	}
	rows, err := cols.Query(ctx, "p1", "i1", "threads", host.CollectionQuery{
		Where:   map[string]any{"chatId": "c1"},
		OrderBy: "seq",
		Desc:    true,
		Limit:   1,
	})
	if err != nil || len(rows) != 1 || rows[0]["title"] != "second" {
		t.Fatalf("unexpected collection query: %+v err=%v", rows, err)
	}
	cnt, err := cols.Count(ctx, "p1", "i1", "threads", map[string]any{"pinned": true})
	if err != nil || cnt != 2 {
		t.Fatalf("unexpected collection count: %d err=%v", cnt, err)
	}

	// Long indexed strings (>191 chars) sharing a 250-char prefix must remain distinct under hash+exact lookup!
	longPrefix := "https://example.com/" + strings.Repeat("segment/", 32)
	longA := longPrefix + "doc-alpha"
	longB := longPrefix + "doc-beta"
	if err := cols.Put(ctx, "p1", "i1", "threads", "long-a", map[string]any{"chatId": longA, "title": "A"}); err != nil {
		t.Fatal(err)
	}
	if err := cols.Put(ctx, "p1", "i1", "threads", "long-b", map[string]any{"chatId": longB, "title": "B"}); err != nil {
		t.Fatal(err)
	}
	longRows, err := cols.Query(ctx, "p1", "i1", "threads", host.CollectionQuery{Where: map[string]any{"chatId": longB}})
	if err != nil || len(longRows) != 1 || longRows[0]["title"] != "B" {
		t.Fatalf("long indexed string exact lookup failed: rows=%+v err=%v", longRows, err)
	}

	// Test pool invalidation & hot swap to rotated DSN!
	current.Store(2)
	pm.Invalidate("primary")
	db2, err := pm.DB(ctx)
	if err != nil {
		t.Fatalf("open rotated db2: %v", err)
	}
	if db2 == db1 {
		t.Fatal("expected fresh pool after Invalidate")
	}
	kv2 := storage.NewPluginKVStore(db2)
	if _, ok, _ := kv2.Get(ctx, "p1", "i1", "k:a"); ok {
		t.Fatal("expected empty new database after rotation")
	}

	// Concurrent atomic upsert on the same absent KV key and collection doc must never fail.
	kvConc := storage.NewPluginKVStore(db2)
	colsConc := storage.NewPluginCollectionStore(db2, schemas)
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := range 16 {
		wg.Go(func() {
			if err := kvConc.Set(ctx, "p1", "i1", "race-key", "val", 0); err != nil {
				errCh <- err
			}
			if err := colsConc.Put(ctx, "p1", "i1", "threads", "race-doc", map[string]any{"chatId": "c-race", "seq": g}); err != nil {
				errCh <- err
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent upsert failed: %v", err)
	}

	// Concurrent Put + Delete on the same document must never leave orphaned index rows.
	for round := range 20 {
		var pdWG sync.WaitGroup
		pdWG.Go(func() {
			_ = colsConc.Put(ctx, "p1", "i1", "threads", "flip-doc", map[string]any{"chatId": "c-flip", "seq": round})
		})
		pdWG.Go(func() {
			_ = colsConc.Delete(ctx, "p1", "i1", "threads", "flip-doc")
		})
		pdWG.Wait()
		_, exists, err := colsConc.Get(ctx, "p1", "i1", "threads", "flip-doc")
		if err != nil {
			t.Fatal(err)
		}
		cnt, err := colsConc.Count(ctx, "p1", "i1", "threads", map[string]any{"chatId": "c-flip"})
		if err != nil {
			t.Fatal(err)
		}
		var wantCnt int64
		if exists {
			wantCnt = 1
		}
		if cnt != wantCnt {
			t.Fatalf("round %d: doc exists=%v but indexed count=%d (orphan/missing index)", round, exists, cnt)
		}
	}

	// ErrRouteRequired propagation through PoolManager.
	pmErr := storage.NewPoolManager(storage.ResolverFunc(func(context.Context) (storage.Target, error) {
		return storage.Target{}, storage.ErrRouteRequired
	}), 2)
	defer pmErr.Close()
	if _, err := pmErr.DB(ctx); !errors.Is(err, storage.ErrRouteRequired) {
		t.Fatalf("expected ErrRouteRequired, got %v", err)
	}
}

func TestSQLiteInMemoryPoolsAreIsolated(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	t.Chdir(tmp)

	db1, err := sqlitetest.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	defer db1.Close()

	db2, err := sqlitetest.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer db2.Close()

	kv1 := storage.NewPluginKVStore(db1)
	kv2 := storage.NewPluginKVStore(db2)
	if err := kv1.Set(ctx, "p1", "i1", "isolated-key", "from-db1", 0); err != nil {
		t.Fatalf("kv1.Set: %v", err)
	}
	if val, ok, err := kv2.Get(ctx, "p1", "i1", "isolated-key"); err != nil || ok {
		t.Fatalf("independent :memory: pools leaked state: val=%q ok=%v err=%v", val, ok, err)
	}

	// Verify named in-memory URI did not materialize any files in cwd.
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no files on disk for :memory: pools, found %d entries", len(entries))
	}
}

func TestMigrateUpgradesExistingTablesWithMissingColumns(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy-v04.sqlite3")

	// Seed a SQLite database with the pre-PR#187 schema lacking conversations.provider_target and messages.metadata_json.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	legacyDDL := []string{
		`CREATE TABLE conversations (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			channel_id TEXT NOT NULL,
			target TEXT NOT NULL,
			conversation_key TEXT NOT NULL,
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
		`CREATE TABLE messages (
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
			created_at INTEGER NOT NULL
		)`,
		`INSERT INTO conversations (id, agent_id, channel_id, target, conversation_key, kind, created_at, updated_at)
		 VALUES ('conv-1', 'ag-1', 'tg-1', 'dm:@alice', 'telegram:1:100', 'dm', 1000, 1000)`,
		`INSERT INTO messages (id, conversation_id, agent_id, seq, target, sender_type, body, created_at)
		 VALUES ('msg-1', 'conv-1', 'ag-1', 1, 'dm:@alice', 'human', 'hello', 1000)`,
	}
	for _, stmt := range legacyDDL {
		if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
			rawDB.Close()
			t.Fatalf("seed legacy schema: %v", err)
		}
	}
	rawDB.Close()

	// Opening via sqlitetest.Open invokes Migrate and must upgrade existing tables in place.
	db, err := sqlitetest.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlitetest.Open upgrade failed: %v", err)
	}
	defer db.Close()

	// Second Migrate must remain strictly idempotent.
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	var providerTarget, metadataJSON string
	if err := db.SQL.QueryRowContext(ctx, `SELECT provider_target FROM conversations WHERE id = 'conv-1'`).Scan(&providerTarget); err != nil {
		t.Fatalf("select upgraded provider_target: %v", err)
	}
	if providerTarget != "" {
		t.Fatalf("expected default empty provider_target, got %q", providerTarget)
	}
	if err := db.SQL.QueryRowContext(ctx, `SELECT metadata_json FROM messages WHERE id = 'msg-1'`).Scan(&metadataJSON); err != nil {
		t.Fatalf("select upgraded metadata_json: %v", err)
	}
	if metadataJSON != "{}" {
		t.Fatalf("expected default '{}' metadata_json, got %q", metadataJSON)
	}
}
