package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitedialect"
)

func openInternalTestSQLite(t *testing.T) *DB {
	t.Helper()
	d := sqlitedialect.New()
	db, err := Open(context.Background(), Target{
		DriverName:   "sqlite",
		DSN:          "file:" + t.Name() + "?mode=memory&cache=shared",
		Dialect:      d,
		MaxOpenConns: 1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := d.Migrate(context.Background(), db.SQL); err != nil {
		_ = db.Close()
		t.Fatalf("Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPluginCollectionStoreReclaimsDocLocks(t *testing.T) {
	ctx := context.Background()
	db := openInternalTestSQLite(t)

	cols := NewPluginCollectionStore(db, map[string]map[string]string{
		"items": {"tag": "string"},
	})

	for i := range 200 {
		id := fmt.Sprintf("doc-%d", i)
		if err := cols.Put(ctx, "p1", "i1", "items", id, map[string]any{"tag": "v"}); err != nil {
			t.Fatalf("Put %s: %v", id, err)
		}
		if err := cols.Delete(ctx, "p1", "i1", "items", id); err != nil {
			t.Fatalf("Delete %s: %v", id, err)
		}
	}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 20 {
				_ = cols.Put(ctx, "p1", "i1", "items", "shared", map[string]any{"tag": fmt.Sprintf("%d-%d", g, i)})
			}
		})
	}
	wg.Wait()

	if got := cols.activeDocLockCount(); got != 0 {
		t.Fatalf("expected all doc locks to be reclaimed after operations finish, got %d retained", got)
	}
}

func TestPluginCollectionStorePreservesInt64Precision(t *testing.T) {
	ctx := context.Background()
	db := openInternalTestSQLite(t)

	const wantA int64 = 9007199254740993 // 2^53 + 1 (cannot be represented exactly in float64)
	const wantB int64 = 9007199254740995 // 2^53 + 3

	cols := NewPluginCollectionStore(db, map[string]map[string]string{
		"records": {"group": "string"},
	})
	if err := cols.Put(ctx, "p1", "i1", "records", "d1", map[string]any{
		"group":  "g1",
		"big":    wantA,
		"nested": map[string]any{"id": wantB},
		"list":   []any{wantA, wantB},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}

	got, ok, err := cols.Get(ctx, "p1", "i1", "records", "d1")
	if err != nil || !ok {
		t.Fatalf("Get: ok=%v err=%v", ok, err)
	}
	if v, ok := got["big"].(int64); !ok || v != wantA {
		t.Fatalf("Get big=%#v (%T), want int64(%d)", got["big"], got["big"], wantA)
	}
	nested := got["nested"].(map[string]any)
	if v, ok := nested["id"].(int64); !ok || v != wantB {
		t.Fatalf("Get nested.id=%#v (%T), want int64(%d)", nested["id"], nested["id"], wantB)
	}
	list := got["list"].([]any)
	if v, ok := list[0].(int64); !ok || v != wantA {
		t.Fatalf("Get list[0]=%#v (%T), want int64(%d)", list[0], list[0], wantA)
	}

	// Both filtered and unfiltered Query paths must preserve int64 precision.
	for _, q := range []host.CollectionQuery{
		{Where: map[string]any{"group": "g1"}},
		{},
	} {
		rows, err := cols.Query(ctx, "p1", "i1", "records", q)
		if err != nil || len(rows) != 1 {
			t.Fatalf("Query(%+v): rows=%+v err=%v", q, rows, err)
		}
		if v, ok := rows[0]["big"].(int64); !ok || v != wantA {
			t.Fatalf("Query(%+v) big=%#v (%T), want int64(%d)", q, rows[0]["big"], rows[0]["big"], wantA)
		}
	}
}

func TestPluginCollectionStoreExactNumericIndexEqualityAndOrder(t *testing.T) {
	ctx := context.Background()
	db := openInternalTestSQLite(t)

	const (
		nA int64 = 9007199254740992 // 2^53 (exact in float64)
		nB int64 = 9007199254740993 // 2^53 + 1 (rounds to 2^53 in float64)
	)
	cols := NewPluginCollectionStore(db, map[string]map[string]string{
		"nums": {"n": "number"},
	})
	if err := cols.Put(ctx, "p1", "i1", "nums", "d1", map[string]any{"id": "d1", "n": nA}); err != nil {
		t.Fatalf("Put d1: %v", err)
	}
	if err := cols.Put(ctx, "p1", "i1", "nums", "d2", map[string]any{"id": "d2", "n": nB}); err != nil {
		t.Fatalf("Put d2: %v", err)
	}
	if err := cols.Put(ctx, "p1", "i1", "nums", "d3", map[string]any{"id": "d3", "n": float64(42.0)}); err != nil {
		t.Fatalf("Put d3: %v", err)
	}

	// Exact int64 query must match only d2, never d1.
	cntB, err := cols.Count(ctx, "p1", "i1", "nums", map[string]any{"n": nB})
	if err != nil || cntB != 1 {
		t.Fatalf("Count(n=%d) = %d, err=%v; want 1", nB, cntB, err)
	}
	rowsB, err := cols.Query(ctx, "p1", "i1", "nums", host.CollectionQuery{Where: map[string]any{"n": nB}})
	if err != nil || len(rowsB) != 1 || rowsB[0]["id"] != "d2" {
		t.Fatalf("Query(n=%d) = %+v, err=%v; want only d2", nB, rowsB, err)
	}

	// float64(2^53) must match only d1 (exact value 2^53), never d2 (2^53 + 1).
	cntA, err := cols.Count(ctx, "p1", "i1", "nums", map[string]any{"n": float64(nA)})
	if err != nil || cntA != 1 {
		t.Fatalf("Count(n=float64(%d)) = %d, err=%v; want 1", nA, cntA, err)
	}
	rowsA, err := cols.Query(ctx, "p1", "i1", "nums", host.CollectionQuery{Where: map[string]any{"n": float64(nA)}})
	if err != nil || len(rowsA) != 1 || rowsA[0]["id"] != "d1" {
		t.Fatalf("Query(n=float64(%d)) = %+v, err=%v; want only d1", nA, rowsA, err)
	}

	// Canonical integer/float representation: int64(42) matches stored float64(42.0).
	cnt42, err := cols.Count(ctx, "p1", "i1", "nums", map[string]any{"n": int64(42)})
	if err != nil || cnt42 != 1 {
		t.Fatalf("Count(n=42) = %d, err=%v; want 1", cnt42, err)
	}

	// Ordering by numeric field preserves exact int64 ordering above 2^53.
	ordered, err := cols.Query(ctx, "p1", "i1", "nums", host.CollectionQuery{OrderBy: "n", Desc: true})
	if err != nil || len(ordered) != 3 {
		t.Fatalf("ordered query: %+v err=%v", ordered, err)
	}
	if ordered[0]["id"] != "d2" || ordered[1]["id"] != "d1" || ordered[2]["id"] != "d3" {
		t.Fatalf("unexpected desc order: [%v, %v, %v]", ordered[0]["id"], ordered[1]["id"], ordered[2]["id"])
	}
}
