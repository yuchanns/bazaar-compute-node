package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

func TestPluginCollectionStoreReclaimsDocLocks(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, Target{Driver: DialectSQLite, DSN: ":memory:"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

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
	db, err := Open(ctx, Target{Driver: DialectSQLite, DSN: ":memory:"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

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
