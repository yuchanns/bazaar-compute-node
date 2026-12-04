package messages

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
)

func TestSearchTimeoutDetectsCancelCause(t *testing.T) {
	conn, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	tx, err := conn.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(context.DeadlineExceeded)

	var searchOp db.Op
	for _, candidate := range Ops(db.DefaultTables()) {
		if candidate.Name == "messages.search" {
			searchOp = candidate
			break
		}
	}
	if searchOp.Run == nil {
		t.Fatal("messages.search op not found")
	}

	_, err = searchOp.Run(ctx, tx, dialect, []any{
		"agent:agent-1",
		"kana",
		map[any]any{"query": "hello", "sort": "time", "limit": int64(20), "offset": int64(0)},
		nil,
		"approved",
	})
	var coded db.CodedError
	if !errors.As(err, &coded) || coded.ErrorCode() != "SEARCH_TIMEOUT" {
		t.Fatalf("err = %T (%v), want SEARCH_TIMEOUT CodedError", err, err)
	}
	if !strings.Contains(coded.ErrorMessage(), "narrow the keywords or time range, or specify a target") {
		t.Fatalf("message = %q", coded.ErrorMessage())
	}
}
