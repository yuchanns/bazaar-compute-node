package sqlitetest

import (
	"context"
	"database/sql/driver"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	sqlite "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/sqlitedialect"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func init() {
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

var memDBSeq atomic.Uint64

// Target builds a modernc.org/sqlite storage.Target for path (or ":memory:") using sqlitedialect.
func Target(dsn string) (storage.Target, error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return storage.Target{}, fmt.Errorf("sqlitetest: DSN/path is required")
	}
	uri := dsn
	if dsn == ":memory:" {
		uri = fmt.Sprintf("file:bcn_mem_%d?mode=memory&cache=shared&_pragma=foreign_keys(1)", memDBSeq.Add(1))
	} else if !strings.HasPrefix(dsn, "file:") {
		absPath, err := filepath.Abs(dsn)
		if err != nil {
			return storage.Target{}, err
		}
		if dir := filepath.Dir(absPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return storage.Target{}, err
			}
		}
		slashed := filepath.ToSlash(absPath)
		if !strings.HasPrefix(slashed, "/") {
			slashed = "/" + slashed
		}
		uri = "file:" + (&url.URL{Path: slashed}).EscapedPath() + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	}
	return storage.Target{
		DriverName:   "sqlite",
		DSN:          uri,
		Dialect:      sqlitedialect.New(),
		MaxOpenConns: 1,
		MaxIdleConns: 1,
		CacheKey:     "sqlite:" + dsn,
	}, nil
}

// Open opens and migrates a pure-Go SQLite database for tests.
func Open(ctx context.Context, dsn string) (*storage.DB, error) {
	t, err := Target(dsn)
	if err != nil {
		return nil, err
	}
	db, err := storage.Open(ctx, t)
	if err != nil {
		return nil, err
	}
	if d, ok := t.Dialect.(*sqlitedialect.Dialect); ok {
		if err := d.Migrate(ctx, db.SQL); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}
