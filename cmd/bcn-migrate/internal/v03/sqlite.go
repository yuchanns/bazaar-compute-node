package v03

import (
	"context"
	"database/sql/driver"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	sqlite "modernc.org/sqlite"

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

// OpenSQLite opens and migrates a destination 0.4 SQLite database with WAL journaling,
// busy_timeout, foreign_keys, and unicode_lower() enabled.
func OpenSQLite(ctx context.Context, dsn string) (*storage.DB, error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return nil, fmt.Errorf("migrate-v03: sqlite DSN/path is required")
	}
	uri := dsn
	if dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
		absPath, err := filepath.Abs(dsn)
		if err != nil {
			return nil, err
		}
		if dir := filepath.Dir(absPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return nil, err
			}
		}
		slashed := filepath.ToSlash(absPath)
		if !strings.HasPrefix(slashed, "/") {
			slashed = "/" + slashed
		}
		uri = "file:" + (&url.URL{Path: slashed}).EscapedPath() + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	}
	return storage.Open(ctx, storage.Target{
		DriverName:   "sqlite",
		DSN:          uri,
		Dialect:      storage.NewSQLiteDialect(),
		MaxOpenConns: 1,
		MaxIdleConns: 1,
		CacheKey:     "migrate-dst",
	})
}
