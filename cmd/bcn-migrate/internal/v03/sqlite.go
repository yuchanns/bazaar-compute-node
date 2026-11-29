package v03

import (
	"context"

	cmdsqlite "github.com/yuchanns/bazaar-compute-node/cmd/internal/sqlite"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// OpenSQLite opens and migrates a destination 0.4 SQLite database with WAL journaling,
// busy_timeout, foreign_keys, and unicode_lower() enabled.
func OpenSQLite(ctx context.Context, dsn string) (*storage.DB, error) {
	return cmdsqlite.OpenStorage(ctx, dsn, "migrate-dst")
}
