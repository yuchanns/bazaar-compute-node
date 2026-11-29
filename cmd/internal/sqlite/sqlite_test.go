package sqlite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func TestOpenStorageSQLite03Parity(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bcn-data")
	dbPath := filepath.Join(dir, "bcn.db")

	db, err := OpenStorage(t.Context(), dbPath, "")
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	defer db.Close()

	// F63: explicit synchronous=NORMAL, WAL, foreign_keys=1, and POSIX 0700/0600 permissions.
	var syncMode int
	if err := db.SQL.QueryRowContext(t.Context(), `PRAGMA synchronous`).Scan(&syncMode); err != nil {
		t.Fatalf("PRAGMA synchronous: %v", err)
	}
	if syncMode != 1 { // 1 == NORMAL in SQLite
		t.Fatalf("expected synchronous=NORMAL (1), got %d", syncMode)
	}
	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		if got := dirInfo.Mode().Perm(); got != 0o700 {
			t.Fatalf("expected dir perm 0700, got %o", got)
		}
		fileInfo, err := os.Stat(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if got := fileInfo.Mode().Perm(); got != 0o600 {
			t.Fatalf("expected db file perm 0600, got %o", got)
		}
	}

	// F64: dedicated query_only reader pool concurrent with writer.
	if db.ReadSQL == nil {
		t.Fatal("expected dedicated ReadSQL pool for file-backed SQLite")
	}
	if _, err := db.ReadSQL.ExecContext(t.Context(), `INSERT INTO settings (agent_id, k, v, updated_at) VALUES ('a', 'k', 'v', 1)`); err == nil {
		t.Fatal("expected query_only reader pool to reject writes")
	}
	if err := db.Read(t.Context(), storage.ReadOptions{Snapshot: true}, func(ctx context.Context, q storage.Querier) error {
		var version int
		if err := q.QueryRowContext(ctx, `SELECT version FROM schema_migrations WHERE module = ?`, schemaModuleName).Scan(&version); err != nil {
			return err
		}
		if version != currentSchemaVersion {
			t.Fatalf("expected schema version %d, got %d", currentSchemaVersion, version)
		}
		return nil
	}); err != nil {
		t.Fatalf("db.Read snapshot: %v", err)
	}

	// F65: partial UNIQUE inbound dedup constraint and CHECK constraints enforced at DB layer.
	_, err = db.ExecContext(t.Context(),
		`INSERT INTO messages (id, conversation_id, agent_id, seq, target, provider_msg_id, sender_type, body, is_outbound, delivery_state, created_at)
		 VALUES ('m1', 'c1', 'a1', 1, 'dm:@u', 'pm1', 'human', 'hi', 0, '', 100)`,
	)
	if err != nil {
		t.Fatalf("insert inbound m1: %v", err)
	}
	_, err = db.ExecContext(t.Context(),
		`INSERT INTO messages (id, conversation_id, agent_id, seq, target, provider_msg_id, sender_type, body, is_outbound, delivery_state, created_at)
		 VALUES ('m2', 'c1', 'a1', 2, 'dm:@u', 'pm1', 'human', 'dup', 0, '', 101)`,
	)
	if !errors.Is(err, storage.ErrStorageIntegrity) {
		t.Fatalf("expected ErrStorageIntegrity on duplicate inbound provider_msg_id, got %v", err)
	}
	_, err = db.ExecContext(t.Context(),
		`INSERT INTO messages (id, conversation_id, agent_id, seq, target, provider_msg_id, sender_type, body, is_outbound, delivery_state, created_at)
		 VALUES ('m3', 'c1', 'a1', 3, 'dm:@u', '', 'agent', 'out', 1, '', 102)`,
	)
	if !errors.Is(err, storage.ErrStorageIntegrity) {
		t.Fatalf("expected ErrStorageIntegrity on outbound message with empty delivery_state, got %v", err)
	}

	// F66: unknown higher schema version must be rejected cleanly with ErrMigration.
	if _, err := db.SQL.ExecContext(t.Context(), `UPDATE schema_migrations SET version = 999 WHERE module = ?`, schemaModuleName); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStorage(t.Context(), dbPath, ""); !errors.Is(err, storage.ErrMigration) {
		t.Fatalf("expected ErrMigration for unknown future schema version, got %v", err)
	}
}
