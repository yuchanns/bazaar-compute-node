package main

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrations embed.FS

const legacyPackage = "bazaar-contrib-legacy-node-migrations"

func sqliteURI(path, mode string) string {
	q := url.Values{"mode": {mode}, "_pragma": {"busy_timeout(5000)"}, "_txlock": {"immediate"}}
	u := url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: q.Encode()}
	return u.String()
}

// migrateDatabase continues the legacy SQLite migration chain in one transaction.
// Existing migration ledger rows remain untouched.
func migrateDatabase(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", sqliteURI(path, "rw"))
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Databases created directly by the current schema have no legacy migration ledger.
	var hasHistory bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master
  WHERE name IN ('schema_migrations', 'contrib_schema_migrations'))`).Scan(&hasHistory); err != nil {
		return err
	}
	if !hasHistory {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS contrib_schema_migrations (
  package TEXT NOT NULL, version INTEGER NOT NULL, name TEXT NOT NULL,
  applied_at_ms INTEGER NOT NULL, duration_ms INTEGER NOT NULL,
  PRIMARY KEY(package, version))`); err != nil {
		return err
	}
	var current int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM contrib_schema_migrations
  WHERE package IN (?, 'bazaar-contrib-node-migrations')`, legacyPackage).Scan(&current); err != nil {
		return err
	}
	if current == 0 {
		var hasOld bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='schema_migrations')`).Scan(&hasOld); err != nil {
			return err
		}
		if hasOld {
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM schema_migrations`).Scan(&current); err != nil {
				return err
			}
		}
		// Installations initialized directly at the business-module baselines inherit v32.
		if current == 0 {
			current = 32
		}
	}
	if current > 32 {
		return fmt.Errorf("unsupported SQLite migration version %d", current)
	}
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	for i, name := range files {
		version := i + 1
		if version <= current {
			continue
		}
		script, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		started := time.Now()
		if _, err := tx.ExecContext(ctx, string(script)); err != nil {
			return fmt.Errorf("SQLite migration %s: %w", name, err)
		}
		label := strings.TrimSuffix(filepath.Base(name)[3:], ".sql")
		if _, err := tx.ExecContext(ctx, `INSERT INTO contrib_schema_migrations VALUES (?, ?, ?, ?, ?)`,
			legacyPackage, version, label, time.Now().UnixMilli(), time.Since(started).Milliseconds()); err != nil {
			return err
		}
	}
	// The legacy business modules inherit v32; their only later change is messages v2.
	for _, mod := range []struct{ pkg, name string }{
		{"messages", "messages_node_schema"}, {"agent", "agent_schema"},
		{"collaboration", "collaboration_schema"}, {"reminder", "reminder_schema"},
	} {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO contrib_schema_migrations VALUES (?, 1, ?, ?, 0)`,
			"bazaar-contrib-"+mod.pkg, mod.name, time.Now().UnixMilli()); err != nil {
			return err
		}
	}
	var messagesVersion int
	if err := tx.QueryRowContext(ctx, `SELECT MAX(version) FROM contrib_schema_migrations WHERE package='bazaar-contrib-messages'`).Scan(&messagesVersion); err != nil {
		return err
	}
	if messagesVersion < 2 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE messages ADD COLUMN edit_version TEXT NOT NULL DEFAULT '';
   ALTER TABLE messages ADD COLUMN edit_of_message_id TEXT;
   DROP INDEX idx_messages_inbound_provider_identity;
   CREATE UNIQUE INDEX idx_messages_inbound_provider_identity
    ON messages(agent_id, channel, provider_thread_id, provider_message_id, edit_version)
    WHERE direction='inbound';
   INSERT INTO contrib_schema_migrations VALUES ('bazaar-contrib-messages', 2, 'messages_node_inbound_edits', ?, 0)`,
			time.Now().UnixMilli()); err != nil {
			return err
		}
	}
	return tx.Commit()
}
