// Package sqlmigrate upgrades BCN SQLite databases from any historical version
// (0.1/0.2 schema_migrations v1..v32 and 0.3 module schemas) to the latest 0.4
// schema, preserving 0.3's contrib_schema_migrations and contrib_schema_tables
// ledgers and safely renaming the database file to node.sqlite3.
package sqlmigrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

const (
	pkgLegacyNodeMigrations = "bazaar-contrib-legacy-node-migrations"
	pkgLegacyAlias          = "bazaar-contrib-node-migrations"
	pkgMessages             = "bazaar-contrib-messages"
	pkgAgent                = "bazaar-contrib-agent"
	pkgCollaboration        = "bazaar-contrib-collaboration"
	pkgReminder             = "bazaar-contrib-reminder"
	legacyFinalVersion      = 32
)

type moduleSpec struct {
	pkg        string
	tables     []string
	baseline   migrationStep
	migrations []migrationStep
}

var businessModules = []moduleSpec{
	{
		pkg: pkgMessages,
		tables: []string{
			"_consumer_cursors_v20",
			"_message_events_v18",
			"_message_order_v18",
			"_messages_v18",
			"_messages_v19",
			"_messages_v20",
			"_messages_v30",
			"_outbound_messages_provider_attempts",
			"bcn_sessions",
			"channel_sessions",
			"consumer_cursors",
			"inbound_attachments",
			"inbound_messages",
			"message_search",
			"messages",
			"outbound_messages",
			"threads",
		},
		baseline: migrationStep{
			version: 1,
			name:    "messages_node_schema",
			apply: func(ctx context.Context, tx *sql.Tx) error {
				if err := execAll(ctx, tx,
					ddlChannelSessionsBaseline,
					ddlThreadsBaseline,
					`CREATE TABLE IF NOT EXISTS "inbound_attachments" (
						"attachment_id" TEXT PRIMARY KEY,
						"message_id" TEXT,
						"ordinal" INTEGER,
						"name" TEXT,
						"kind" TEXT,
						"state" TEXT,
						"media_type" TEXT,
						"relative_path" TEXT,
						"size_bytes" INTEGER,
						"error" TEXT
					)`,
					ddlConsumerCursorsBaseline,
				); err != nil {
					return err
				}
				exists, err := tableExistsTx(ctx, tx, "messages")
				if err != nil {
					return err
				}
				if !exists {
					if err := execAll(ctx, tx, ddlMessagesV30); err != nil {
						return err
					}
				}
				if err := execAll(ctx, tx,
					`CREATE INDEX IF NOT EXISTS "idx_channel_sessions_provider_identity" ON "channel_sessions" ("agent_id", "channel", "provider_thread_id")`,
					`CREATE INDEX IF NOT EXISTS "idx_channel_sessions_target_handle" ON "channel_sessions" ("agent_id", "target_kind", "target_handle_key") WHERE "target_handle_key" IS NOT NULL`,
					`CREATE INDEX IF NOT EXISTS "idx_threads_channel" ON "threads" ("agent_id", "channel_session_id")`,
					`CREATE INDEX IF NOT EXISTS "idx_messages_agent_direction_seq" ON "messages" ("agent_id", "direction", "seq")`,
					`CREATE UNIQUE INDEX IF NOT EXISTS "idx_messages_inbound_provider_identity" ON "messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id") WHERE "direction" = 'inbound'`,
					`CREATE INDEX IF NOT EXISTS "idx_messages_outbound_state_created" ON "messages" ("agent_id", "delivery_state", "created_at_ms") WHERE "direction" = 'outbound'`,
					`CREATE INDEX IF NOT EXISTS "idx_messages_reply_to_message" ON "messages" ("reply_to_message_id")`,
					`CREATE INDEX IF NOT EXISTS "idx_messages_agent_thread_target_seq" ON "messages" ("agent_id", "thread_id", "target", "seq")`,
					`CREATE INDEX IF NOT EXISTS "idx_messages_agent_search_time" ON "messages" ("agent_id", COALESCE("provider_time_ms", "received_at_ms", "created_at_ms"), "seq")`,
				); err != nil {
					return err
				}
				searchExists, err := tableExistsTx(ctx, tx, "message_search")
				if err != nil {
					return err
				}
				if !searchExists {
					if err := execAll(ctx, tx,
						ddlMessageSearchTable,
						ddlMessageSearchInsert,
						ddlMessageSearchDelete,
						ddlMessageSearchUpdate,
						ddlMessageSearchRebuild,
					); err != nil {
						return err
					}
				}
				return nil
			},
		},
		migrations: []migrationStep{
			{
				version: 2,
				name:    "messages_node_inbound_edits",
				apply: func(ctx context.Context, tx *sql.Tx) error {
					hasEditVer, err := columnExistsTx(ctx, tx, "messages", "edit_version")
					if err != nil {
						return err
					}
					if !hasEditVer {
						if err := execAll(ctx, tx, `ALTER TABLE "messages" ADD COLUMN "edit_version" TEXT NOT NULL DEFAULT ''`); err != nil {
							return err
						}
					}
					hasEditOf, err := columnExistsTx(ctx, tx, "messages", "edit_of_message_id")
					if err != nil {
						return err
					}
					if !hasEditOf {
						if err := execAll(ctx, tx, `ALTER TABLE "messages" ADD COLUMN "edit_of_message_id" TEXT`); err != nil {
							return err
						}
					}
					return execAll(ctx, tx,
						`DROP INDEX IF EXISTS "idx_messages_inbound_provider_identity"`,
						`CREATE UNIQUE INDEX "idx_messages_inbound_provider_identity" ON "messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id", "edit_version") WHERE "direction" = 'inbound'`,
					)
				},
			},
		},
	},
	{
		pkg: pkgAgent,
		tables: []string{
			"node_state",
			"runtime_attempts",
			"runtime_events",
			"runtime_sessions",
			"runtime_turns",
		},
		baseline: migrationStep{
			version: 1,
			name:    "agent_schema",
			apply: func(ctx context.Context, tx *sql.Tx) error {
				return execAll(ctx, tx,
					ddlRuntimeAttemptsBaseline,
					`CREATE INDEX IF NOT EXISTS "idx_runtime_attempts_session_started" ON "runtime_attempts" ("agent_id", "session_id", "started_at_ms")`,
				)
			},
		},
	},
	{
		pkg:    pkgCollaboration,
		tables: []string{"handoffs", "settings"},
		baseline: migrationStep{
			version: 1,
			name:    "collaboration_schema",
			apply: func(ctx context.Context, tx *sql.Tx) error {
				return execAll(ctx, tx, `CREATE TABLE IF NOT EXISTS "settings" (
					"agent_id" TEXT NOT NULL,
					"key" TEXT NOT NULL,
					"value" TEXT NOT NULL,
					"updated_at_ms" INTEGER NOT NULL,
					PRIMARY KEY ("agent_id", "key")
				)`)
			},
		},
	},
	{
		pkg:    pkgReminder,
		tables: []string{"reminder_occurrences", "reminders"},
		baseline: migrationStep{
			version: 1,
			name:    "reminder_schema",
			apply: func(ctx context.Context, tx *sql.Tx) error {
				return execAll(ctx, tx,
					ddlRemindersBaseline,
					`CREATE INDEX IF NOT EXISTS "idx_reminders_state_next" ON "reminders" ("state", "next_fire_at_ms", "reminder_id")`,
					`CREATE INDEX IF NOT EXISTS "idx_reminders_owner_state_updated" ON "reminders" ("agent_id", "owner_thread_id", "state", "updated_at_ms", "reminder_id")`,
				)
			},
		},
	},
}

// Options configures a SQLite database migration.
type Options struct {
	DryRun bool
}

// Result summarizes what SQLite migration performed (or would perform under DryRun).
type Result struct {
	Applied []string
	Changed bool
}

// Migrate upgrades the SQLite database at dbPath from any historical version (v1..v32
// and 0.3 module schemas) to the latest 0.4 schema.
func Migrate(ctx context.Context, dbPath string, opts Options) (Result, error) {
	if opts.DryRun {
		return planMigration(ctx, dbPath)
	}

	db, err := openSQLite(dbPath, false)
	if err != nil {
		return Result{}, fmt.Errorf("sqlmigrate: open %s: %w", dbPath, err)
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, ddlLedgerMigrations); err != nil {
		return Result{}, fmt.Errorf("sqlmigrate: create ledger migrations: %w", err)
	}
	if _, err := db.ExecContext(ctx, ddlLedgerTables); err != nil {
		return Result{}, fmt.Errorf("sqlmigrate: create ledger tables: %w", err)
	}

	var applied []string

	// 1. Legacy node migrations (v1..v32), upgrade_only semantics matching 0.3.
	legacySteps, legacyVer, err := migrateLegacy(ctx, db)
	if err != nil {
		return Result{}, err
	}
	applied = append(applied, legacySteps...)

	// 2. Business modules (messages v1->v2, agent v1, collaboration v1, reminder v1).
	for _, mod := range businessModules {
		modSteps, err := migrateModule(ctx, db, mod, legacyVer)
		if err != nil {
			return Result{}, err
		}
		applied = append(applied, modSteps...)
	}

	// Flush WAL cleanly before closing so any subsequent file rename carries all changes.
	_, _ = db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)

	return Result{
		Applied: applied,
		Changed: len(applied) > 0,
	}, nil
}

// RenameDatabase moves srcPath (and any accompanying -wal / -shm files) to dstPath.
// It is a no-op if srcPath and dstPath refer to the same file, and refuses to overwrite
// an existing distinct file at dstPath.
func RenameDatabase(ctx context.Context, srcPath, dstPath string) (bool, error) {
	srcInfo, err := os.Stat(srcPath)
	if err != nil {
		return false, err
	}
	if dstInfo, err := os.Stat(dstPath); err == nil {
		if os.SameFile(srcInfo, dstInfo) {
			return false, nil
		}
		return false, fmt.Errorf("sqlmigrate: target database %s already exists; refusing to overwrite", dstPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}

	// Checkpoint WAL on srcPath before moving so companion files are flushed cleanly.
	if db, err := openSQLite(srcPath, false); err == nil {
		_, _ = db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
		_ = db.Close()
	}

	if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
		return false, err
	}
	if err := os.Rename(srcPath, dstPath); err != nil {
		return false, fmt.Errorf("sqlmigrate: rename %s -> %s: %w", srcPath, dstPath, err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		oldSidecar := srcPath + suffix
		if _, err := os.Stat(oldSidecar); err == nil {
			if err := os.Rename(oldSidecar, dstPath+suffix); err != nil {
				return true, fmt.Errorf("sqlmigrate: rename %s -> %s: %w", oldSidecar, dstPath+suffix, err)
			}
		}
	}
	return true, nil
}

func planMigration(ctx context.Context, dbPath string) (Result, error) {
	if _, err := os.Stat(dbPath); err != nil {
		return Result{}, err
	}
	db, err := openSQLite(dbPath, true)
	if err != nil {
		return Result{}, fmt.Errorf("sqlmigrate: open %s: %w", dbPath, err)
	}
	defer db.Close()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Result{}, err
	}
	defer tx.Rollback()

	legacyVer, _, err := detectLegacyVersionTx(ctx, tx)
	if err != nil {
		return Result{}, err
	}
	if legacyVer > legacyFinalVersion {
		return Result{}, fmt.Errorf("sqlmigrate: %s has unknown applied migration version %d", pkgLegacyNodeMigrations, legacyVer)
	}

	var planned []string
	effectiveLegacy := legacyVer
	if legacyVer > 0 && legacyVer < legacyFinalVersion {
		for _, m := range legacyNodeMigrations {
			if m.version > legacyVer {
				planned = append(planned, fmt.Sprintf("%s@v%d:%s", pkgLegacyNodeMigrations, m.version, m.name))
			}
		}
		effectiveLegacy = legacyFinalVersion
	}

	hasLedger, err := tableExistsTx(ctx, tx, "contrib_schema_migrations")
	if err != nil {
		return Result{}, err
	}
	for _, mod := range businessModules {
		ver := 0
		if hasLedger {
			ver, _, err = ledgerVersionTx(ctx, tx, mod.pkg)
			if err != nil {
				return Result{}, err
			}
		}
		maxVer := mod.baseline.version
		if len(mod.migrations) > 0 {
			maxVer = mod.migrations[len(mod.migrations)-1].version
		}
		if ver > maxVer {
			return Result{}, fmt.Errorf("sqlmigrate: %s has unknown applied migration version %d", mod.pkg, ver)
		}
		if ver == 0 {
			if effectiveLegacy >= legacyFinalVersion {
				planned = append(planned, fmt.Sprintf("%s@v%d:%s (inherit)", mod.pkg, mod.baseline.version, mod.baseline.name))
			} else {
				planned = append(planned, fmt.Sprintf("%s@v%d:%s", mod.pkg, mod.baseline.version, mod.baseline.name))
			}
			ver = mod.baseline.version
		}
		for _, m := range mod.migrations {
			if m.version > ver {
				planned = append(planned, fmt.Sprintf("%s@v%d:%s", mod.pkg, m.version, m.name))
			}
		}
	}
	return Result{Applied: planned, Changed: len(planned) > 0}, nil
}

func migrateLegacy(ctx context.Context, db *sql.DB) ([]string, int, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()

	ver, importedName, err := detectLegacyVersionTx(ctx, tx)
	if err != nil {
		return nil, 0, err
	}
	if ver > legacyFinalVersion {
		return nil, 0, fmt.Errorf("sqlmigrate: %s has unknown applied migration version %d", pkgLegacyNodeMigrations, ver)
	}
	if ver == 0 {
		return nil, 0, nil
	}

	// Ensure ledger records imported progress from schema_migrations or alias package.
	existingVer, _, err := ledgerVersionTx(ctx, tx, pkgLegacyNodeMigrations)
	if err != nil {
		return nil, 0, err
	}
	if existingVer == 0 && ver > 0 {
		if err := recordLedgerTx(ctx, tx, pkgLegacyNodeMigrations, ver, importedName, 0); err != nil {
			return nil, 0, err
		}
	}

	if ver == legacyFinalVersion {
		if err := tx.Commit(); err != nil {
			return nil, 0, err
		}
		return nil, legacyFinalVersion, nil
	}

	// Register legacy ownership for tables so subsequent handoff matches 0.3.
	legacyTables := []string{
		"_consumer_cursors_v20", "_message_events_v18", "_message_order_v18",
		"_messages_v18", "_messages_v19", "_messages_v20", "_messages_v30",
		"_outbound_messages_provider_attempts", "bcn_sessions", "channel_sessions",
		"consumer_cursors", "handoffs", "inbound_attachments", "inbound_messages",
		"message_search", "messages", "node_state", "outbound_messages",
		"reminder_occurrences", "reminders", "runtime_attempts", "runtime_events",
		"runtime_sessions", "runtime_turns", "schema_migrations", "settings", "threads",
	}
	if err := ensureOwnersTx(ctx, tx, pkgLegacyNodeMigrations, legacyTables, map[string]bool{pkgLegacyAlias: true}); err != nil {
		return nil, 0, err
	}

	var applied []string
	for _, m := range legacyNodeMigrations {
		if m.version <= ver {
			continue
		}
		started := time.Now()
		if err := m.apply(ctx, tx); err != nil {
			return nil, 0, fmt.Errorf("sqlmigrate: %s v%d (%s): %w", pkgLegacyNodeMigrations, m.version, m.name, err)
		}
		if err := recordLedgerTx(ctx, tx, pkgLegacyNodeMigrations, m.version, m.name, time.Since(started).Milliseconds()); err != nil {
			return nil, 0, err
		}
		applied = append(applied, fmt.Sprintf("%s@v%d:%s", pkgLegacyNodeMigrations, m.version, m.name))
	}

	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return applied, legacyFinalVersion, nil
}

func migrateModule(ctx context.Context, db *sql.DB, mod moduleSpec, legacyVer int) ([]string, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	ver, _, err := ledgerVersionTx(ctx, tx, mod.pkg)
	if err != nil {
		return nil, err
	}
	maxVer := mod.baseline.version
	if len(mod.migrations) > 0 {
		maxVer = mod.migrations[len(mod.migrations)-1].version
	}
	if ver > maxVer {
		return nil, fmt.Errorf("sqlmigrate: %s has unknown applied migration version %d", mod.pkg, ver)
	}

	inherited := legacyVer >= legacyFinalVersion
	origins := map[string]bool{}
	if inherited {
		origins[pkgLegacyNodeMigrations] = true
		origins[pkgLegacyAlias] = true
	}
	if err := ensureOwnersTx(ctx, tx, mod.pkg, mod.tables, origins); err != nil {
		return nil, err
	}

	var applied []string
	if ver == 0 {
		if inherited {
			if err := recordLedgerTx(ctx, tx, mod.pkg, mod.baseline.version, mod.baseline.name, 0); err != nil {
				return nil, err
			}
			applied = append(applied, fmt.Sprintf("%s@v%d:%s (inherit)", mod.pkg, mod.baseline.version, mod.baseline.name))
		} else {
			started := time.Now()
			if err := mod.baseline.apply(ctx, tx); err != nil {
				return nil, fmt.Errorf("sqlmigrate: %s v%d (%s): %w", mod.pkg, mod.baseline.version, mod.baseline.name, err)
			}
			if err := recordLedgerTx(ctx, tx, mod.pkg, mod.baseline.version, mod.baseline.name, time.Since(started).Milliseconds()); err != nil {
				return nil, err
			}
			applied = append(applied, fmt.Sprintf("%s@v%d:%s", mod.pkg, mod.baseline.version, mod.baseline.name))
		}
		ver = mod.baseline.version
	}

	for _, m := range mod.migrations {
		if m.version <= ver {
			continue
		}
		started := time.Now()
		if err := m.apply(ctx, tx); err != nil {
			return nil, fmt.Errorf("sqlmigrate: %s v%d (%s): %w", mod.pkg, m.version, m.name, err)
		}
		if err := recordLedgerTx(ctx, tx, mod.pkg, m.version, m.name, time.Since(started).Milliseconds()); err != nil {
			return nil, err
		}
		applied = append(applied, fmt.Sprintf("%s@v%d:%s", mod.pkg, m.version, m.name))
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return applied, nil
}

func detectLegacyVersionTx(ctx context.Context, tx *sql.Tx) (int, string, error) {
	hasLedger, err := tableExistsTx(ctx, tx, "contrib_schema_migrations")
	if err != nil {
		return 0, "", err
	}
	if hasLedger {
		for _, pkg := range []string{pkgLegacyNodeMigrations, pkgLegacyAlias} {
			ver, name, err := ledgerVersionTx(ctx, tx, pkg)
			if err != nil {
				return 0, "", err
			}
			if ver > 0 {
				return ver, name, nil
			}
		}
	}

	hasOld, err := tableExistsTx(ctx, tx, "schema_migrations")
	if err != nil {
		return 0, "", err
	}
	if !hasOld {
		return 0, "", nil
	}

	rows, err := tx.QueryContext(ctx, `SELECT "version", "migration_name" FROM "schema_migrations" ORDER BY "version" ASC`)
	if err != nil {
		return 0, "", err
	}
	type histRow struct {
		version int
		name    string
	}
	var history []histRow
	for rows.Next() {
		var r histRow
		if err := rows.Scan(&r.version, &r.name); err != nil {
			rows.Close()
			return 0, "", err
		}
		history = append(history, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, "", err
	}
	rows.Close()

	if len(history) == 0 || history[0].name != "initial_node_schema" {
		return 0, "", nil
	}
	knownNames := map[int]string{}
	for _, m := range legacyNodeMigrations {
		knownNames[m.version] = m.name
	}
	for i, row := range history {
		expectedVer := i + 1
		if row.version != expectedVer {
			return 0, "", fmt.Errorf("sqlmigrate: %s existing migration ledger has a version gap at %d", pkgLegacyNodeMigrations, row.version)
		}
		if expectedName, ok := knownNames[row.version]; ok && expectedName != row.name {
			return 0, "", fmt.Errorf("sqlmigrate: migration %d (%q) does not match its ledger entry (%q)", row.version, expectedName, row.name)
		}
	}
	last := history[len(history)-1]
	return last.version, last.name, nil
}

func ledgerVersionTx(ctx context.Context, tx *sql.Tx, pkg string) (int, string, error) {
	var ver int
	var name string
	err := tx.QueryRowContext(ctx,
		`SELECT "version", "name" FROM "contrib_schema_migrations" WHERE "package" = ? ORDER BY "version" DESC LIMIT 1`,
		pkg,
	).Scan(&ver, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	return ver, name, nil
}

func recordLedgerTx(ctx context.Context, tx *sql.Tx, pkg string, version int, name string, durationMS int64) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO "contrib_schema_migrations" ("package", "version", "name", "applied_at_ms", "duration_ms") VALUES (?, ?, ?, ?, ?)`,
		pkg, version, name, time.Now().UnixMilli(), durationMS,
	)
	return err
}

func ensureOwnersTx(ctx context.Context, tx *sql.Tx, pkg string, tables []string, origins map[string]bool) error {
	for _, tbl := range tables {
		if tbl == "contrib_schema_migrations" || tbl == "contrib_schema_tables" {
			return fmt.Errorf("sqlmigrate: table %q belongs to the schema service", tbl)
		}
		var owner string
		err := tx.QueryRowContext(ctx, `SELECT "package" FROM "contrib_schema_tables" WHERE "name" = ?`, tbl).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			if _, ierr := tx.ExecContext(ctx, `INSERT INTO "contrib_schema_tables" ("name", "package") VALUES (?, ?)`, tbl, pkg); ierr != nil {
				return ierr
			}
			continue
		}
		if err != nil {
			return err
		}
		if owner == pkg {
			continue
		}
		if !origins[owner] {
			return fmt.Errorf("sqlmigrate: table %q belongs to %q", tbl, owner)
		}
		if _, uerr := tx.ExecContext(ctx, `UPDATE "contrib_schema_tables" SET "package" = ? WHERE "name" = ?`, pkg, tbl); uerr != nil {
			return uerr
		}
	}
	return nil
}

func tableExistsTx(ctx context.Context, tx *sql.Tx, name string) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?`, name).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func columnExistsTx(ctx context.Context, tx *sql.Tx, table, column string) (bool, error) {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info("`+table+`")`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

func openSQLite(path string, readOnly bool) (*sql.DB, error) {
	q := url.Values{}
	if readOnly {
		q.Set("mode", "ro")
		q.Add("_pragma", "busy_timeout(5000)")
	} else {
		q.Set("_txlock", "immediate")
		for _, p := range []string{"journal_mode(WAL)", "synchronous(NORMAL)", "busy_timeout(5000)"} {
			q.Add("_pragma", p)
		}
	}
	u := url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(path),
		RawQuery: q.Encode(),
	}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}
