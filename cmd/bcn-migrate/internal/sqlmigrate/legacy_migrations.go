package sqlmigrate

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type migrationStep struct {
	version int
	name    string
	apply   func(ctx context.Context, tx *sql.Tx) error
}

func execAll(ctx context.Context, tx *sql.Tx, stmts ...string) error {
	for _, stmt := range stmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%w (sql: %s)", err, summarizeSQL(stmt))
		}
	}
	return nil
}

func summarizeSQL(stmt string) string {
	s := strings.Join(strings.Fields(stmt), " ")
	if len(s) > 120 {
		return s[:120] + "..."
	}
	return s
}

func sqlStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func sqlScalarOrNull(s sql.NullString) string {
	if !s.Valid {
		return "NULL"
	}
	return sqlStringLiteral(s.String)
}

var legacyNodeMigrations = []migrationStep{
	{
		version: 1,
		name:    "initial_node_schema",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				ddlNodeStateV1,
				ddlChannelSessionsV1,
				ddlBCNSessionsV1,
				ddlRuntimeSessionsV1,
				ddlRuntimeTurnsV1,
				ddlInboundMessagesV1,
				ddlInboundAttachmentsV1,
				ddlOutboundMessagesV1,
				ddlConsumerCursorsV1,
				ddlRuntimeEventsV1,
				`CREATE INDEX "idx_inbound_session_seq" ON "inbound_messages" ("session_id", "seq")`,
				`CREATE INDEX "idx_inbound_seq" ON "inbound_messages" ("seq")`,
				`CREATE INDEX "idx_inbound_channel_received" ON "inbound_messages" ("channel_session_id", "received_at_ms")`,
				`CREATE INDEX "idx_outbound_session_created" ON "outbound_messages" ("session_id", "created_at_ms")`,
				`CREATE INDEX "idx_outbound_state_created" ON "outbound_messages" ("state", "created_at_ms")`,
				`CREATE INDEX "idx_runtime_turns_session_state" ON "runtime_turns" ("session_id", "state", "started_at_ms")`,
				`CREATE INDEX "idx_runtime_events_session_seq" ON "runtime_events" ("bcn_session_id", "event_seq")`,
				`CREATE INDEX "idx_runtime_events_name_seq" ON "runtime_events" ("event_name", "event_seq")`,
				`CREATE INDEX "idx_runtime_events_created" ON "runtime_events" ("created_at_ms")`,
			)
		},
	},
	{
		version: 2,
		name:    "session_mapping_indexes",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`CREATE INDEX "idx_channel_sessions_provider_identity" ON "channel_sessions" ("channel", "provider_thread_id")`,
				`CREATE INDEX "idx_bcn_sessions_channel" ON "bcn_sessions" ("channel_session_id")`,
				`CREATE INDEX "idx_runtime_sessions_bcn" ON "runtime_sessions" ("bcn_session_id")`,
			)
		},
	},
	{
		version: 3,
		name:    "message_log_indexes",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`CREATE INDEX "idx_inbound_provider_identity" ON "inbound_messages" ("channel", "provider_message_id")`,
				`CREATE INDEX "idx_inbound_session_target_seq" ON "inbound_messages" ("session_id", "canonical_target", "seq")`,
			)
		},
	},
	{
		version: 4,
		name:    "runtime_attempt_facts",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				ddlRuntimeAttemptsV4,
				`INSERT INTO "runtime_attempts" ("turn_id", "session_id", "client_user_message_id", "started_at_ms")
				 SELECT "turn_id", "session_id", "client_user_message_id", "started_at_ms"
				 FROM "runtime_turns"
				 WHERE "client_user_message_id" IS NOT NULL`,
				`DROP INDEX IF EXISTS "idx_runtime_turns_session_state"`,
				`DROP TABLE "runtime_turns"`,
				`CREATE INDEX "idx_runtime_attempts_session_started" ON "runtime_attempts" ("session_id", "started_at_ms")`,
			)
		},
	},
	{
		version: 5,
		name:    "inbound_message_references",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := execAll(ctx, tx, `ALTER TABLE "inbound_messages" RENAME COLUMN "reply_to_provider_message_id" TO "reply_to_message_id"`); err != nil {
				return err
			}
			type refRow struct {
				seq     int64
				channel sql.NullString
				replyTo string
			}
			rows, err := tx.QueryContext(ctx, `SELECT "seq", "channel", "reply_to_message_id" FROM "inbound_messages" WHERE "reply_to_message_id" IS NOT NULL ORDER BY "seq" ASC`)
			if err != nil {
				return err
			}
			var items []refRow
			for rows.Next() {
				var r refRow
				if err := rows.Scan(&r.seq, &r.channel, &r.replyTo); err != nil {
					rows.Close()
					return err
				}
				items = append(items, r)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()

			for _, item := range items {
				var matched sql.NullString
				err := tx.QueryRowContext(ctx,
					`SELECT "message_id" FROM "inbound_messages" WHERE "channel" = ? AND "provider_message_id" = ? ORDER BY "seq" ASC LIMIT 1`,
					item.channel.String, item.replyTo,
				).Scan(&matched)
				if errors.Is(err, sql.ErrNoRows) {
					matched = sql.NullString{}
				} else if err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `UPDATE "inbound_messages" SET "reply_to_message_id" = ? WHERE "seq" = ?`, matched, item.seq); err != nil {
					return err
				}
			}
			return execAll(ctx, tx, `CREATE INDEX "idx_inbound_reply_to_message" ON "inbound_messages" ("reply_to_message_id")`)
		},
	},
	{
		version: 6,
		name:    "inbound_message_reference_integrity",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			type refRow struct {
				seq       int64
				sessionID sql.NullString
				replyTo   string
			}
			rows, err := tx.QueryContext(ctx, `SELECT "seq", "session_id", "reply_to_message_id" FROM "inbound_messages" WHERE "reply_to_message_id" IS NOT NULL ORDER BY "seq" ASC`)
			if err != nil {
				return err
			}
			var items []refRow
			for rows.Next() {
				var r refRow
				if err := rows.Scan(&r.seq, &r.sessionID, &r.replyTo); err != nil {
					rows.Close()
					return err
				}
				items = append(items, r)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()

			for _, item := range items {
				var dummy string
				err := tx.QueryRowContext(ctx,
					`SELECT "message_id" FROM "inbound_messages" WHERE "message_id" = ? AND "session_id" = ? AND "seq" < ? LIMIT 1`,
					item.replyTo, item.sessionID.String, item.seq,
				).Scan(&dummy)
				if errors.Is(err, sql.ErrNoRows) {
					if _, uerr := tx.ExecContext(ctx, `UPDATE "inbound_messages" SET "reply_to_message_id" = NULL WHERE "seq" = ?`, item.seq); uerr != nil {
						return uerr
					}
				} else if err != nil {
					return err
				}
			}
			return nil
		},
	},
	{
		version: 7,
		name:    "inbound_provider_identity",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`DROP INDEX IF EXISTS "idx_inbound_provider_identity"`,
				`CREATE UNIQUE INDEX "idx_inbound_provider_identity" ON "inbound_messages" ("channel", "provider_thread_id", "provider_message_id")`,
			)
		},
	},
	{
		version: 8,
		name:    "transient_stream_events",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			boundaries := map[string]bool{
				"item/started":                      true,
				"item/completed":                    true,
				"item/autoApprovalReview/started":   true,
				"item/autoApprovalReview/completed": true,
			}
			type evRow struct {
				seq      int64
				metaJSON sql.NullString
			}
			rows, err := tx.QueryContext(ctx, `SELECT "event_seq", "metadata_json" FROM "runtime_events" WHERE "event_name" = 'codex.turn.progress' ORDER BY "event_seq" ASC`)
			if err != nil {
				return err
			}
			var toDelete []int64
			for rows.Next() {
				var r evRow
				if err := rows.Scan(&r.seq, &r.metaJSON); err != nil {
					rows.Close()
					return err
				}
				if !r.metaJSON.Valid || r.metaJSON.String == "" {
					continue
				}
				var meta map[string]any
				if err := json.Unmarshal([]byte(r.metaJSON.String), &meta); err != nil {
					rows.Close()
					return fmt.Errorf("parse runtime_events metadata_json (event_seq=%d): %w", r.seq, err)
				}
				method, ok := meta["provider_method"].(string)
				if !ok {
					continue
				}
				if method == "turn/progress" || (strings.HasPrefix(strings.ToLower(method), "item/") && !boundaries[method]) {
					toDelete = append(toDelete, r.seq)
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()

			for _, seq := range toDelete {
				if _, err := tx.ExecContext(ctx, `DELETE FROM "runtime_events" WHERE "event_seq" = ?`, seq); err != nil {
					return err
				}
			}
			return nil
		},
	},
	{
		version: 9,
		name:    "remove_runtime_events",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			exists, err := tableExistsTx(ctx, tx, "schema_migrations")
			if err != nil {
				return err
			}
			if exists {
				hasCol, err := columnExistsTx(ctx, tx, "schema_migrations", "compaction_completed_at_ms")
				if err != nil {
					return err
				}
				if !hasCol {
					if err := execAll(ctx, tx, `ALTER TABLE "schema_migrations" ADD COLUMN "compaction_completed_at_ms" INTEGER`); err != nil {
						return err
					}
				}
			}
			return execAll(ctx, tx, `DROP TABLE "runtime_events"`)
		},
	},
	{
		version: 10,
		name:    "add_outbound_attachments",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx, `ALTER TABLE "outbound_messages" ADD COLUMN "attachments_json" TEXT NOT NULL DEFAULT '[]'`)
		},
	},
	{
		version: 11,
		name:    "remove_runtime_session_mapping",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`DROP INDEX IF EXISTS "idx_runtime_sessions_bcn"`,
				`DROP TABLE "runtime_sessions"`,
			)
		},
	},
	{
		version: 12,
		name:    "add_reminders",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				ddlRemindersV12,
				ddlReminderOccurrencesV12,
				`CREATE INDEX "idx_reminders_state_next" ON "reminders" ("state", "next_fire_at_ms", "reminder_id")`,
				`CREATE INDEX "idx_reminders_owner_state_updated" ON "reminders" ("owner_session_id", "state", "updated_at_ms", "reminder_id")`,
				`CREATE INDEX "idx_reminder_occurrences_owner_read_fired" ON "reminder_occurrences" ("owner_session_id", "read_at_ms", "fired_at_ms", "occurrence_id")`,
				`CREATE INDEX "idx_reminder_occurrences_reminder_number" ON "reminder_occurrences" ("reminder_id", "occurrence_no")`,
			)
		},
	},
	{
		version: 13,
		name:    "add_agent_ownership",
		apply:   applyAddAgentOwnership,
	},
	{
		version: 14,
		name:    "add_inbox_discovery_indexes",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`CREATE INDEX "idx_inbound_agent_session_seq" ON "inbound_messages" ("agent_id", "session_id", "seq" DESC)`,
				`CREATE INDEX "idx_inbound_agent_target_session" ON "inbound_messages" ("agent_id", "canonical_target", "session_id")`,
			)
		},
	},
	{
		version: 15,
		name:    "add_handoffs",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				ddlHandoffsV15,
				`CREATE INDEX "idx_handoffs_agent_target_read_seq" ON "handoffs" ("agent_id", "target_session_id", "read_at_ms", "seq")`,
			)
		},
	},
	{
		version: 16,
		name:    "remove_outbound_drafts",
		apply:   applyRemoveOutboundDrafts,
	},
	{
		version: 17,
		name:    "remove_agent_identity_triggers",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`DROP TRIGGER IF EXISTS "set_channel_sessions_agent_id"`,
				`DROP TRIGGER IF EXISTS "set_bcn_sessions_agent_id"`,
				`DROP TRIGGER IF EXISTS "set_inbound_messages_agent_id"`,
				`DROP TRIGGER IF EXISTS "set_outbound_messages_agent_identity"`,
				`DROP TRIGGER IF EXISTS "set_runtime_attempts_agent_id"`,
				`DROP TRIGGER IF EXISTS "set_reminders_agent_id"`,
				`DROP TRIGGER IF EXISTS "set_reminder_occurrences_agent_id"`,
			)
		},
	},
	{
		version: 18,
		name:    "unify_messages",
		apply:   applyUnifyMessages,
	},
	{
		version: 19,
		name:    "reminder_system_messages",
		apply:   applyReminderSystemMessages,
	},
	{
		version: 20,
		name:    "remove_freshness_persistence",
		apply:   applyRemoveFreshnessPersistence,
	},
	{
		version: 21,
		name:    "remove_handoffs",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`DROP INDEX IF EXISTS "idx_handoffs_agent_target_read_seq"`,
				`DROP TABLE "handoffs"`,
			)
		},
	},
	{
		version: 22,
		name:    "readable_targets",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`ALTER TABLE "channel_sessions" ADD COLUMN "target_display_name" TEXT`,
				`ALTER TABLE "channel_sessions" ADD COLUMN "target_handle" TEXT`,
				`ALTER TABLE "channel_sessions" ADD COLUMN "target_handle_key" TEXT`,
				`CREATE INDEX "idx_channel_sessions_target_handle" ON "channel_sessions" ("agent_id", "target_kind", "target_handle_key") WHERE "target_handle_key" IS NOT NULL`,
			)
		},
	},
	{
		version: 23,
		name:    "persist_sender_identity",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx, `ALTER TABLE "messages" ADD COLUMN "sender_id" TEXT`)
		},
	},
	{
		version: 24,
		name:    "persist_sender_display_name",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx, `ALTER TABLE "messages" ADD COLUMN "sender_display_name" TEXT`)
		},
	},
	{
		version: 25,
		name:    "rename_sessions_to_threads",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`DROP INDEX IF EXISTS "idx_bcn_sessions_channel"`,
				`DROP INDEX IF EXISTS "idx_messages_agent_session_target_seq"`,
				`DROP INDEX IF EXISTS "idx_reminders_owner_state_updated"`,
				`ALTER TABLE "bcn_sessions" RENAME TO "threads"`,
				`ALTER TABLE "messages" RENAME COLUMN "session_id" TO "thread_id"`,
				`ALTER TABLE "consumer_cursors" RENAME COLUMN "session_id" TO "thread_id"`,
				`ALTER TABLE "reminders" RENAME COLUMN "owner_session_id" TO "owner_thread_id"`,
				`CREATE INDEX "idx_threads_channel" ON "threads" ("agent_id", "channel_session_id")`,
				`CREATE INDEX "idx_messages_agent_thread_target_seq" ON "messages" ("agent_id", "thread_id", "target", "seq")`,
				`CREATE INDEX "idx_reminders_owner_state_updated" ON "reminders" ("agent_id", "owner_thread_id", "state", "updated_at_ms", "reminder_id")`,
			)
		},
	},
	{
		version: 26,
		name:    "remove_handoff_messages",
		apply:   applyRemoveHandoffMessages,
	},
	{
		version: 27,
		name:    "name_dms_by_the_peer_id",
		apply:   applyMergePeerDMs,
	},
	{
		version: 28,
		name:    "channel_session_identity",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx, `ALTER TABLE "channel_sessions" ADD COLUMN "channel_identity" TEXT`)
		},
	},
	{
		version: 29,
		name:    "backfill_channel_identity",
		apply:   applyBackfillChannelIdentity,
	},
	{
		version: 30,
		name:    "remove_command_id",
		apply:   applyRemoveCommandID,
	},
	{
		version: 31,
		name:    "channel_session_review",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				`ALTER TABLE "channel_sessions" ADD COLUMN "review" TEXT NOT NULL DEFAULT 'pending' CHECK ("review" IN ('pending', 'approved', 'denied'))`,
				`UPDATE "channel_sessions" SET "review" = 'approved'`,
				ddlSettingsV31,
			)
		},
	},
	{
		version: 32,
		name:    "message_search",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return execAll(ctx, tx,
				ddlMessageSearchTable,
				ddlMessageSearchInsert,
				ddlMessageSearchDelete,
				ddlMessageSearchUpdate,
				ddlMessageSearchRebuild,
				`CREATE INDEX "idx_messages_agent_search_time" ON "messages" ("agent_id", COALESCE("provider_time_ms", "received_at_ms", "created_at_ms"), "seq")`,
			)
		},
	},
}

func applyAddAgentOwnership(ctx context.Context, tx *sql.Tx) error {
	var owner sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT "workspace_id" FROM "node_state" WHERE "singleton_key" = 1 LIMIT 1`).Scan(&owner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	ownedTables := []string{
		"channel_sessions",
		"bcn_sessions",
		"inbound_messages",
		"outbound_messages",
		"runtime_attempts",
		"reminders",
		"reminder_occurrences",
	}
	if !owner.Valid || owner.String == "" {
		owner = sql.NullString{}
		for _, tbl := range ownedTables {
			var one int
			err := tx.QueryRowContext(ctx, `SELECT 1 FROM "`+tbl+`" LIMIT 1`).Scan(&one)
			if err == nil {
				return errors.New("existing Node data requires a workspace identity before adding agent ownership")
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
	}

	if err := execAll(ctx, tx,
		`ALTER TABLE "channel_sessions" ADD COLUMN "agent_id" TEXT`,
		`ALTER TABLE "bcn_sessions" ADD COLUMN "agent_id" TEXT`,
		`ALTER TABLE "inbound_messages" ADD COLUMN "agent_id" TEXT`,
		`ALTER TABLE "outbound_messages" ADD COLUMN "agent_id" TEXT`,
		`ALTER TABLE "outbound_messages" ADD COLUMN "agent_name" TEXT`,
		`ALTER TABLE "runtime_attempts" ADD COLUMN "agent_id" TEXT`,
		`ALTER TABLE "reminders" ADD COLUMN "agent_id" TEXT`,
		`ALTER TABLE "reminder_occurrences" ADD COLUMN "agent_id" TEXT`,
	); err != nil {
		return err
	}

	for _, tbl := range ownedTables {
		if tbl == "outbound_messages" {
			if _, err := tx.ExecContext(ctx, `UPDATE "outbound_messages" SET "agent_id" = ?, "agent_name" = 'default'`, owner); err != nil {
				return err
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, `UPDATE "`+tbl+`" SET "agent_id" = ?`, owner); err != nil {
			return err
		}
	}

	ownerLit := sqlScalarOrNull(owner)
	return execAll(ctx, tx,
		`DROP INDEX IF EXISTS "idx_channel_sessions_provider_identity"`,
		`CREATE INDEX "idx_channel_sessions_provider_identity" ON "channel_sessions" ("agent_id", "channel", "provider_thread_id")`,
		`DROP INDEX IF EXISTS "idx_bcn_sessions_channel"`,
		`CREATE INDEX "idx_bcn_sessions_channel" ON "bcn_sessions" ("agent_id", "channel_session_id")`,
		`DROP INDEX IF EXISTS "idx_inbound_provider_identity"`,
		`CREATE UNIQUE INDEX "idx_inbound_provider_identity" ON "inbound_messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id")`,
		`DROP INDEX IF EXISTS "idx_runtime_attempts_session_started"`,
		`CREATE INDEX "idx_runtime_attempts_session_started" ON "runtime_attempts" ("agent_id", "session_id", "started_at_ms")`,
		`DROP INDEX IF EXISTS "idx_reminders_owner_state_updated"`,
		`CREATE INDEX "idx_reminders_owner_state_updated" ON "reminders" ("agent_id", "owner_session_id", "state", "updated_at_ms", "reminder_id")`,
		`DROP INDEX IF EXISTS "idx_reminder_occurrences_owner_read_fired"`,
		`CREATE INDEX "idx_reminder_occurrences_owner_read_fired" ON "reminder_occurrences" ("agent_id", "owner_session_id", "read_at_ms", "fired_at_ms", "occurrence_id")`,
		`CREATE TRIGGER "set_channel_sessions_agent_id" AFTER INSERT ON "channel_sessions" WHEN new."agent_id" IS NULL BEGIN UPDATE "channel_sessions" SET "agent_id" = `+ownerLit+` WHERE "id" = new."id"; END`,
		`CREATE TRIGGER "set_bcn_sessions_agent_id" AFTER INSERT ON "bcn_sessions" WHEN new."agent_id" IS NULL BEGIN UPDATE "bcn_sessions" SET "agent_id" = `+ownerLit+` WHERE "id" = new."id"; END`,
		`CREATE TRIGGER "set_inbound_messages_agent_id" AFTER INSERT ON "inbound_messages" WHEN new."agent_id" IS NULL BEGIN UPDATE "inbound_messages" SET "agent_id" = `+ownerLit+` WHERE "message_id" = new."message_id"; END`,
		`CREATE TRIGGER "set_outbound_messages_agent_identity" AFTER INSERT ON "outbound_messages" WHEN new."agent_id" IS NULL OR new."agent_name" IS NULL BEGIN UPDATE "outbound_messages" SET "agent_id" = COALESCE(new."agent_id", `+ownerLit+`), "agent_name" = COALESCE(new."agent_name", 'default') WHERE "outbound_message_id" = new."outbound_message_id"; END`,
		`CREATE TRIGGER "set_runtime_attempts_agent_id" AFTER INSERT ON "runtime_attempts" WHEN new."agent_id" IS NULL BEGIN UPDATE "runtime_attempts" SET "agent_id" = `+ownerLit+` WHERE "turn_id" = new."turn_id"; END`,
		`CREATE TRIGGER "set_reminders_agent_id" AFTER INSERT ON "reminders" WHEN new."agent_id" IS NULL BEGIN UPDATE "reminders" SET "agent_id" = `+ownerLit+` WHERE "reminder_id" = new."reminder_id"; END`,
		`CREATE TRIGGER "set_reminder_occurrences_agent_id" AFTER INSERT ON "reminder_occurrences" WHEN new."agent_id" IS NULL BEGIN UPDATE "reminder_occurrences" SET "agent_id" = `+ownerLit+` WHERE "occurrence_id" = new."occurrence_id"; END`,
		`DROP TABLE "node_state"`,
	)
}

func applyRemoveOutboundDrafts(ctx context.Context, tx *sql.Tx) error {
	var owner sql.NullString
	for _, tbl := range []string{
		"channel_sessions",
		"bcn_sessions",
		"inbound_messages",
		"outbound_messages",
		"runtime_attempts",
		"reminders",
		"reminder_occurrences",
	} {
		err := tx.QueryRowContext(ctx, `SELECT "agent_id" FROM "`+tbl+`" WHERE "agent_id" IS NOT NULL LIMIT 1`).Scan(&owner)
		if err == nil && owner.Valid {
			break
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	ownerLit := sqlScalarOrNull(owner)
	return execAll(ctx, tx,
		`DROP TRIGGER IF EXISTS "set_outbound_messages_agent_identity"`,
		`DROP INDEX IF EXISTS "idx_outbound_session_created"`,
		`DROP INDEX IF EXISTS "idx_outbound_state_created"`,
		ddlOutboundProviderAttemptsV16,
		`INSERT INTO "_outbound_messages_provider_attempts" (
			"outbound_message_id", "command_id", "session_id", "channel_session_id",
			"target", "reply_to_message_id", "body", "state",
			"snapshot_seq", "current_inbound_seq", "provider_message_id", "provider_receipt_ref",
			"created_at_ms", "provider_attempted_at_ms", "completed_at_ms",
			"error_kind", "error_message", "metadata_json", "attachments_json",
			"agent_id", "agent_name"
		)
		SELECT
			"outbound_message_id", "command_id", "session_id", "channel_session_id",
			"target", "reply_to_message_id", "body", "state",
			"snapshot_seq", "current_inbound_seq", "provider_message_id", "provider_receipt_ref",
			"created_at_ms", "provider_attempted_at_ms", "completed_at_ms",
			"error_kind", "error_message", "metadata_json", "attachments_json",
			"agent_id", "agent_name"
		FROM "outbound_messages"
		WHERE "state" IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')`,
		`DROP TABLE "outbound_messages"`,
		`ALTER TABLE "_outbound_messages_provider_attempts" RENAME TO "outbound_messages"`,
		`CREATE INDEX "idx_outbound_session_created" ON "outbound_messages" ("session_id", "created_at_ms")`,
		`CREATE INDEX "idx_outbound_state_created" ON "outbound_messages" ("state", "created_at_ms")`,
		`CREATE TRIGGER "set_outbound_messages_agent_identity" AFTER INSERT ON "outbound_messages" WHEN new."agent_id" IS NULL OR new."agent_name" IS NULL BEGIN UPDATE "outbound_messages" SET "agent_id" = COALESCE(new."agent_id", `+ownerLit+`), "agent_name" = COALESCE(new."agent_name", 'default') WHERE "outbound_message_id" = new."outbound_message_id"; END`,
	)
}

func applyUnifyMessages(ctx context.Context, tx *sql.Tx) error {
	if err := execAll(ctx, tx,
		`CREATE TEMP TABLE "_message_events_v18" (
			"message_id" TEXT PRIMARY KEY,
			"direction" TEXT NOT NULL,
			"inbound_seq" INTEGER,
			"event_time_ms" INTEGER
		)`,
		`CREATE TEMP TABLE "_message_order_v18" (
			"message_id" TEXT PRIMARY KEY,
			"direction" TEXT NOT NULL,
			"inbound_seq" INTEGER,
			"seq" INTEGER NOT NULL UNIQUE
		)`,
		`INSERT INTO "_message_events_v18" ("message_id", "direction", "inbound_seq", "event_time_ms")
		 SELECT "message_id", 'inbound', "seq", COALESCE("provider_time_ms", "received_at_ms") FROM "inbound_messages"`,
		`INSERT INTO "_message_events_v18" ("message_id", "direction", "inbound_seq", "event_time_ms")
		 SELECT "outbound_message_id", 'outbound', NULL, "created_at_ms" FROM "outbound_messages"`,
		`INSERT INTO "_message_order_v18" ("message_id", "direction", "inbound_seq", "seq")
		 SELECT "message_id", "direction", "inbound_seq",
		        ROW_NUMBER() OVER (ORDER BY "event_time_ms" ASC NULLS FIRST, "message_id" ASC)
		 FROM "_message_events_v18"`,
		`DROP TABLE "_message_events_v18"`,
		`CREATE UNIQUE INDEX "_idx_message_order_id_v18" ON "_message_order_v18" ("message_id")`,
		`CREATE UNIQUE INDEX "_idx_message_order_inbound_seq_v18" ON "_message_order_v18" ("inbound_seq") WHERE "direction" = 'inbound'`,
	); err != nil {
		return err
	}

	// Remap consumer_cursors and outbound_messages sequence columns to unified seq.
	remapTargets := []struct {
		table string
		key   string
		cols  [2]string
	}{
		{"consumer_cursors", "session_id", [2]string{"delivered_through_seq", "inbox_snapshot_seq"}},
		{"outbound_messages", "outbound_message_id", [2]string{"snapshot_seq", "current_inbound_seq"}},
	}
	for _, target := range remapTargets {
		type remapRow struct {
			id string
			v0 sql.NullInt64
			v1 sql.NullInt64
		}
		rows, err := tx.QueryContext(ctx,
			fmt.Sprintf(`SELECT "%s", "%s", "%s" FROM "%s" ORDER BY "%s" ASC`,
				target.key, target.cols[0], target.cols[1], target.table, target.key))
		if err != nil {
			return err
		}
		var list []remapRow
		for rows.Next() {
			var r remapRow
			if err := rows.Scan(&r.id, &r.v0, &r.v1); err != nil {
				rows.Close()
				return err
			}
			list = append(list, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		for _, r := range list {
			vals := [2]sql.NullInt64{r.v0, r.v1}
			changed := false
			for i, v := range vals {
				if !v.Valid || v.Int64 == 0 {
					continue
				}
				var mapped int64
				err := tx.QueryRowContext(ctx,
					`SELECT "seq" FROM "_message_order_v18" WHERE "direction" = 'inbound' AND "inbound_seq" = ? LIMIT 1`,
					v.Int64,
				).Scan(&mapped)
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("%s.%s references an absent inbound sequence %d", target.table, target.cols[i], v.Int64)
				}
				if err != nil {
					return err
				}
				reconciled := mapped
				if target.table == "consumer_cursors" {
					// Timestamp-based re-ordering can invert arrival seqs; keep the watermark
					// at or below the earliest newly ordered unread message so no unread inbound
					// message is silently marked delivered.
					var maxRead, minUnread sql.NullInt64
					if err := tx.QueryRowContext(ctx, `
						SELECT
							MAX(CASE WHEN inbound."seq" <= ? THEN mo."seq" END),
							MIN(CASE WHEN inbound."seq" > ? THEN mo."seq" END)
						FROM "inbound_messages" AS inbound
						JOIN "_message_order_v18" AS mo
						  ON mo."direction" = 'inbound' AND mo."message_id" = inbound."message_id"
						WHERE inbound."session_id" = ?`,
						v.Int64, v.Int64, r.id,
					).Scan(&maxRead, &minUnread); err != nil {
						return err
					}
					if maxRead.Valid {
						reconciled = maxRead.Int64
					}
					if minUnread.Valid && minUnread.Int64-1 < reconciled {
						reconciled = minUnread.Int64 - 1
					}
				}
				vals[i] = sql.NullInt64{Int64: reconciled, Valid: true}
				changed = true
			}
			if changed {
				if _, err := tx.ExecContext(ctx,
					fmt.Sprintf(`UPDATE "%s" SET "%s" = ?, "%s" = ? WHERE "%s" = ?`,
						target.table, target.cols[0], target.cols[1], target.key),
					vals[0], vals[1], r.id,
				); err != nil {
					return err
				}
			}
		}
	}

	if err := execAll(ctx, tx,
		ddlMessagesV18,
		`INSERT INTO "_messages_v18" (
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "metadata_json"
		)
		SELECT
			inbound."message_id", message_order."seq", 'inbound', inbound."agent_id", inbound."session_id", inbound."channel_session_id",
			inbound."channel", inbound."provider_thread_id", inbound."provider_message_id", inbound."provider_time_ms",
			inbound."received_at_ms", inbound."sender", inbound."message_type", inbound."canonical_target", inbound."target_kind",
			inbound."reply_to_message_id", inbound."body", inbound."mentions_agent", inbound."notifies_runtime",
			inbound."provider_payload_ref", inbound."metadata_json"
		FROM "inbound_messages" AS inbound
		JOIN "_message_order_v18" AS message_order
		  ON message_order."direction" = 'inbound' AND message_order."message_id" = inbound."message_id"`,
		`INSERT INTO "_messages_v18" (
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "sender", "message_type",
			"target", "target_kind", "reply_to_message_id", "body", "command_id", "delivery_state",
			"snapshot_seq", "current_inbound_seq", "provider_receipt_ref", "created_at_ms",
			"provider_attempted_at_ms", "completed_at_ms", "error_kind", "error_message",
			"metadata_json", "attachments_json"
		)
		SELECT
			outbound."outbound_message_id", message_order."seq", 'outbound', outbound."agent_id", outbound."session_id", outbound."channel_session_id",
			channel_session."channel", channel_session."provider_thread_id", outbound."provider_message_id", outbound."agent_name", 'text',
			outbound."target", channel_session."target_kind", outbound."reply_to_message_id", outbound."body", outbound."command_id", outbound."state",
			outbound."snapshot_seq", outbound."current_inbound_seq", outbound."provider_receipt_ref", outbound."created_at_ms",
			outbound."provider_attempted_at_ms", outbound."completed_at_ms", outbound."error_kind", outbound."error_message",
			outbound."metadata_json", outbound."attachments_json"
		FROM "outbound_messages" AS outbound
		JOIN "_message_order_v18" AS message_order
		  ON message_order."direction" = 'outbound' AND message_order."message_id" = outbound."outbound_message_id"
		JOIN "channel_sessions" AS channel_session
		  ON channel_session."agent_id" = outbound."agent_id" AND channel_session."id" = outbound."channel_session_id"`,
	); err != nil {
		return err
	}

	var unifiedCount, inboundCount, outboundCount int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM "_messages_v18"`).Scan(&unifiedCount); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM "inbound_messages"`).Scan(&inboundCount); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM "outbound_messages"`).Scan(&outboundCount); err != nil {
		return err
	}
	if unifiedCount != inboundCount+outboundCount {
		return errors.New("message unification would lose historical messages")
	}

	var orphan string
	err := tx.QueryRowContext(ctx, `
		SELECT attachment."message_id"
		FROM "inbound_attachments" AS attachment
		LEFT JOIN "_messages_v18" AS message
		  ON message."message_id" = attachment."message_id" AND message."direction" = 'inbound'
		WHERE message."message_id" IS NULL
		LIMIT 1`,
	).Scan(&orphan)
	if err == nil {
		return errors.New("message unification found an attachment without its inbound message")
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	return execAll(ctx, tx,
		`DROP TABLE "inbound_messages"`,
		`DROP TABLE "outbound_messages"`,
		`ALTER TABLE "_messages_v18" RENAME TO "messages"`,
		`CREATE INDEX "idx_messages_agent_session_target_seq" ON "messages" ("agent_id", "session_id", "target", "seq")`,
		`CREATE INDEX "idx_messages_agent_direction_seq" ON "messages" ("agent_id", "direction", "seq")`,
		`CREATE UNIQUE INDEX "idx_messages_inbound_provider_identity" ON "messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id") WHERE "direction" = 'inbound'`,
		`CREATE UNIQUE INDEX "idx_messages_outbound_command" ON "messages" ("agent_id", "command_id") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_outbound_state_created" ON "messages" ("agent_id", "delivery_state", "created_at_ms") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_reply_to_message" ON "messages" ("reply_to_message_id")`,
		`DROP TABLE "_message_order_v18"`,
	)
}

func applyReminderSystemMessages(ctx context.Context, tx *sql.Tx) error {
	if err := execAll(ctx, tx,
		`DROP INDEX IF EXISTS "idx_messages_agent_session_target_seq"`,
		`DROP INDEX IF EXISTS "idx_messages_agent_direction_seq"`,
		`DROP INDEX IF EXISTS "idx_messages_inbound_provider_identity"`,
		`DROP INDEX IF EXISTS "idx_messages_outbound_command"`,
		`DROP INDEX IF EXISTS "idx_messages_outbound_state_created"`,
		`DROP INDEX IF EXISTS "idx_messages_reply_to_message"`,
		`ALTER TABLE "messages" RENAME TO "_messages_v19"`,
		ddlMessagesV19,
		`INSERT INTO "messages" (
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "command_id", "delivery_state", "snapshot_seq",
			"current_inbound_seq", "provider_receipt_ref", "created_at_ms",
			"provider_attempted_at_ms", "completed_at_ms", "error_kind", "error_message",
			"metadata_json", "attachments_json"
		)
		SELECT
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "command_id", "delivery_state", "snapshot_seq",
			"current_inbound_seq", "provider_receipt_ref", "created_at_ms",
			"provider_attempted_at_ms", "completed_at_ms", "error_kind", "error_message",
			"metadata_json", "attachments_json"
		FROM "_messages_v19" ORDER BY "seq" ASC`,
		`DROP TABLE "_messages_v19"`,
		`CREATE INDEX "idx_messages_agent_session_target_seq" ON "messages" ("agent_id", "session_id", "target", "seq")`,
		`CREATE INDEX "idx_messages_agent_direction_seq" ON "messages" ("agent_id", "direction", "seq")`,
		`CREATE UNIQUE INDEX "idx_messages_inbound_provider_identity" ON "messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id") WHERE "direction" = 'inbound'`,
		`CREATE UNIQUE INDEX "idx_messages_outbound_command" ON "messages" ("agent_id", "command_id") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_outbound_state_created" ON "messages" ("agent_id", "delivery_state", "created_at_ms") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_reply_to_message" ON "messages" ("reply_to_message_id")`,
	); err != nil {
		return err
	}

	var seq int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX("seq"), 0) FROM "messages"`).Scan(&seq); err != nil {
		return err
	}

	type occRow struct {
		occurrenceID     string
		agentID          string
		ownerSessionID   string
		reminderID       string
		firedAtMS        int64
		nextFireAtMS     sql.NullInt64
		title            string
		repeatRule       sql.NullString
		channelSessionID string
		channel          string
		providerThreadID string
		target           string
		targetKind       string
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT
			occurrence."occurrence_id", occurrence."agent_id", occurrence."owner_session_id",
			occurrence."reminder_id", occurrence."fired_at_ms", occurrence."next_fire_at_ms",
			reminder."title", reminder."repeat_rule",
			anchor."channel_session_id", anchor."channel", anchor."provider_thread_id",
			anchor."target", anchor."target_kind"
		FROM "reminder_occurrences" AS occurrence
		JOIN "reminders" AS reminder
		  ON reminder."agent_id" = occurrence."agent_id"
		 AND reminder."reminder_id" = occurrence."reminder_id"
		 AND reminder."owner_session_id" = occurrence."owner_session_id"
		JOIN "messages" AS anchor
		  ON anchor."agent_id" = occurrence."agent_id"
		 AND anchor."session_id" = occurrence."owner_session_id"
		 AND anchor."message_id" = occurrence."anchor_message_id"
		 AND anchor."direction" = 'inbound'
		WHERE occurrence."read_at_ms" IS NULL
		ORDER BY occurrence."fired_at_ms" ASC, occurrence."occurrence_id" ASC`)
	if err != nil {
		return err
	}
	var list []occRow
	for rows.Next() {
		var r occRow
		if err := rows.Scan(
			&r.occurrenceID, &r.agentID, &r.ownerSessionID,
			&r.reminderID, &r.firedAtMS, &r.nextFireAtMS,
			&r.title, &r.repeatRule,
			&r.channelSessionID, &r.channel, &r.providerThreadID,
			&r.target, &r.targetKind,
		); err != nil {
			rows.Close()
			return err
		}
		list = append(list, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, r := range list {
		seq++
		shortID := r.reminderID
		if len(shortID) > 8 {
			shortID = shortID[:8]
		}
		titleJSON, err := jsonStringNoEscape(r.title)
		if err != nil {
			return err
		}
		body := fmt.Sprintf("🔔 Reminder #%s ", shortID)
		if !r.nextFireAtMS.Valid {
			body += fmt.Sprintf("(one-time) — %s — %s", r.target, titleJSON)
		} else {
			nextFire := time.UnixMilli(r.nextFireAtMS.Int64).UTC().Format("2006-01-02T15:04:05.000Z")
			body += fmt.Sprintf("(recurring · %s) — %s — %s\nNext iteration: %s", r.repeatRule.String, r.target, titleJSON, nextFire)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO "messages" (
				"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
				"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
				"received_at_ms", "sender", "message_type", "target", "target_kind",
				"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
				"provider_payload_ref", "metadata_json"
			) VALUES (?, ?, 'inbound', ?, ?, ?, ?, ?, NULL, NULL, ?, 'system', 'text', ?, ?, NULL, ?, 0, 1, NULL, '{"sender_kind":"system","system_message_kind":"reminder"}')`,
			r.occurrenceID, seq, r.agentID, r.ownerSessionID, r.channelSessionID,
			r.channel, r.providerThreadID, r.firedAtMS, r.target, r.targetKind, body,
		); err != nil {
			return err
		}
	}

	return execAll(ctx, tx,
		`DROP INDEX IF EXISTS "idx_reminder_occurrences_owner_read_fired"`,
		`DROP INDEX IF EXISTS "idx_reminder_occurrences_reminder_number"`,
		`DROP TABLE "reminder_occurrences"`,
	)
}

func jsonStringNoEscape(s string) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func applyRemoveFreshnessPersistence(ctx context.Context, tx *sql.Tx) error {
	return execAll(ctx, tx,
		`DROP INDEX IF EXISTS "idx_messages_agent_session_target_seq"`,
		`DROP INDEX IF EXISTS "idx_messages_agent_direction_seq"`,
		`DROP INDEX IF EXISTS "idx_messages_inbound_provider_identity"`,
		`DROP INDEX IF EXISTS "idx_messages_outbound_command"`,
		`DROP INDEX IF EXISTS "idx_messages_outbound_state_created"`,
		`DROP INDEX IF EXISTS "idx_messages_reply_to_message"`,
		`ALTER TABLE "messages" RENAME TO "_messages_v20"`,
		ddlMessagesV20,
		`INSERT INTO "messages" (
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "command_id", "delivery_state", "provider_receipt_ref",
			"created_at_ms", "provider_attempted_at_ms", "completed_at_ms",
			"error_kind", "error_message", "metadata_json", "attachments_json"
		)
		SELECT
			"message_id", "seq", "direction", "agent_id", "session_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "command_id", "delivery_state", "provider_receipt_ref",
			"created_at_ms", "provider_attempted_at_ms", "completed_at_ms",
			"error_kind", "error_message", "metadata_json", "attachments_json"
		FROM "_messages_v20" ORDER BY "seq" ASC`,
		`DROP TABLE "_messages_v20"`,
		`CREATE INDEX "idx_messages_agent_session_target_seq" ON "messages" ("agent_id", "session_id", "target", "seq")`,
		`CREATE INDEX "idx_messages_agent_direction_seq" ON "messages" ("agent_id", "direction", "seq")`,
		`CREATE UNIQUE INDEX "idx_messages_inbound_provider_identity" ON "messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id") WHERE "direction" = 'inbound'`,
		`CREATE UNIQUE INDEX "idx_messages_outbound_command" ON "messages" ("agent_id", "command_id") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_outbound_state_created" ON "messages" ("agent_id", "delivery_state", "created_at_ms") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_reply_to_message" ON "messages" ("reply_to_message_id")`,
		`ALTER TABLE "consumer_cursors" RENAME TO "_consumer_cursors_v20"`,
		ddlConsumerCursorsV20,
		`INSERT INTO "consumer_cursors" ("session_id", "delivered_through_seq", "last_check_at_ms", "last_read_at_ms", "updated_at_ms")
		 SELECT "session_id", "delivered_through_seq", "last_check_at_ms", "last_read_at_ms", "updated_at_ms" FROM "_consumer_cursors_v20"`,
		`DROP TABLE "_consumer_cursors_v20"`,
	)
}

func applyRemoveHandoffMessages(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT "message_id", "metadata_json" FROM "messages" WHERE "metadata_json" IS NOT NULL ORDER BY "message_id" ASC`)
	if err != nil {
		return err
	}
	var handoffIDs []string
	for rows.Next() {
		var id, metaStr string
		if err := rows.Scan(&id, &metaStr); err != nil {
			rows.Close()
			return err
		}
		var meta map[string]any
		if err := json.Unmarshal([]byte(metaStr), &meta); err != nil {
			continue
		}
		if kind, _ := meta["system_message_kind"].(string); kind == "handoff" {
			handoffIDs = append(handoffIDs, id)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, id := range handoffIDs {
		if _, err := tx.ExecContext(ctx, `UPDATE "messages" SET "reply_to_message_id" = NULL WHERE "reply_to_message_id" = ?`, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM "reminders" WHERE "anchor_message_id" = ?`, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM "messages" WHERE "message_id" = ?`, id); err != nil {
			return err
		}
	}

	type cursorRow struct {
		threadID  string
		delivered int64
	}
	cRows, err := tx.QueryContext(ctx, `SELECT "thread_id", "delivered_through_seq" FROM "consumer_cursors" ORDER BY "thread_id" ASC`)
	if err != nil {
		return err
	}
	var cursors []cursorRow
	for cRows.Next() {
		var c cursorRow
		if err := cRows.Scan(&c.threadID, &c.delivered); err != nil {
			cRows.Close()
			return err
		}
		cursors = append(cursors, c)
	}
	if err := cRows.Err(); err != nil {
		cRows.Close()
		return err
	}
	cRows.Close()

	for _, c := range cursors {
		var maxSeq int64
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX("seq"), 0) FROM "messages" WHERE "thread_id" = ? AND "direction" = 'inbound'`, c.threadID).Scan(&maxSeq); err != nil {
			return err
		}
		if c.delivered > maxSeq {
			if _, err := tx.ExecContext(ctx, `UPDATE "consumer_cursors" SET "delivered_through_seq" = ? WHERE "thread_id" = ?`, maxSeq, c.threadID); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyMergePeerDMs(ctx context.Context, tx *sql.Tx) error {
	type dmSession struct {
		id               string
		agentID          sql.NullString
		channel          sql.NullString
		providerThreadID string
		targetHandle     string
		targetHandleKey  sql.NullString
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT "id", "agent_id", "channel", "provider_thread_id", "target_handle", "target_handle_key"
		FROM "channel_sessions"
		WHERE "target_kind" = 'dm' AND "target_handle" IS NOT NULL AND "provider_thread_id" IS NOT NULL
		ORDER BY "id" ASC`)
	if err != nil {
		return err
	}
	var candidates []dmSession
	for rows.Next() {
		var s dmSession
		if err := rows.Scan(&s.id, &s.agentID, &s.channel, &s.providerThreadID, &s.targetHandle, &s.targetHandleKey); err != nil {
			rows.Close()
			return err
		}
		candidates = append(candidates, s)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	type dmMerge struct {
		openedID       string
		peerID         string
		openedThreadID string
		peerThreadID   string
	}
	type dmRename struct {
		id               string
		providerThreadID string
	}
	var merges []dmMerge
	var renames []dmRename

	for _, opened := range candidates {
		if !opened.targetHandleKey.Valid {
			continue
		}
		marker := ":@" + opened.targetHandle + ":"
		if !strings.Contains(opened.providerThreadID, marker) {
			continue
		}
		var senderID string
		err := tx.QueryRowContext(ctx, `
			SELECT "sender_id" FROM "messages"
			WHERE "agent_id" = ? AND "channel" = ? AND "direction" = 'inbound'
			  AND "sender_id" IS NOT NULL AND LOWER("sender") = ?
			ORDER BY "seq" DESC LIMIT 1`,
			opened.agentID.String, opened.channel.String, opened.targetHandleKey.String,
		).Scan(&senderID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		canonicalPT := strings.ReplaceAll(opened.providerThreadID, marker, ":"+senderID+":")

		var peerID string
		peerErr := tx.QueryRowContext(ctx, `
			SELECT "id" FROM "channel_sessions"
			WHERE "agent_id" = ? AND "channel" = ? AND "provider_thread_id" = ?
			LIMIT 1`,
			opened.agentID.String, opened.channel.String, canonicalPT,
		).Scan(&peerID)
		if peerErr != nil && !errors.Is(peerErr, sql.ErrNoRows) {
			return peerErr
		}
		var openedThreadID string
		otErr := tx.QueryRowContext(ctx, `
			SELECT "id" FROM "threads"
			WHERE "agent_id" = ? AND "channel_session_id" = ?
			LIMIT 1`,
			opened.agentID.String, opened.id,
		).Scan(&openedThreadID)
		if otErr != nil && !errors.Is(otErr, sql.ErrNoRows) {
			return otErr
		}
		var peerThreadID string
		ptErr := sql.ErrNoRows
		if peerErr == nil {
			ptErr = tx.QueryRowContext(ctx, `
				SELECT "id" FROM "threads"
				WHERE "agent_id" = ? AND "channel_session_id" = ?
				LIMIT 1`,
				opened.agentID.String, peerID,
			).Scan(&peerThreadID)
			if ptErr != nil && !errors.Is(ptErr, sql.ErrNoRows) {
				return ptErr
			}
		}

		if peerErr == nil && otErr == nil && ptErr == nil {
			merges = append(merges, dmMerge{
				openedID:       opened.id,
				peerID:         peerID,
				openedThreadID: openedThreadID,
				peerThreadID:   peerThreadID,
			})
		} else {
			renames = append(renames, dmRename{id: opened.id, providerThreadID: canonicalPT})
		}
	}

	groups := map[string][]string{}
	var peerOrder []string
	for _, m := range merges {
		if _, ok := groups[m.peerThreadID]; !ok {
			peerOrder = append(peerOrder, m.peerThreadID)
		}
		groups[m.peerThreadID] = append(groups[m.peerThreadID], m.openedThreadID)
	}
	for _, peerThread := range peerOrder {
		allThreads := make([]string, 0, 1+len(groups[peerThread]))
		allThreads = append(allThreads, peerThread)
		allThreads = append(allThreads, groups[peerThread]...)

		placeholders := make([]string, len(allThreads))
		args := make([]any, len(allThreads))
		for i, tid := range allThreads {
			placeholders[i] = "?"
			args[i] = tid
		}
		inClause := strings.Join(placeholders, ", ")

		cRows, err := tx.QueryContext(ctx,
			`SELECT "thread_id", "delivered_through_seq" FROM "consumer_cursors" WHERE "thread_id" IN (`+inClause+`)`,
			args...)
		if err != nil {
			return err
		}
		hasPeerCursor := false
		var maxDelivered int64
		first := true
		for cRows.Next() {
			var tid string
			var deliv int64
			if err := cRows.Scan(&tid, &deliv); err != nil {
				cRows.Close()
				return err
			}
			if tid == peerThread {
				hasPeerCursor = true
			}
			if first || deliv > maxDelivered {
				maxDelivered = deliv
				first = false
			}
		}
		if err := cRows.Err(); err != nil {
			cRows.Close()
			return err
		}
		cRows.Close()
		if !hasPeerCursor {
			continue
		}
		var waitingMin sql.NullInt64
		if err := tx.QueryRowContext(ctx, `
			SELECT MIN(waiting."seq")
			FROM "messages" AS waiting
			LEFT JOIN "consumer_cursors" AS reading ON reading."thread_id" = waiting."thread_id"
			WHERE waiting."thread_id" IN (`+inClause+`)
			  AND waiting."direction" = 'inbound'
			  AND waiting."seq" > COALESCE(reading."delivered_through_seq", 0)`,
			args...,
		).Scan(&waitingMin); err != nil {
			return err
		}
		delivered := maxDelivered
		if waitingMin.Valid {
			delivered = waitingMin.Int64 - 1
		}
		if _, err := tx.ExecContext(ctx, `UPDATE "consumer_cursors" SET "delivered_through_seq" = ? WHERE "thread_id" = ?`, delivered, peerThread); err != nil {
			return err
		}
	}

	for _, m := range merges {
		if _, err := tx.ExecContext(ctx, `DELETE FROM "consumer_cursors" WHERE "thread_id" = ?`, m.openedThreadID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE "reminders" SET "owner_thread_id" = ? WHERE "owner_thread_id" = ?`, m.peerThreadID, m.openedThreadID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE "messages" SET "thread_id" = ?, "target" = ?, "channel_session_id" = ? WHERE "channel_session_id" = ?`,
			m.peerThreadID, "dm:"+m.peerID, m.peerID, m.openedID,
		); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM "threads" WHERE "id" = ?`, m.openedThreadID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM "channel_sessions" WHERE "id" = ?`, m.openedID); err != nil {
			return err
		}
	}
	for _, r := range renames {
		if _, err := tx.ExecContext(ctx, `UPDATE "channel_sessions" SET "provider_thread_id" = ? WHERE "id" = ?`, r.providerThreadID, r.id); err != nil {
			return err
		}
	}
	return nil
}

func applyBackfillChannelIdentity(ctx context.Context, tx *sql.Tx) error {
	type row struct {
		id               string
		channel          sql.NullString
		providerThreadID string
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT "id", "channel", "provider_thread_id"
		FROM "channel_sessions"
		WHERE "channel_identity" IS NULL AND "provider_thread_id" IS NOT NULL
		ORDER BY "id" ASC`)
	if err != nil {
		return err
	}
	var list []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.channel, &r.providerThreadID); err != nil {
			rows.Close()
			return err
		}
		list = append(list, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, r := range list {
		lower := strings.ToLower(r.providerThreadID)
		if (r.channel.String == "telegram" && strings.HasPrefix(lower, "telegram:")) ||
			(r.channel.String == "lark" && strings.HasPrefix(lower, "lark:bot:")) {
			identity, _, ok := strings.Cut(r.providerThreadID[9:], ":")
			if ok && identity != "" {
				if _, err := tx.ExecContext(ctx, `UPDATE "channel_sessions" SET "channel_identity" = ? WHERE "id" = ?`, identity, r.id); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func applyRemoveCommandID(ctx context.Context, tx *sql.Tx) error {
	return execAll(ctx, tx,
		`DROP INDEX IF EXISTS "idx_messages_agent_direction_seq"`,
		`DROP INDEX IF EXISTS "idx_messages_inbound_provider_identity"`,
		`DROP INDEX IF EXISTS "idx_messages_outbound_command"`,
		`DROP INDEX IF EXISTS "idx_messages_outbound_state_created"`,
		`DROP INDEX IF EXISTS "idx_messages_reply_to_message"`,
		`DROP INDEX IF EXISTS "idx_messages_agent_thread_target_seq"`,
		`ALTER TABLE "messages" RENAME TO "_messages_v30"`,
		ddlMessagesV30,
		`INSERT INTO "messages" (
			"message_id", "seq", "direction", "agent_id", "thread_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "delivery_state", "provider_receipt_ref",
			"created_at_ms", "provider_attempted_at_ms", "completed_at_ms",
			"error_kind", "error_message", "metadata_json", "attachments_json",
			"sender_id", "sender_display_name"
		)
		SELECT
			"message_id", "seq", "direction", "agent_id", "thread_id", "channel_session_id",
			"channel", "provider_thread_id", "provider_message_id", "provider_time_ms",
			"received_at_ms", "sender", "message_type", "target", "target_kind",
			"reply_to_message_id", "body", "mentions_agent", "notifies_runtime",
			"provider_payload_ref", "delivery_state", "provider_receipt_ref",
			"created_at_ms", "provider_attempted_at_ms", "completed_at_ms",
			"error_kind", "error_message", "metadata_json", "attachments_json",
			"sender_id", "sender_display_name"
		FROM "_messages_v30" ORDER BY "seq" ASC`,
		`DROP TABLE "_messages_v30"`,
		`CREATE INDEX "idx_messages_agent_direction_seq" ON "messages" ("agent_id", "direction", "seq")`,
		`CREATE UNIQUE INDEX "idx_messages_inbound_provider_identity" ON "messages" ("agent_id", "channel", "provider_thread_id", "provider_message_id") WHERE "direction" = 'inbound'`,
		`CREATE INDEX "idx_messages_outbound_state_created" ON "messages" ("agent_id", "delivery_state", "created_at_ms") WHERE "direction" = 'outbound'`,
		`CREATE INDEX "idx_messages_reply_to_message" ON "messages" ("reply_to_message_id")`,
		`CREATE INDEX "idx_messages_agent_thread_target_seq" ON "messages" ("agent_id", "thread_id", "target", "seq")`,
	)
}
