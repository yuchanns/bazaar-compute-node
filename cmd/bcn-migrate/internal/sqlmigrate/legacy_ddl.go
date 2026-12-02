package sqlmigrate

// Historical and final SQLite DDL statements translated directly from 0.3's
// bazaar-contrib-legacy-node-migrations and bazaar-contrib-{messages,agent,collaboration,reminder}.

const (
	ddlLedgerMigrations = `CREATE TABLE IF NOT EXISTS "contrib_schema_migrations" (
    "package" TEXT NOT NULL,
    "version" INTEGER NOT NULL,
    "name" TEXT NOT NULL,
    "applied_at_ms" INTEGER NOT NULL,
    "duration_ms" INTEGER NOT NULL,
    PRIMARY KEY ("package", "version")
)`

	ddlLedgerTables = `CREATE TABLE IF NOT EXISTS "contrib_schema_tables" (
    "name" TEXT NOT NULL,
    "package" TEXT NOT NULL,
    PRIMARY KEY ("name")
)`

	ddlNodeStateV1 = `CREATE TABLE "node_state" (
    "singleton_key" INTEGER PRIMARY KEY AUTOINCREMENT,
    "node_id" TEXT,
    "schema_version" INTEGER,
    "workspace_id" TEXT,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "metadata_json" TEXT
)`

	ddlChannelSessionsV1 = `CREATE TABLE "channel_sessions" (
    "id" TEXT PRIMARY KEY,
    "channel" TEXT,
    "provider_thread_id" TEXT,
    "target_kind" TEXT,
    "following" INTEGER,
    "provider_identity_ref_json" TEXT,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "last_inbound_at_ms" INTEGER,
    "last_outbound_at_ms" INTEGER
)`

	ddlBCNSessionsV1 = `CREATE TABLE "bcn_sessions" (
    "id" TEXT PRIMARY KEY,
    "channel_session_id" TEXT,
    "workspace_id" TEXT,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "last_activity_at_ms" INTEGER,
    "metadata_json" TEXT
)`

	ddlRuntimeSessionsV1 = `CREATE TABLE "runtime_sessions" (
    "id" TEXT PRIMARY KEY,
    "bcn_session_id" TEXT,
    "channel_session_id" TEXT,
    "runtime" TEXT,
    "runtime_version" TEXT,
    "provider_thread_id" TEXT,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "metadata_json" TEXT
)`

	ddlRuntimeTurnsV1 = `CREATE TABLE "runtime_turns" (
    "turn_id" TEXT PRIMARY KEY,
    "session_id" TEXT,
    "provider_turn_id" TEXT,
    "client_user_message_id" TEXT,
    "state" TEXT,
    "started_at_ms" INTEGER,
    "completed_at_ms" INTEGER,
    "last_event_name" TEXT,
    "error_kind" TEXT,
    "error_message" TEXT,
    "metadata_json" TEXT
)`

	ddlInboundMessagesV1 = `CREATE TABLE "inbound_messages" (
    "message_id" TEXT PRIMARY KEY,
    "seq" INTEGER,
    "session_id" TEXT,
    "channel_session_id" TEXT,
    "channel" TEXT,
    "provider_thread_id" TEXT,
    "provider_message_id" TEXT,
    "provider_time_ms" INTEGER,
    "received_at_ms" INTEGER,
    "sender" TEXT,
    "message_type" TEXT,
    "canonical_target" TEXT,
    "target_kind" TEXT,
    "reply_to_provider_message_id" TEXT,
    "body" TEXT,
    "mentions_agent" INTEGER,
    "notifies_runtime" INTEGER,
    "provider_payload_ref" TEXT,
    "metadata_json" TEXT
)`

	ddlInboundAttachmentsV1 = `CREATE TABLE "inbound_attachments" (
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
)`

	ddlOutboundMessagesV1 = `CREATE TABLE "outbound_messages" (
    "outbound_message_id" TEXT PRIMARY KEY,
    "command_id" TEXT,
    "session_id" TEXT,
    "channel_session_id" TEXT,
    "target" TEXT,
    "reply_to_message_id" TEXT,
    "body" TEXT,
    "state" TEXT,
    "fresh_check_state" TEXT,
    "snapshot_seq" INTEGER,
    "current_inbound_seq" INTEGER,
    "provider_message_id" TEXT,
    "provider_receipt_ref" TEXT,
    "created_at_ms" INTEGER,
    "provider_attempted_at_ms" INTEGER,
    "completed_at_ms" INTEGER,
    "draft_saved_at_ms" INTEGER,
    "error_kind" TEXT,
    "error_message" TEXT,
    "next_action" TEXT,
    "metadata_json" TEXT
)`

	ddlConsumerCursorsV1 = `CREATE TABLE "consumer_cursors" (
    "session_id" TEXT PRIMARY KEY,
    "delivered_through_seq" INTEGER,
    "inbox_snapshot_seq" INTEGER,
    "inbox_snapshot_source" TEXT,
    "inbox_snapshot_at_ms" INTEGER,
    "last_check_at_ms" INTEGER,
    "last_read_at_ms" INTEGER,
    "updated_at_ms" INTEGER
)`

	ddlRuntimeEventsV1 = `CREATE TABLE "runtime_events" (
    "event_seq" INTEGER PRIMARY KEY AUTOINCREMENT,
    "event_id" TEXT,
    "created_at_ms" INTEGER,
    "level" TEXT,
    "event_name" TEXT,
    "state" TEXT,
    "duration_ms" INTEGER,
    "node_id" TEXT,
    "channel" TEXT,
    "runtime" TEXT,
    "channel_session_id" TEXT,
    "bcn_session_id" TEXT,
    "runtime_session_id" TEXT,
    "turn_id" TEXT,
    "request_id" TEXT,
    "command_id" TEXT,
    "inbound_seq" INTEGER,
    "outbound_message_id" TEXT,
    "error_kind" TEXT,
    "error_type" TEXT,
    "error_message" TEXT,
    "traceback_ref" TEXT,
    "metadata_json" TEXT
)`

	ddlRuntimeAttemptsV4 = `CREATE TABLE "runtime_attempts" (
    "turn_id" TEXT PRIMARY KEY,
    "session_id" TEXT,
    "client_user_message_id" TEXT,
    "started_at_ms" INTEGER
)`

	ddlRemindersV12 = `CREATE TABLE "reminders" (
    "reminder_id" TEXT PRIMARY KEY,
    "owner_session_id" TEXT,
    "anchor_message_id" TEXT,
    "title" TEXT,
    "state" TEXT,
    "next_fire_at_ms" INTEGER,
    "repeat_rule" TEXT,
    "timezone" TEXT,
    "revision" INTEGER,
    "last_occurrence_no" INTEGER,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "last_fired_at_ms" INTEGER,
    "canceled_at_ms" INTEGER
)`

	ddlReminderOccurrencesV12 = `CREATE TABLE "reminder_occurrences" (
    "occurrence_id" TEXT PRIMARY KEY,
    "reminder_id" TEXT,
    "owner_session_id" TEXT,
    "occurrence_no" INTEGER,
    "anchor_message_id" TEXT,
    "scheduled_for_ms" INTEGER,
    "fired_at_ms" INTEGER,
    "next_fire_at_ms" INTEGER,
    "overdue" INTEGER,
    "read_at_ms" INTEGER,
    "created_at_ms" INTEGER
)`

	ddlHandoffsV15 = `CREATE TABLE "handoffs" (
    "seq" INTEGER PRIMARY KEY AUTOINCREMENT,
    "handoff_id" TEXT NOT NULL UNIQUE,
    "command_id" TEXT NOT NULL UNIQUE,
    "agent_id" TEXT NOT NULL,
    "source_session_id" TEXT NOT NULL,
    "target_session_id" TEXT NOT NULL,
    "source_message_id" TEXT,
    "body" TEXT NOT NULL,
    "created_at_ms" INTEGER NOT NULL,
    "read_at_ms" INTEGER
)`

	ddlOutboundProviderAttemptsV16 = `CREATE TABLE "_outbound_messages_provider_attempts" (
    "outbound_message_id" TEXT PRIMARY KEY,
    "command_id" TEXT NOT NULL,
    "session_id" TEXT NOT NULL,
    "channel_session_id" TEXT NOT NULL,
    "target" TEXT NOT NULL,
    "reply_to_message_id" TEXT,
    "body" TEXT NOT NULL,
    "state" TEXT NOT NULL CHECK ("state" IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    "snapshot_seq" INTEGER NOT NULL,
    "current_inbound_seq" INTEGER NOT NULL,
    "provider_message_id" TEXT,
    "provider_receipt_ref" TEXT,
    "created_at_ms" INTEGER NOT NULL,
    "provider_attempted_at_ms" INTEGER NOT NULL,
    "completed_at_ms" INTEGER,
    "error_kind" TEXT,
    "error_message" TEXT,
    "metadata_json" TEXT,
    "attachments_json" TEXT NOT NULL DEFAULT '[]',
    "agent_id" TEXT,
    "agent_name" TEXT
)`

	ddlMessagesV18 = `CREATE TABLE "_messages_v18" (
    "message_id" TEXT PRIMARY KEY,
    "seq" INTEGER NOT NULL UNIQUE CHECK ("seq" > 0),
    "direction" TEXT NOT NULL CHECK ("direction" IN ('inbound', 'outbound')),
    "agent_id" TEXT NOT NULL,
    "session_id" TEXT NOT NULL,
    "channel_session_id" TEXT NOT NULL,
    "channel" TEXT NOT NULL,
    "provider_thread_id" TEXT NOT NULL,
    "provider_message_id" TEXT,
    "provider_time_ms" INTEGER,
    "received_at_ms" INTEGER,
    "sender" TEXT,
    "message_type" TEXT NOT NULL,
    "target" TEXT NOT NULL,
    "target_kind" TEXT NOT NULL CHECK ("target_kind" IN ('dm', 'group')),
    "reply_to_message_id" TEXT,
    "body" TEXT NOT NULL,
    "mentions_agent" INTEGER CHECK ("mentions_agent" IN (0, 1)),
    "notifies_runtime" INTEGER CHECK ("notifies_runtime" IN (0, 1)),
    "provider_payload_ref" TEXT,
    "command_id" TEXT,
    "delivery_state" TEXT CHECK ("delivery_state" IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    "snapshot_seq" INTEGER,
    "current_inbound_seq" INTEGER,
    "provider_receipt_ref" TEXT,
    "created_at_ms" INTEGER,
    "provider_attempted_at_ms" INTEGER,
    "completed_at_ms" INTEGER,
    "error_kind" TEXT,
    "error_message" TEXT,
    "metadata_json" TEXT,
    "attachments_json" TEXT,
    CHECK (
        (
            "direction" = 'inbound'
            AND "provider_message_id" IS NOT NULL
            AND "received_at_ms" IS NOT NULL
            AND "mentions_agent" IS NOT NULL
            AND "notifies_runtime" IS NOT NULL
            AND "command_id" IS NULL
            AND "delivery_state" IS NULL
            AND "snapshot_seq" IS NULL
            AND "current_inbound_seq" IS NULL
            AND "provider_receipt_ref" IS NULL
            AND "created_at_ms" IS NULL
            AND "provider_attempted_at_ms" IS NULL
            AND "completed_at_ms" IS NULL
            AND "error_kind" IS NULL
            AND "error_message" IS NULL
            AND "attachments_json" IS NULL
        ) OR (
            "direction" = 'outbound'
            AND "command_id" IS NOT NULL
            AND "delivery_state" IS NOT NULL
            AND "snapshot_seq" IS NOT NULL
            AND "current_inbound_seq" IS NOT NULL
            AND "created_at_ms" IS NOT NULL
            AND "provider_attempted_at_ms" IS NOT NULL
            AND "received_at_ms" IS NULL
            AND "mentions_agent" IS NULL
            AND "notifies_runtime" IS NULL
            AND "provider_payload_ref" IS NULL
            AND "attachments_json" IS NOT NULL
        )
    )
)`

	ddlMessagesV19 = `CREATE TABLE "messages" (
    "message_id" TEXT PRIMARY KEY,
    "seq" INTEGER NOT NULL UNIQUE CHECK ("seq" > 0),
    "direction" TEXT NOT NULL CHECK ("direction" IN ('inbound', 'outbound')),
    "agent_id" TEXT NOT NULL,
    "session_id" TEXT NOT NULL,
    "channel_session_id" TEXT NOT NULL,
    "channel" TEXT NOT NULL,
    "provider_thread_id" TEXT NOT NULL,
    "provider_message_id" TEXT,
    "provider_time_ms" INTEGER,
    "received_at_ms" INTEGER,
    "sender" TEXT,
    "message_type" TEXT NOT NULL,
    "target" TEXT NOT NULL,
    "target_kind" TEXT NOT NULL CHECK ("target_kind" IN ('dm', 'group')),
    "reply_to_message_id" TEXT,
    "body" TEXT NOT NULL,
    "mentions_agent" INTEGER CHECK ("mentions_agent" IN (0, 1)),
    "notifies_runtime" INTEGER CHECK ("notifies_runtime" IN (0, 1)),
    "provider_payload_ref" TEXT,
    "command_id" TEXT,
    "delivery_state" TEXT CHECK ("delivery_state" IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    "snapshot_seq" INTEGER,
    "current_inbound_seq" INTEGER,
    "provider_receipt_ref" TEXT,
    "created_at_ms" INTEGER,
    "provider_attempted_at_ms" INTEGER,
    "completed_at_ms" INTEGER,
    "error_kind" TEXT,
    "error_message" TEXT,
    "metadata_json" TEXT,
    "attachments_json" TEXT,
    CHECK (
        (
            "direction" = 'inbound'
            AND "received_at_ms" IS NOT NULL
            AND "mentions_agent" IS NOT NULL
            AND "notifies_runtime" IS NOT NULL
            AND "command_id" IS NULL
            AND "delivery_state" IS NULL
            AND "snapshot_seq" IS NULL
            AND "current_inbound_seq" IS NULL
            AND "provider_receipt_ref" IS NULL
            AND "created_at_ms" IS NULL
            AND "provider_attempted_at_ms" IS NULL
            AND "completed_at_ms" IS NULL
            AND "error_kind" IS NULL
            AND "error_message" IS NULL
            AND "attachments_json" IS NULL
        ) OR (
            "direction" = 'outbound'
            AND "command_id" IS NOT NULL
            AND "delivery_state" IS NOT NULL
            AND "snapshot_seq" IS NOT NULL
            AND "current_inbound_seq" IS NOT NULL
            AND "created_at_ms" IS NOT NULL
            AND "provider_attempted_at_ms" IS NOT NULL
            AND "received_at_ms" IS NULL
            AND "mentions_agent" IS NULL
            AND "notifies_runtime" IS NULL
            AND "provider_payload_ref" IS NULL
            AND "attachments_json" IS NOT NULL
        )
    )
)`

	ddlMessagesV20 = `CREATE TABLE "messages" (
    "message_id" TEXT PRIMARY KEY,
    "seq" INTEGER NOT NULL UNIQUE CHECK ("seq" > 0),
    "direction" TEXT NOT NULL CHECK ("direction" IN ('inbound', 'outbound')),
    "agent_id" TEXT NOT NULL,
    "session_id" TEXT NOT NULL,
    "channel_session_id" TEXT NOT NULL,
    "channel" TEXT NOT NULL,
    "provider_thread_id" TEXT NOT NULL,
    "provider_message_id" TEXT,
    "provider_time_ms" INTEGER,
    "received_at_ms" INTEGER,
    "sender" TEXT,
    "message_type" TEXT NOT NULL,
    "target" TEXT NOT NULL,
    "target_kind" TEXT NOT NULL CHECK ("target_kind" IN ('dm', 'group')),
    "reply_to_message_id" TEXT,
    "body" TEXT NOT NULL,
    "mentions_agent" INTEGER CHECK ("mentions_agent" IN (0, 1)),
    "notifies_runtime" INTEGER CHECK ("notifies_runtime" IN (0, 1)),
    "provider_payload_ref" TEXT,
    "command_id" TEXT,
    "delivery_state" TEXT CHECK ("delivery_state" IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    "provider_receipt_ref" TEXT,
    "created_at_ms" INTEGER,
    "provider_attempted_at_ms" INTEGER,
    "completed_at_ms" INTEGER,
    "error_kind" TEXT,
    "error_message" TEXT,
    "metadata_json" TEXT,
    "attachments_json" TEXT,
    CHECK (
        (
            "direction" = 'inbound'
            AND "received_at_ms" IS NOT NULL
            AND "mentions_agent" IS NOT NULL
            AND "notifies_runtime" IS NOT NULL
            AND "command_id" IS NULL
            AND "delivery_state" IS NULL
            AND "provider_receipt_ref" IS NULL
            AND "created_at_ms" IS NULL
            AND "provider_attempted_at_ms" IS NULL
            AND "completed_at_ms" IS NULL
            AND "error_kind" IS NULL
            AND "error_message" IS NULL
            AND "attachments_json" IS NULL
        ) OR (
            "direction" = 'outbound'
            AND "command_id" IS NOT NULL
            AND "delivery_state" IS NOT NULL
            AND "created_at_ms" IS NOT NULL
            AND "provider_attempted_at_ms" IS NOT NULL
            AND "received_at_ms" IS NULL
            AND "mentions_agent" IS NULL
            AND "notifies_runtime" IS NULL
            AND "provider_payload_ref" IS NULL
            AND "attachments_json" IS NOT NULL
        )
    )
)`

	ddlConsumerCursorsV20 = `CREATE TABLE "consumer_cursors" (
    "session_id" TEXT PRIMARY KEY,
    "delivered_through_seq" INTEGER NOT NULL,
    "last_check_at_ms" INTEGER,
    "last_read_at_ms" INTEGER,
    "updated_at_ms" INTEGER NOT NULL
)`

	ddlMessagesV30 = `CREATE TABLE "messages" (
    "message_id" TEXT PRIMARY KEY,
    "seq" INTEGER NOT NULL UNIQUE CHECK ("seq" > 0),
    "direction" TEXT NOT NULL CHECK ("direction" IN ('inbound', 'outbound')),
    "agent_id" TEXT NOT NULL,
    "thread_id" TEXT NOT NULL,
    "channel_session_id" TEXT NOT NULL,
    "channel" TEXT NOT NULL,
    "provider_thread_id" TEXT NOT NULL,
    "provider_message_id" TEXT,
    "provider_time_ms" INTEGER,
    "received_at_ms" INTEGER,
    "sender" TEXT,
    "message_type" TEXT NOT NULL,
    "target" TEXT NOT NULL,
    "target_kind" TEXT NOT NULL CHECK ("target_kind" IN ('dm', 'group')),
    "reply_to_message_id" TEXT,
    "body" TEXT NOT NULL,
    "mentions_agent" INTEGER CHECK ("mentions_agent" IN (0, 1)),
    "notifies_runtime" INTEGER CHECK ("notifies_runtime" IN (0, 1)),
    "provider_payload_ref" TEXT,
    "delivery_state" TEXT CHECK ("delivery_state" IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    "provider_receipt_ref" TEXT,
    "created_at_ms" INTEGER,
    "provider_attempted_at_ms" INTEGER,
    "completed_at_ms" INTEGER,
    "error_kind" TEXT,
    "error_message" TEXT,
    "metadata_json" TEXT,
    "attachments_json" TEXT,
    "sender_id" TEXT,
    "sender_display_name" TEXT,
    CHECK (
        (
            "direction" = 'inbound'
            AND "received_at_ms" IS NOT NULL
            AND "mentions_agent" IS NOT NULL
            AND "notifies_runtime" IS NOT NULL
            AND "delivery_state" IS NULL
            AND "provider_receipt_ref" IS NULL
            AND "created_at_ms" IS NULL
            AND "provider_attempted_at_ms" IS NULL
            AND "completed_at_ms" IS NULL
            AND "error_kind" IS NULL
            AND "error_message" IS NULL
            AND "attachments_json" IS NULL
        ) OR (
            "direction" = 'outbound'
            AND "delivery_state" IS NOT NULL
            AND "created_at_ms" IS NOT NULL
            AND "provider_attempted_at_ms" IS NOT NULL
            AND "received_at_ms" IS NULL
            AND "mentions_agent" IS NULL
            AND "notifies_runtime" IS NULL
            AND "provider_payload_ref" IS NULL
            AND "attachments_json" IS NOT NULL
        )
    )
)`

	ddlSettingsV31 = `CREATE TABLE "settings" (
    "agent_id" TEXT NOT NULL,
    "key" TEXT NOT NULL,
    "value" TEXT NOT NULL,
    "updated_at_ms" INTEGER NOT NULL,
    PRIMARY KEY ("agent_id", "key")
)`

	// Business baseline tables (used when initializing a fresh database without legacy history).
	ddlChannelSessionsBaseline = `CREATE TABLE IF NOT EXISTS "channel_sessions" (
    "id" TEXT PRIMARY KEY,
    "channel" TEXT,
    "provider_thread_id" TEXT,
    "target_kind" TEXT,
    "following" INTEGER,
    "provider_identity_ref_json" TEXT,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "last_inbound_at_ms" INTEGER,
    "last_outbound_at_ms" INTEGER,
    "agent_id" TEXT,
    "target_display_name" TEXT,
    "target_handle" TEXT,
    "target_handle_key" TEXT,
    "channel_identity" TEXT,
    "review" TEXT NOT NULL DEFAULT 'pending' CHECK ("review" IN ('pending', 'approved', 'denied'))
)`

	ddlThreadsBaseline = `CREATE TABLE IF NOT EXISTS "threads" (
    "id" TEXT PRIMARY KEY,
    "channel_session_id" TEXT,
    "workspace_id" TEXT,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "last_activity_at_ms" INTEGER,
    "metadata_json" TEXT,
    "agent_id" TEXT
)`

	ddlConsumerCursorsBaseline = `CREATE TABLE IF NOT EXISTS "consumer_cursors" (
    "thread_id" TEXT PRIMARY KEY,
    "delivered_through_seq" INTEGER NOT NULL,
    "last_check_at_ms" INTEGER,
    "last_read_at_ms" INTEGER,
    "updated_at_ms" INTEGER NOT NULL
)`

	ddlRuntimeAttemptsBaseline = `CREATE TABLE IF NOT EXISTS "runtime_attempts" (
    "turn_id" TEXT PRIMARY KEY,
    "session_id" TEXT,
    "client_user_message_id" TEXT,
    "started_at_ms" INTEGER,
    "agent_id" TEXT
)`

	ddlRemindersBaseline = `CREATE TABLE IF NOT EXISTS "reminders" (
    "reminder_id" TEXT PRIMARY KEY,
    "owner_thread_id" TEXT,
    "anchor_message_id" TEXT,
    "title" TEXT,
    "state" TEXT,
    "next_fire_at_ms" INTEGER,
    "repeat_rule" TEXT,
    "timezone" TEXT,
    "revision" INTEGER,
    "last_occurrence_no" INTEGER,
    "created_at_ms" INTEGER,
    "updated_at_ms" INTEGER,
    "last_fired_at_ms" INTEGER,
    "canceled_at_ms" INTEGER,
    "agent_id" TEXT
)`

	// Search index (FTS5 trigram + triggers + rebuild) from v32.
	ddlMessageSearchTable = `CREATE VIRTUAL TABLE "message_search" USING fts5(
    "body",
    content='messages',
    content_rowid='seq',
    tokenize='trigram'
)`

	ddlMessageSearchInsert = `CREATE TRIGGER "message_search_insert" AFTER INSERT ON "messages" BEGIN
    INSERT INTO "message_search" (rowid, "body") VALUES (new."seq", new."body");
END`

	ddlMessageSearchDelete = `CREATE TRIGGER "message_search_delete" AFTER DELETE ON "messages" BEGIN
    INSERT INTO "message_search" ("message_search", rowid, "body") VALUES ('delete', old."seq", old."body");
END`

	ddlMessageSearchUpdate = `CREATE TRIGGER "message_search_update" AFTER UPDATE OF "body", "seq" ON "messages" BEGIN
    INSERT INTO "message_search" ("message_search", rowid, "body") VALUES ('delete', old."seq", old."body");
    INSERT INTO "message_search" (rowid, "body") VALUES (new."seq", new."body");
END`

	ddlMessageSearchRebuild = `INSERT INTO "message_search" ("message_search") VALUES ('rebuild')`
)
