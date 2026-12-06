CREATE TABLE schema_migrations (
            -- Monotonic migration version used for application-level ledger checks.
            version INTEGER PRIMARY KEY,
            -- Human-readable migration name.
            migration_name TEXT,
            -- Migration content checksum.
            checksum TEXT,
            -- Migration application time.
            applied_at_ms INTEGER,
            -- Migration execution duration.
            duration_ms INTEGER
        , compaction_completed_at_ms INTEGER);
CREATE TABLE channel_sessions (
            -- Stable local identifier for the normalized channel session.
            id TEXT PRIMARY KEY,
            -- Selected channel adapter name.
            channel TEXT,
            -- Provider-native routable thread identity used for lookup.
            provider_thread_id TEXT,
            -- Normalized target category used by the command layer.
            target_kind TEXT,
            -- Application-managed following flag.
            following INTEGER,
            -- Non-sensitive provider identity references encoded as JSON.
            provider_identity_ref_json TEXT,
            -- Creation time of the channel session.
            created_at_ms INTEGER,
            -- Last update time of channel identity or lifecycle state.
            updated_at_ms INTEGER,
            -- Last normalized inbound time observed for this session.
            last_inbound_at_ms INTEGER,
            -- Last outbound attempt time observed for this session.
            last_outbound_at_ms INTEGER
        , agent_id TEXT, target_display_name TEXT, target_handle TEXT, target_handle_key TEXT, channel_identity TEXT, review TEXT NOT NULL DEFAULT 'pending'
            CHECK (review IN ('pending', 'approved', 'denied')));
CREATE TABLE IF NOT EXISTS "threads" (
            -- Stable local identifier exposed to the runtime command wrapper.
            id TEXT PRIMARY KEY,
            -- Application-managed association to a channel session.
            channel_session_id TEXT,
            -- UUIDv7-backed identifier of the shared workspace used by this session.
            workspace_id TEXT,
            -- Creation time of the bcn session.
            created_at_ms INTEGER,
            -- Last update time of durable session metadata.
            updated_at_ms INTEGER,
            -- Last message or runtime activity time.
            last_activity_at_ms INTEGER,
            -- Non-sensitive session metadata encoded as JSON.
            metadata_json TEXT
        , agent_id TEXT);
CREATE TABLE inbound_attachments (
            attachment_id TEXT PRIMARY KEY,
            message_id TEXT,
            ordinal INTEGER,
            name TEXT,
            kind TEXT,
            state TEXT,
            media_type TEXT,
            relative_path TEXT,
            size_bytes INTEGER,
            error TEXT
        );
CREATE TABLE runtime_attempts (
            turn_id TEXT PRIMARY KEY,
            session_id TEXT,
            client_user_message_id TEXT,
            started_at_ms INTEGER
        , agent_id TEXT);
CREATE TABLE reminders (
            reminder_id TEXT PRIMARY KEY,
            owner_thread_id TEXT,
            anchor_message_id TEXT,
            title TEXT,
            state TEXT,
            next_fire_at_ms INTEGER,
            repeat_rule TEXT,
            timezone TEXT,
            revision INTEGER,
            last_occurrence_no INTEGER,
            created_at_ms INTEGER,
            updated_at_ms INTEGER,
            last_fired_at_ms INTEGER,
            canceled_at_ms INTEGER
        , agent_id TEXT);
CREATE TABLE consumer_cursors (
            thread_id TEXT PRIMARY KEY,
            delivered_through_seq INTEGER NOT NULL,
            last_check_at_ms INTEGER,
            last_read_at_ms INTEGER,
            updated_at_ms INTEGER NOT NULL
        );
CREATE TABLE messages (
            message_id TEXT PRIMARY KEY,
            seq INTEGER NOT NULL CHECK (seq > 0),
            direction TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
            agent_id TEXT NOT NULL,
            thread_id TEXT NOT NULL,
            channel_session_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            provider_thread_id TEXT NOT NULL,
            provider_message_id TEXT,
            provider_time_ms INTEGER,
            received_at_ms INTEGER,
            sender TEXT,
            message_type TEXT NOT NULL,
            target TEXT NOT NULL,
            target_kind TEXT NOT NULL CHECK (target_kind IN ('dm', 'group')),
            reply_to_message_id TEXT,
            body TEXT NOT NULL,
            mentions_agent INTEGER CHECK (mentions_agent IN (0, 1)),
            notifies_runtime INTEGER CHECK (notifies_runtime IN (0, 1)),
            provider_payload_ref TEXT,
            delivery_state TEXT CHECK (
                delivery_state IN (
                    'pending', 'queued', 'sent', 'partial', 'failed', 'unknown'
                )
            ),
            provider_receipt_ref TEXT,
            created_at_ms INTEGER,
            provider_attempted_at_ms INTEGER,
            completed_at_ms INTEGER,
            error_kind TEXT,
            error_message TEXT,
            metadata_json TEXT,
            attachments_json TEXT,
            sender_id TEXT,
            sender_display_name TEXT, "edit_version" TEXT

NOT NULL
DEFAULT '', "edit_of_message_id" TEXT,
            UNIQUE (thread_id, seq),
            CHECK (
                (
                    direction = 'inbound'
                    AND received_at_ms IS NOT NULL
                    AND mentions_agent IS NOT NULL
                    AND notifies_runtime IS NOT NULL
                    AND delivery_state IS NULL
                    AND provider_receipt_ref IS NULL
                    AND created_at_ms IS NULL
                    AND provider_attempted_at_ms IS NULL
                    AND completed_at_ms IS NULL
                    AND error_kind IS NULL
                    AND error_message IS NULL
                    AND attachments_json IS NULL
                ) OR (
                    direction = 'outbound'
                    AND delivery_state IS NOT NULL
                    AND created_at_ms IS NOT NULL
                    AND provider_attempted_at_ms IS NOT NULL
                    AND received_at_ms IS NULL
                    AND mentions_agent IS NULL
                    AND notifies_runtime IS NULL
                    AND provider_payload_ref IS NULL
                    AND attachments_json IS NOT NULL
                )
            )
        );
CREATE TABLE settings (
            agent_id TEXT NOT NULL,
            key TEXT NOT NULL,
            value TEXT NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            PRIMARY KEY (agent_id, key)
        );
CREATE TABLE channel_values (
            agent_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            name TEXT NOT NULL,
            value BLOB NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            PRIMARY KEY (agent_id, channel, name)
        );
CREATE TABLE IF NOT EXISTS "contrib_schema_migrations" (

    "package" TEXT

NOT NULL



,

    "version" INTEGER

NOT NULL



,

    "name" TEXT

NOT NULL



,

    "applied_at_ms" INTEGER

NOT NULL



,

    "duration_ms" INTEGER

NOT NULL






    , PRIMARY KEY ("package", "version")




);
CREATE TABLE IF NOT EXISTS "contrib_schema_tables" (

    "name" TEXT

NOT NULL



,

    "package" TEXT

NOT NULL






    , PRIMARY KEY ("name")




);
CREATE INDEX idx_reminders_state_next
            ON reminders (state, next_fire_at_ms, reminder_id)
        ;
CREATE INDEX idx_channel_sessions_provider_identity
            ON channel_sessions (agent_id, channel, provider_thread_id)
        ;
CREATE INDEX idx_runtime_attempts_session_started
            ON runtime_attempts (agent_id, session_id, started_at_ms)
        ;
CREATE INDEX idx_channel_sessions_target_handle
            ON channel_sessions (agent_id, target_kind, target_handle_key)
            WHERE target_handle_key IS NOT NULL
        ;
CREATE INDEX idx_threads_channel
            ON threads (agent_id, channel_session_id)
        ;
CREATE INDEX idx_reminders_owner_state_updated
            ON reminders (
                agent_id,
                owner_thread_id,
                state,
                updated_at_ms,
                reminder_id
            )
        ;
CREATE INDEX idx_messages_agent_direction_seq
            ON messages (agent_id, direction, seq)
        ;
CREATE INDEX idx_messages_outbound_state_created
            ON messages (agent_id, delivery_state, created_at_ms)
            WHERE direction = 'outbound'
        ;
CREATE INDEX idx_messages_reply_to_message
            ON messages (reply_to_message_id)
        ;
CREATE INDEX idx_messages_agent_thread_target_seq
            ON messages (agent_id, thread_id, target, seq)
        ;
CREATE INDEX idx_messages_agent_search_time ON messages (
            agent_id,
            COALESCE(provider_time_ms, received_at_ms, created_at_ms),
            seq
        )
        ;
CREATE UNIQUE INDEX "idx_messages_inbound_provider_identity"
ON "messages" (

    "agent_id", 

    "channel", 

    "provider_thread_id", 

    "provider_message_id", 

    "edit_version"


)

WHERE 
    (
"direction"
 = 
    'inbound'
)

;
CREATE VIRTUAL TABLE message_search USING fts5(
            body,
            content = 'messages',
            tokenize = 'trigram'
        )
/* message_search(body) */;
CREATE TRIGGER message_search_insert AFTER INSERT ON messages BEGIN
            INSERT INTO message_search(rowid, body) VALUES (new.rowid, new.body);
        END;
CREATE TRIGGER message_search_delete AFTER DELETE ON messages BEGIN
            INSERT INTO message_search(message_search, rowid, body)
            VALUES ('delete', old.rowid, old.body);
        END;
CREATE TRIGGER message_search_update AFTER UPDATE OF body ON messages BEGIN
            INSERT INTO message_search(message_search, rowid, body)
            VALUES ('delete', old.rowid, old.body);
            INSERT INTO message_search(rowid, body) VALUES (new.rowid, new.body);
        END;
