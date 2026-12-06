CREATE TABLE channel_sessions (
    id VARCHAR(191) PRIMARY KEY, channel VARCHAR(191), provider_thread_id VARCHAR(191), target_kind VARCHAR(191), following INTEGER,
    provider_identity_ref_json TEXT, created_at_ms BIGINT, updated_at_ms BIGINT, last_inbound_at_ms BIGINT,
    last_outbound_at_ms BIGINT, agent_id VARCHAR(191), target_display_name TEXT, target_handle TEXT, target_handle_key VARCHAR(191),
    channel_identity VARCHAR(191), review VARCHAR(16) NOT NULL DEFAULT 'pending' CHECK (review IN ('pending', 'approved', 'denied'))
);
CREATE INDEX idx_channel_sessions_provider_identity ON channel_sessions (agent_id, channel, provider_thread_id);
CREATE INDEX idx_channel_sessions_target_handle ON channel_sessions (agent_id, target_kind, target_handle_key);
CREATE TABLE threads (
    id VARCHAR(191) PRIMARY KEY, channel_session_id VARCHAR(191), workspace_id TEXT, created_at_ms BIGINT, updated_at_ms BIGINT,
    last_activity_at_ms BIGINT, metadata_json TEXT, agent_id VARCHAR(191)
);
CREATE INDEX idx_threads_channel ON threads (agent_id, channel_session_id);
CREATE TABLE messages (
    message_id VARCHAR(191) PRIMARY KEY, seq BIGINT NOT NULL CHECK (seq > 0),
    direction VARCHAR(191) NOT NULL CHECK (direction IN ('inbound', 'outbound')), agent_id VARCHAR(191) NOT NULL,
    thread_id VARCHAR(191) NOT NULL, channel_session_id VARCHAR(191) NOT NULL, channel VARCHAR(191) NOT NULL, provider_thread_id VARCHAR(191) NOT NULL,
    provider_message_id VARCHAR(191), provider_time_ms BIGINT, received_at_ms BIGINT, sender TEXT, message_type TEXT NOT NULL,
    target VARCHAR(191) NOT NULL, target_kind VARCHAR(191) NOT NULL CHECK (target_kind IN ('dm', 'group')), reply_to_message_id TEXT,
    body TEXT NOT NULL, mentions_agent INTEGER CHECK (mentions_agent IN (0, 1)),
    notifies_runtime INTEGER CHECK (notifies_runtime IN (0, 1)), provider_payload_ref TEXT,
    delivery_state TEXT CHECK (delivery_state IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    provider_receipt_ref TEXT, created_at_ms BIGINT, provider_attempted_at_ms BIGINT, completed_at_ms BIGINT,
    error_kind TEXT, error_message TEXT, metadata_json TEXT, attachments_json TEXT, sender_id TEXT,
    sender_display_name TEXT, edit_version VARCHAR(191) NOT NULL DEFAULT '', edit_of_message_id TEXT,
    UNIQUE (thread_id, seq)
);
CREATE INDEX idx_messages_agent_direction_seq ON messages (agent_id, direction, seq);
CREATE INDEX idx_messages_agent_thread_target_seq ON messages (agent_id, thread_id, target, seq);
CREATE TABLE inbound_attachments (
    attachment_id VARCHAR(191) PRIMARY KEY, message_id TEXT, ordinal INTEGER, name TEXT, kind TEXT, state TEXT,
    media_type TEXT, relative_path TEXT, size_bytes BIGINT, error TEXT
);
CREATE TABLE consumer_cursors (
    thread_id VARCHAR(191) PRIMARY KEY, delivered_through_seq BIGINT NOT NULL, last_check_at_ms BIGINT,
    last_read_at_ms BIGINT, updated_at_ms BIGINT NOT NULL
);
CREATE TABLE reminders (
    reminder_id VARCHAR(191) PRIMARY KEY, owner_thread_id TEXT, anchor_message_id TEXT, title TEXT, state TEXT,
    next_fire_at_ms BIGINT, repeat_rule TEXT, timezone TEXT, revision INTEGER, last_occurrence_no INTEGER,
    created_at_ms BIGINT, updated_at_ms BIGINT, last_fired_at_ms BIGINT, canceled_at_ms BIGINT, agent_id VARCHAR(191)
);
CREATE TABLE runtime_attempts (
    turn_id VARCHAR(191) PRIMARY KEY, session_id TEXT, client_user_message_id TEXT, started_at_ms BIGINT, agent_id VARCHAR(191)
);
CREATE TABLE settings (
    agent_id VARCHAR(191) NOT NULL, `key` VARCHAR(191) NOT NULL, value TEXT NOT NULL, updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (agent_id, `key`)
);
CREATE TABLE channel_values (
    agent_id VARCHAR(191) NOT NULL, channel VARCHAR(191) NOT NULL, name VARCHAR(191) NOT NULL, value LONGBLOB NOT NULL,
    updated_at_ms BIGINT NOT NULL, PRIMARY KEY (agent_id, channel, name)
);
