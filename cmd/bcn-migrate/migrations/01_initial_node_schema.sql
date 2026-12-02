CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    migration_name TEXT,
    checksum TEXT,
    applied_at_ms INTEGER,
    duration_ms INTEGER
);

CREATE TABLE node_state (
    singleton_key INTEGER PRIMARY KEY,
    node_id TEXT,
    schema_version INTEGER,
    workspace_id TEXT,
    created_at_ms INTEGER,
    updated_at_ms INTEGER,
    metadata_json TEXT
);

CREATE TABLE channel_sessions (
    id TEXT PRIMARY KEY,
    channel TEXT,
    provider_thread_id TEXT,
    target_kind TEXT,
    following INTEGER,
    provider_identity_ref_json TEXT,
    created_at_ms INTEGER,
    updated_at_ms INTEGER,
    last_inbound_at_ms INTEGER,
    last_outbound_at_ms INTEGER
);

CREATE TABLE bcn_sessions (
    id TEXT PRIMARY KEY,
    channel_session_id TEXT,
    workspace_id TEXT,
    created_at_ms INTEGER,
    updated_at_ms INTEGER,
    last_activity_at_ms INTEGER,
    metadata_json TEXT
);

CREATE TABLE runtime_sessions (
    id TEXT PRIMARY KEY,
    bcn_session_id TEXT,
    channel_session_id TEXT,
    runtime TEXT,
    runtime_version TEXT,
    provider_thread_id TEXT,
    created_at_ms INTEGER,
    updated_at_ms INTEGER,
    metadata_json TEXT
);

CREATE TABLE runtime_turns (
    turn_id TEXT PRIMARY KEY,
    session_id TEXT,
    provider_turn_id TEXT,
    client_user_message_id TEXT,
    state TEXT,
    started_at_ms INTEGER,
    completed_at_ms INTEGER,
    last_event_name TEXT,
    error_kind TEXT,
    error_message TEXT,
    metadata_json TEXT
);

CREATE TABLE inbound_messages (
    message_id TEXT PRIMARY KEY,
    seq INTEGER,
    session_id TEXT,
    channel_session_id TEXT,
    channel TEXT,
    provider_thread_id TEXT,
    provider_message_id TEXT,
    provider_time_ms INTEGER,
    received_at_ms INTEGER,
    sender TEXT,
    message_type TEXT,
    canonical_target TEXT,
    target_kind TEXT,
    reply_to_provider_message_id TEXT,
    body TEXT,
    mentions_agent INTEGER,
    notifies_runtime INTEGER,
    provider_payload_ref TEXT,
    metadata_json TEXT
);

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

CREATE TABLE outbound_messages (
    outbound_message_id TEXT PRIMARY KEY,
    command_id TEXT,
    session_id TEXT,
    channel_session_id TEXT,
    target TEXT,
    reply_to_message_id TEXT,
    body TEXT,
    state TEXT,
    fresh_check_state TEXT,
    snapshot_seq INTEGER,
    current_inbound_seq INTEGER,
    provider_message_id TEXT,
    provider_receipt_ref TEXT,
    created_at_ms INTEGER,
    provider_attempted_at_ms INTEGER,
    completed_at_ms INTEGER,
    draft_saved_at_ms INTEGER,
    error_kind TEXT,
    error_message TEXT,
    next_action TEXT,
    metadata_json TEXT
);

CREATE TABLE consumer_cursors (
    session_id TEXT PRIMARY KEY,
    delivered_through_seq INTEGER,
    inbox_snapshot_seq INTEGER,
    inbox_snapshot_source TEXT,
    inbox_snapshot_at_ms INTEGER,
    last_check_at_ms INTEGER,
    last_read_at_ms INTEGER,
    updated_at_ms INTEGER
);

CREATE TABLE runtime_events (
    event_seq INTEGER PRIMARY KEY,
    event_id TEXT,
    created_at_ms INTEGER,
    level TEXT,
    event_name TEXT,
    state TEXT,
    duration_ms INTEGER,
    node_id TEXT,
    channel TEXT,
    runtime TEXT,
    channel_session_id TEXT,
    bcn_session_id TEXT,
    runtime_session_id TEXT,
    turn_id TEXT,
    request_id TEXT,
    command_id TEXT,
    inbound_seq INTEGER,
    outbound_message_id TEXT,
    error_kind TEXT,
    error_type TEXT,
    error_message TEXT,
    traceback_ref TEXT,
    metadata_json TEXT
);

CREATE INDEX idx_inbound_session_seq
    ON inbound_messages (session_id, seq);

CREATE INDEX idx_inbound_seq
    ON inbound_messages (seq);

CREATE INDEX idx_inbound_channel_received
    ON inbound_messages (channel_session_id, received_at_ms);

CREATE INDEX idx_outbound_session_created
    ON outbound_messages (session_id, created_at_ms);

CREATE INDEX idx_outbound_state_created
    ON outbound_messages (state, created_at_ms);

CREATE INDEX idx_runtime_turns_session_state
    ON runtime_turns (session_id, state, started_at_ms);

CREATE INDEX idx_runtime_events_session_seq
    ON runtime_events (bcn_session_id, event_seq);

CREATE INDEX idx_runtime_events_name_seq
    ON runtime_events (event_name, event_seq);

CREATE INDEX idx_runtime_events_created
    ON runtime_events (created_at_ms);
