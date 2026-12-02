CREATE INDEX idx_channel_sessions_provider_identity
    ON channel_sessions (
        channel,
        provider_thread_id
    );

CREATE INDEX idx_bcn_sessions_channel
    ON bcn_sessions (channel_session_id);

CREATE INDEX idx_runtime_sessions_bcn
    ON runtime_sessions (bcn_session_id);
