CREATE INDEX idx_inbound_provider_identity
    ON inbound_messages (channel, provider_message_id);

CREATE INDEX idx_inbound_session_target_seq
    ON inbound_messages (session_id, canonical_target, seq);
