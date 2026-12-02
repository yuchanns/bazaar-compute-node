CREATE INDEX idx_inbound_agent_session_seq
    ON inbound_messages (agent_id, session_id, seq DESC);

CREATE INDEX idx_inbound_agent_target_session
    ON inbound_messages (agent_id, canonical_target, session_id);
