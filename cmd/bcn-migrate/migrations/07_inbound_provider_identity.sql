DROP INDEX idx_inbound_provider_identity;

CREATE UNIQUE INDEX idx_inbound_provider_identity
    ON inbound_messages (
        channel,
        provider_thread_id,
        provider_message_id
    );
