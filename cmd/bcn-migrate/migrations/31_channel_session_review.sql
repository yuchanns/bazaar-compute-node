ALTER TABLE channel_sessions ADD COLUMN review TEXT NOT NULL DEFAULT 'pending'
    CHECK (review IN ('pending', 'approved', 'denied'));

UPDATE channel_sessions SET review = 'approved';

CREATE TABLE settings (
    agent_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, key)
);
