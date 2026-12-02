ALTER TABLE schema_migrations
ADD COLUMN compaction_completed_at_ms INTEGER;

DROP TABLE runtime_events;
