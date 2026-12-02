ALTER TABLE outbound_messages
ADD COLUMN attachments_json TEXT NOT NULL DEFAULT '[]';
