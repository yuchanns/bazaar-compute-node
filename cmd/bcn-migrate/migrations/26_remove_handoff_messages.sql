UPDATE messages SET reply_to_message_id = NULL
WHERE reply_to_message_id IN (
    SELECT message_id FROM messages
    WHERE json_extract(metadata_json, '$.system_message_kind') = 'handoff'
);

DELETE FROM reminders
WHERE anchor_message_id IN (
    SELECT message_id FROM messages
    WHERE json_extract(metadata_json, '$.system_message_kind') = 'handoff'
);

DELETE FROM messages
WHERE json_extract(metadata_json, '$.system_message_kind') = 'handoff';

UPDATE consumer_cursors
    SET delivered_through_seq =
COALESCE((
    SELECT MAX(seq) FROM messages
    WHERE messages.thread_id = consumer_cursors.thread_id
      AND messages.direction = 'inbound'
), 0)

    WHERE delivered_through_seq >
COALESCE((
    SELECT MAX(seq) FROM messages
    WHERE messages.thread_id = consumer_cursors.thread_id
      AND messages.direction = 'inbound'
), 0);
