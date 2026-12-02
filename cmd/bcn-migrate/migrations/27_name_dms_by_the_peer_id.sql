CREATE TEMPORARY TABLE bcn_merged_dms AS
    SELECT
        renamed.agent_id AS agent_id,
        renamed.opened_id AS opened_id,
        opened_thread.id AS opened_thread_id,
        peer.id AS peer_id,
        peer_thread.id AS peer_thread_id,
        'dm:' || peer.id AS peer_target
    FROM (
    SELECT
        opened.agent_id AS agent_id,
        opened.channel AS channel,
        opened.id AS opened_id,
        REPLACE(
            opened.provider_thread_id,
            ':@' || opened.target_handle || ':',
            ':' || spoken.sender_id || ':'
        ) AS peer_thread_id
    FROM channel_sessions AS opened
    JOIN messages AS spoken
      ON spoken.agent_id = opened.agent_id
     AND spoken.channel = opened.channel
     AND spoken.direction = 'inbound'
     AND spoken.sender_id IS NOT NULL
     AND LOWER(spoken.sender) = opened.target_handle_key
     AND spoken.seq = (
        SELECT MAX(latest.seq) FROM messages AS latest
        WHERE latest.agent_id = opened.agent_id
          AND latest.channel = opened.channel
          AND latest.direction = 'inbound'
          AND latest.sender_id IS NOT NULL
          AND LOWER(latest.sender) = opened.target_handle_key
     )
    WHERE opened.target_kind = 'dm'
      AND opened.target_handle IS NOT NULL
      AND INSTR(opened.provider_thread_id, ':@' || opened.target_handle || ':') > 0
) AS renamed
    JOIN channel_sessions AS peer
      ON peer.agent_id = renamed.agent_id
     AND peer.channel = renamed.channel
     AND peer.provider_thread_id = renamed.peer_thread_id
    JOIN threads AS opened_thread
      ON opened_thread.agent_id = renamed.agent_id
     AND opened_thread.channel_session_id = renamed.opened_id
    JOIN threads AS peer_thread
      ON peer_thread.agent_id = renamed.agent_id
     AND peer_thread.channel_session_id = peer.id;

CREATE TEMPORARY TABLE bcn_renamed_dms AS
        SELECT * FROM (
    SELECT
        opened.agent_id AS agent_id,
        opened.channel AS channel,
        opened.id AS opened_id,
        REPLACE(
            opened.provider_thread_id,
            ':@' || opened.target_handle || ':',
            ':' || spoken.sender_id || ':'
        ) AS peer_thread_id
    FROM channel_sessions AS opened
    JOIN messages AS spoken
      ON spoken.agent_id = opened.agent_id
     AND spoken.channel = opened.channel
     AND spoken.direction = 'inbound'
     AND spoken.sender_id IS NOT NULL
     AND LOWER(spoken.sender) = opened.target_handle_key
     AND spoken.seq = (
        SELECT MAX(latest.seq) FROM messages AS latest
        WHERE latest.agent_id = opened.agent_id
          AND latest.channel = opened.channel
          AND latest.direction = 'inbound'
          AND latest.sender_id IS NOT NULL
          AND LOWER(latest.sender) = opened.target_handle_key
     )
    WHERE opened.target_kind = 'dm'
      AND opened.target_handle IS NOT NULL
      AND INSTR(opened.provider_thread_id, ':@' || opened.target_handle || ':') > 0
) AS renamed
        WHERE renamed.opened_id NOT IN (SELECT opened_id FROM bcn_merged_dms);

-- Compute one cursor across the peer and all aliases before moving any messages.
WITH members AS MATERIALIZED (
    SELECT peer_thread_id AS peer, peer_thread_id AS thread FROM bcn_merged_dms
    UNION
    SELECT peer_thread_id, opened_thread_id FROM bcn_merged_dms
), cursors AS MATERIALIZED (
    SELECT members.peer, MAX(COALESCE(reading.delivered_through_seq, 0)) AS last_read
    FROM members LEFT JOIN consumer_cursors AS reading ON reading.thread_id = members.thread
    GROUP BY members.peer
), unread AS MATERIALIZED (
    SELECT members.peer, MIN(waiting.seq) AS first_unread
    FROM members
    JOIN messages AS waiting ON waiting.thread_id = members.thread AND waiting.direction = 'inbound'
    LEFT JOIN consumer_cursors AS reading ON reading.thread_id = members.thread
    WHERE waiting.seq > COALESCE(reading.delivered_through_seq, 0)
    GROUP BY members.peer
)
UPDATE consumer_cursors SET delivered_through_seq = COALESCE(
    (SELECT first_unread - 1 FROM unread WHERE peer = consumer_cursors.thread_id),
    (SELECT last_read FROM cursors WHERE peer = consumer_cursors.thread_id)
)
WHERE thread_id IN (SELECT peer_thread_id FROM bcn_merged_dms);

DELETE FROM consumer_cursors
WHERE thread_id IN (SELECT opened_thread_id FROM bcn_merged_dms);

UPDATE reminders SET owner_thread_id = (
    SELECT peer_thread_id FROM bcn_merged_dms
    WHERE bcn_merged_dms.opened_thread_id = reminders.owner_thread_id
)
WHERE owner_thread_id IN (SELECT opened_thread_id FROM bcn_merged_dms);

UPDATE messages SET
    thread_id = (
        SELECT peer_thread_id FROM bcn_merged_dms
        WHERE bcn_merged_dms.opened_id = messages.channel_session_id
    ),
    target = (
        SELECT peer_target FROM bcn_merged_dms
        WHERE bcn_merged_dms.opened_id = messages.channel_session_id
    ),
    channel_session_id = (
        SELECT peer_id FROM bcn_merged_dms
        WHERE bcn_merged_dms.opened_id = messages.channel_session_id
    )
WHERE channel_session_id IN (SELECT opened_id FROM bcn_merged_dms);

DELETE FROM threads WHERE id IN (SELECT opened_thread_id FROM bcn_merged_dms);

DELETE FROM channel_sessions WHERE id IN (SELECT opened_id FROM bcn_merged_dms);

UPDATE channel_sessions SET provider_thread_id = (
    SELECT peer_thread_id FROM bcn_renamed_dms
    WHERE bcn_renamed_dms.opened_id = channel_sessions.id
)
WHERE id IN (SELECT opened_id FROM bcn_renamed_dms);

DROP TABLE bcn_merged_dms;

DROP TABLE bcn_renamed_dms;
