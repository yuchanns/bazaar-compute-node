DELETE FROM runtime_events
WHERE event_name = 'codex.turn.progress'
  AND (
      json_extract(metadata_json, '$.provider_method') = 'turn/progress'
      OR (
          json_extract(metadata_json, '$.provider_method') LIKE 'item/%'
          AND json_extract(metadata_json, '$.provider_method') NOT IN (
              'item/started',
              'item/completed',
              'item/autoApprovalReview/started',
              'item/autoApprovalReview/completed'
          )
      )
  );
