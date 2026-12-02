UPDATE channel_sessions
SET channel_identity = SUBSTR(
    provider_thread_id, 10, INSTR(SUBSTR(provider_thread_id, 10), ':') - 1
)
WHERE channel_identity IS NULL
  AND (
    (channel = 'telegram' AND provider_thread_id LIKE 'telegram:%')
    OR (channel = 'lark' AND provider_thread_id LIKE 'lark:bot:%')
  )
  AND INSTR(SUBSTR(provider_thread_id, 10), ':') > 1;
