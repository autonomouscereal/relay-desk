-- Partial covering index for topic/channel message pagination driven from events.
-- Applied inside db.py apply_migrations() transaction wrapper, so do not use CONCURRENTLY.
CREATE INDEX IF NOT EXISTS events_thread_message_posted_idx
    ON agent_coordination.events (thread_id, event_id)
    INCLUDE (message_id)
    WHERE message_id IS NOT NULL
      AND event_type IN ('MESSAGE_POSTED', 'CHANNEL_MESSAGE_POSTED');
