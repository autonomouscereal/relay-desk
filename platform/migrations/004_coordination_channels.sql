CREATE TABLE IF NOT EXISTS agent_coordination.coordination_channels (
    thread_id uuid PRIMARY KEY,
    kind text NOT NULL,
    channel_key text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT coordination_channels_thread_fk
        FOREIGN KEY (thread_id)
        REFERENCES agent_coordination.threads(thread_id)
        ON DELETE RESTRICT,
    UNIQUE (kind, channel_key),
    CHECK (kind IN ('global', 'project')),
    CHECK (
        (kind = 'global' AND channel_key = 'lobby')
        OR (
            kind = 'project'
            AND channel_key ~ '^[a-z0-9][a-z0-9._:/-]{0,127}$'
        )
    )
);

CREATE INDEX IF NOT EXISTS coordination_channels_kind_key_idx
    ON agent_coordination.coordination_channels(kind, channel_key);

CREATE OR REPLACE FUNCTION agent_coordination.reject_task_on_channel()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM agent_coordination.coordination_channels channel
        WHERE channel.thread_id = NEW.thread_id
    ) THEN
        RAISE EXCEPTION 'tasks cannot be created on coordination channels'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS tasks_require_ordinary_thread
    ON agent_coordination.tasks;
CREATE TRIGGER tasks_require_ordinary_thread
BEFORE INSERT OR UPDATE OF thread_id ON agent_coordination.tasks
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_task_on_channel();

CREATE OR REPLACE FUNCTION agent_coordination.validate_channel_message()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    stored_kind text;
    stored_key text;
    stored_participants text[];
    expected_recipients text[];
BEGIN
    SELECT channel.kind, channel.channel_key, thread.participants
    INTO stored_kind, stored_key, stored_participants
    FROM agent_coordination.coordination_channels channel
    JOIN agent_coordination.threads thread USING (thread_id)
    WHERE channel.thread_id = NEW.thread_id;

    IF NOT FOUND THEN
        RETURN NEW;
    END IF;

    IF NEW.type NOT IN ('ANNOUNCEMENT', 'REFERRAL', 'QUESTION', 'STATUS')
       OR char_length(NEW.body) > 2000
       OR NEW.requires_ack IS DISTINCT FROM false
       OR NEW.priority <> 'normal'
       OR NEW.reply_to IS NOT NULL
       OR cardinality(NEW.artifacts) <> 0
       OR NEW.payload -> 'channel_message' IS DISTINCT FROM 'true'::jsonb
       OR NEW.payload -> 'execution_authority' IS DISTINCT FROM 'false'::jsonb
       OR NEW.payload ->> 'channel_kind' IS DISTINCT FROM stored_kind
       OR NEW.payload ->> 'channel_key' IS DISTINCT FROM stored_key
       OR EXISTS (
           SELECT 1
           FROM jsonb_object_keys(NEW.payload) AS payload_entry(key)
           WHERE payload_entry.key NOT IN (
               'channel_message', 'execution_authority',
               'channel_kind', 'channel_key',
               'target_thread_id', 'target_task_id'
           )
       )
       OR (
           NEW.type <> 'REFERRAL'
           AND (
               NEW.payload ? 'target_thread_id'
               OR NEW.payload ? 'target_task_id'
           )
       )
       OR (
           NEW.type = 'REFERRAL'
           AND (
               NOT (NEW.payload ? 'target_thread_id')
               OR NEW.payload ->> 'target_thread_id'
                  !~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
               OR (
                   NEW.payload ? 'target_task_id'
                   AND NEW.payload ->> 'target_task_id'
                       !~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
               )
           )
       ) THEN
        RAISE EXCEPTION 'invalid non-authoritative coordination channel message'
            USING ERRCODE = '23514';
    END IF;

    IF stored_kind = 'global' THEN
        SELECT ARRAY(
            SELECT agent.agent_id
            FROM agent_coordination.agents agent
            WHERE agent.enabled = true
              AND agent.agent_id <> NEW.sender_agent_id
            ORDER BY agent.agent_id
        ) INTO expected_recipients;
    ELSE
        SELECT ARRAY(
            SELECT agent.agent_id
            FROM agent_coordination.agents agent
            WHERE agent.enabled = true
              AND agent.agent_id = ANY(stored_participants)
              AND agent.agent_id <> NEW.sender_agent_id
            ORDER BY agent.agent_id
        ) INTO expected_recipients;
    END IF;

    IF NEW.recipients IS DISTINCT FROM expected_recipients THEN
        RAISE EXCEPTION 'channel recipients must be computed by the server'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS channel_messages_are_server_validated
    ON agent_coordination.messages;
CREATE TRIGGER channel_messages_are_server_validated
BEFORE INSERT ON agent_coordination.messages
FOR EACH ROW EXECUTE FUNCTION agent_coordination.validate_channel_message();

DROP TRIGGER IF EXISTS coordination_channels_are_immutable
    ON agent_coordination.coordination_channels;
CREATE TRIGGER coordination_channels_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.coordination_channels
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();

-- This repository uses checksum-protected forward migrations. A deliberate
-- rollback must first run the previous application version, then drop
-- channel_messages_are_server_validated and tasks_require_ordinary_thread,
-- their two functions, and finally coordination_channels. ON DELETE RESTRICT
-- intentionally prevents a channel thread from disappearing behind an
-- immutable registry entry; ordinary thread deletion remains unchanged.
