-- Additive, session-independent topic preferences and operation leases.
-- Existing thread IDs, messages, claims, event hashes and fence lineage remain.
CREATE TABLE agent_coordination.topic_resources (
    topic_id uuid NOT NULL REFERENCES agent_coordination.threads(thread_id),
    resource_key text NOT NULL CHECK (length(resource_key) BETWEEN 1 AND 512),
    PRIMARY KEY(topic_id, resource_key)
);
CREATE INDEX topic_resources_key_idx ON agent_coordination.topic_resources(resource_key, topic_id);
CREATE TABLE agent_coordination.topic_subscriptions (
    agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    topic_id uuid NOT NULL REFERENCES agent_coordination.threads(thread_id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(agent_id, topic_id)
);
CREATE TABLE agent_coordination.resource_operations (
    operation_id uuid PRIMARY KEY,
    topic_id uuid NOT NULL REFERENCES agent_coordination.threads(thread_id),
    owner_agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    capability_sha256 char(64) NOT NULL CHECK(capability_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX resource_operations_topic_idx ON agent_coordination.resource_operations(topic_id, operation_id);
CREATE TABLE agent_coordination.resource_leases (
    lease_id uuid PRIMARY KEY,
    operation_id uuid NOT NULL REFERENCES agent_coordination.resource_operations(operation_id),
    owner_agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    topic_id uuid NOT NULL REFERENCES agent_coordination.threads(thread_id),
    fencing_token bigint NOT NULL UNIQUE DEFAULT nextval('agent_coordination.fencing_token_seq'),
    status text NOT NULL DEFAULT 'active' CHECK(status IN ('active','released')),
    lease_expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    released_at timestamptz
);
CREATE INDEX resource_leases_live_idx ON agent_coordination.resource_leases(status, lease_expires_at);
CREATE INDEX resource_leases_operation_idx ON agent_coordination.resource_leases(operation_id, lease_id);
CREATE TABLE agent_coordination.resource_lease_items (
    lease_id uuid NOT NULL REFERENCES agent_coordination.resource_leases(lease_id),
    kind text NOT NULL CHECK(kind IN ('file','tcp','docker','git')),
    resource_key text NOT NULL,
    match_key text NOT NULL,
    mode text NOT NULL CHECK(mode IN ('exclusive','shared','read','write')),
    PRIMARY KEY(lease_id,resource_key)
);
CREATE INDEX resource_lease_items_match_idx ON agent_coordination.resource_lease_items(kind,match_key);

-- Stable discovery aliases preserve every UUID. These are grouping labels,
-- never access grants, identity bindings, or resource-control authority.
CREATE TABLE agent_coordination.topic_resource_seed_audit (
    source text PRIMARY KEY,
    source_rows bigint NOT NULL,
    overlength_rows bigint NOT NULL,
    invalid_rows bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO agent_coordination.topic_resources
    SELECT thread_id,'legacy/thread/'||thread_id::text FROM agent_coordination.threads;
INSERT INTO agent_coordination.topic_resources
    SELECT thread_id,'channel/'||kind||'/'||channel_key
    FROM agent_coordination.coordination_channels ON CONFLICT DO NOTHING;
INSERT INTO agent_coordination.topic_resources
    SELECT thread_id,'project/'||(metadata->>'project') FROM agent_coordination.threads
    WHERE jsonb_typeof(metadata->'project')='string'
      AND length(metadata->>'project') BETWEEN 1 AND 504
      AND (metadata->>'project') !~ '[[:cntrl:]]' ON CONFLICT DO NOTHING;
INSERT INTO agent_coordination.topic_resource_seed_audit
    SELECT 'project_metadata',count(*),
        count(*) FILTER(WHERE length(metadata->>'project')>504),
        count(*) FILTER(WHERE jsonb_typeof(metadata->'project')<>'string'
            OR length(metadata->>'project')=0 OR (metadata->>'project') ~ '[[:cntrl:]]')
    FROM agent_coordination.threads WHERE metadata ? 'project';
INSERT INTO agent_coordination.topic_resources
    SELECT DISTINCT t.thread_id,'runtime/'||rc.kind||'/'||rc.resource_key
    FROM agent_coordination.resource_claims rc
    JOIN agent_coordination.claim_sets cs USING(claim_set_id)
    JOIN agent_coordination.tasks t USING(task_id)
    WHERE length('runtime/'||rc.kind||'/'||rc.resource_key)<=512
      AND rc.resource_key !~ '[[:cntrl:]]' ON CONFLICT DO NOTHING;
INSERT INTO agent_coordination.topic_resource_seed_audit
    SELECT 'legacy_claim_resources',count(*),
        count(*) FILTER(WHERE length('runtime/'||kind||'/'||resource_key)>512),
        count(*) FILTER(WHERE resource_key ~ '[[:cntrl:]]')
    FROM agent_coordination.resource_claims;

CREATE FUNCTION agent_coordination.seed_topic_aliases() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='threads' THEN
        INSERT INTO agent_coordination.topic_resources VALUES(NEW.thread_id,'legacy/thread/'||NEW.thread_id::text) ON CONFLICT DO NOTHING;
    ELSE
        INSERT INTO agent_coordination.topic_resources VALUES(NEW.thread_id,'channel/'||NEW.kind||'/'||NEW.channel_key) ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER threads_seed_topic_alias AFTER INSERT ON agent_coordination.threads
    FOR EACH ROW EXECUTE FUNCTION agent_coordination.seed_topic_aliases();
CREATE TRIGGER channels_seed_topic_alias AFTER INSERT ON agent_coordination.coordination_channels
    FOR EACH ROW EXECUTE FUNCTION agent_coordination.seed_topic_aliases();

-- Topics include the existing typed channels. Ordinary conversation is now
-- permitted in those same histories; legacy /channels handlers retain their
-- narrower request contract. No client marker grants membership or authority.
CREATE OR REPLACE FUNCTION agent_coordination.validate_channel_message()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE members text[]; channel_kind text;
BEGIN
    SELECT c.kind,t.participants INTO channel_kind,members
    FROM agent_coordination.coordination_channels c
    JOIN agent_coordination.threads t USING(thread_id)
    WHERE c.thread_id=NEW.thread_id;
    IF NOT FOUND THEN RETURN NEW; END IF;
    IF channel_kind='global' THEN
        SELECT array_agg(agent_id ORDER BY agent_id) INTO members
        FROM agent_coordination.agents WHERE enabled;
    END IF;
    IF NOT NEW.sender_agent_id=ANY(COALESCE(members,ARRAY[]::text[]))
       OR NOT NEW.recipients <@ COALESCE(members,ARRAY[]::text[])
       OR length(NEW.body)>100000
       OR NEW.payload->'execution_authority' IS DISTINCT FROM 'false'::jsonb THEN
        RAISE EXCEPTION 'Topic membership or non-executable message contract violated' USING ERRCODE='23514';
    END IF;
    IF NEW.reply_to IS NOT NULL AND NOT EXISTS(
        SELECT 1 FROM agent_coordination.messages m WHERE m.message_id=NEW.reply_to
        AND m.thread_id=NEW.thread_id
        AND (m.sender_agent_id=NEW.sender_agent_id OR NEW.sender_agent_id=ANY(m.recipients))) THEN
        RAISE EXCEPTION 'Topic reply must reference a visible message in the same topic' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
