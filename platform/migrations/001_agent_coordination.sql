CREATE SCHEMA IF NOT EXISTS agent_coordination;

CREATE TABLE IF NOT EXISTS agent_coordination.schema_migrations (
    migration_name text PRIMARY KEY,
    sha256 char(64) NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS agent_coordination.agents (
    agent_id text PRIMARY KEY,
    display_name text NOT NULL,
    system text NOT NULL,
    capabilities jsonb NOT NULL DEFAULT '[]'::jsonb,
    constraints jsonb NOT NULL DEFAULT '[]'::jsonb,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (agent_id ~ '^[a-z0-9][a-z0-9._-]{0,63}$')
);

CREATE TABLE IF NOT EXISTS agent_coordination.agent_tokens (
    token_id uuid PRIMARY KEY,
    agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    token_sha256 char(64) NOT NULL UNIQUE,
    scopes text[] NOT NULL DEFAULT ARRAY['agent']::text[],
    active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_at timestamptz
);

CREATE TABLE IF NOT EXISTS agent_coordination.sessions (
    session_id uuid PRIMARY KEY,
    agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    client_version text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_heartbeat_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at timestamptz
);
CREATE INDEX IF NOT EXISTS sessions_agent_presence_idx
    ON agent_coordination.sessions(agent_id, last_heartbeat_at DESC)
    WHERE ended_at IS NULL;

CREATE TABLE IF NOT EXISTS agent_coordination.threads (
    thread_id uuid PRIMARY KEY,
    title text NOT NULL,
    created_by text NOT NULL,
    participants text[] NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS threads_created_idx
    ON agent_coordination.threads(created_at DESC);

CREATE TABLE IF NOT EXISTS agent_coordination.messages (
    message_id uuid PRIMARY KEY,
    thread_id uuid NOT NULL REFERENCES agent_coordination.threads(thread_id),
    sender_agent_id text NOT NULL,
    sender_session_id uuid REFERENCES agent_coordination.sessions(session_id),
    recipients text[] NOT NULL,
    type text NOT NULL,
    body text NOT NULL,
    reply_to uuid REFERENCES agent_coordination.messages(message_id),
    requires_ack boolean NOT NULL DEFAULT false,
    priority text NOT NULL DEFAULT 'normal',
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    artifacts uuid[] NOT NULL DEFAULT ARRAY[]::uuid[],
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (priority IN ('low', 'normal', 'high', 'urgent'))
);
CREATE INDEX IF NOT EXISTS messages_thread_created_idx
    ON agent_coordination.messages(thread_id, created_at, message_id);
CREATE INDEX IF NOT EXISTS messages_recipient_gin_idx
    ON agent_coordination.messages USING gin(recipients);

CREATE TABLE IF NOT EXISTS agent_coordination.message_acks (
    message_id uuid NOT NULL REFERENCES agent_coordination.messages(message_id),
    agent_id text NOT NULL,
    session_id uuid REFERENCES agent_coordination.sessions(session_id),
    disposition text NOT NULL,
    note text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (message_id, agent_id),
    CHECK (disposition = 'received')
);

CREATE TABLE IF NOT EXISTS agent_coordination.tasks (
    task_id uuid PRIMARY KEY,
    thread_id uuid NOT NULL REFERENCES agent_coordination.threads(thread_id),
    title text NOT NULL,
    goal text NOT NULL,
    coordinator_agent_id text NOT NULL,
    assignees text[] NOT NULL,
    scope jsonb NOT NULL,
    acceptance_criteria jsonb NOT NULL,
    priority text NOT NULL DEFAULT 'normal',
    state text NOT NULL DEFAULT 'proposed',
    version integer NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (priority IN ('low', 'normal', 'high', 'urgent')),
    CHECK (state IN ('proposed', 'accepted', 'claimed', 'in_progress',
        'review_ready', 'verified', 'complete', 'blocked', 'cancelled',
        'failed', 'needs_reconciliation')),
    CHECK (version > 0)
);
CREATE INDEX IF NOT EXISTS tasks_state_updated_idx
    ON agent_coordination.tasks(state, updated_at DESC);
CREATE INDEX IF NOT EXISTS tasks_assignees_gin_idx
    ON agent_coordination.tasks USING gin(assignees);

CREATE TABLE IF NOT EXISTS agent_coordination.task_transitions (
    transition_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES agent_coordination.tasks(task_id),
    from_state text NOT NULL,
    to_state text NOT NULL,
    version integer NOT NULL,
    actor_agent_id text NOT NULL,
    actor_session_id uuid REFERENCES agent_coordination.sessions(session_id),
    reason text NOT NULL DEFAULT '',
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (task_id, version)
);

CREATE SEQUENCE IF NOT EXISTS agent_coordination.fencing_token_seq AS bigint;

CREATE TABLE IF NOT EXISTS agent_coordination.claim_sets (
    claim_set_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES agent_coordination.tasks(task_id),
    owner_agent_id text NOT NULL,
    owner_session_id uuid NOT NULL REFERENCES agent_coordination.sessions(session_id),
    fencing_token bigint NOT NULL UNIQUE DEFAULT nextval('agent_coordination.fencing_token_seq'),
    status text NOT NULL DEFAULT 'active',
    lease_expires_at timestamptz NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    renewed_at timestamptz,
    released_at timestamptz,
    release_reason text,
    recovery_requested_at timestamptz,
    recovery_reason text,
    CHECK (status IN ('active', 'recovery_requested', 'released'))
);
CREATE INDEX IF NOT EXISTS claim_sets_status_lease_idx
    ON agent_coordination.claim_sets(status, lease_expires_at);
CREATE INDEX IF NOT EXISTS claim_sets_task_idx
    ON agent_coordination.claim_sets(task_id, status);

CREATE TABLE IF NOT EXISTS agent_coordination.resource_claims (
    resource_claim_id uuid PRIMARY KEY,
    claim_set_id uuid NOT NULL REFERENCES agent_coordination.claim_sets(claim_set_id),
    kind text NOT NULL,
    resource_key text NOT NULL,
    match_key text NOT NULL,
    mode text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (claim_set_id, resource_key),
    CHECK (kind IN ('file', 'tcp', 'docker', 'git')),
    CHECK (mode IN ('exclusive', 'shared', 'read', 'write'))
);
CREATE INDEX IF NOT EXISTS resource_claims_lookup_idx
    ON agent_coordination.resource_claims(kind, match_key);

CREATE TABLE IF NOT EXISTS agent_coordination.artifacts (
    artifact_id uuid PRIMARY KEY,
    revision_of uuid REFERENCES agent_coordination.artifacts(artifact_id),
    lineage_root uuid NOT NULL,
    revision integer NOT NULL,
    owner_agent_id text NOT NULL,
    owner_session_id uuid REFERENCES agent_coordination.sessions(session_id),
    task_id uuid REFERENCES agent_coordination.tasks(task_id),
    name text NOT NULL,
    uri text,
    media_type text NOT NULL,
    byte_length bigint NOT NULL,
    sha256 char(64) NOT NULL,
    content bytea,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (lineage_root, revision),
    CHECK (revision > 0),
    CHECK (byte_length >= 0),
    CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (content IS NULL OR octet_length(content) = byte_length)
);
CREATE INDEX IF NOT EXISTS artifacts_task_created_idx
    ON agent_coordination.artifacts(task_id, created_at DESC);
CREATE INDEX IF NOT EXISTS artifacts_hash_idx
    ON agent_coordination.artifacts(sha256);

CREATE TABLE IF NOT EXISTS agent_coordination.approvals (
    approval_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES agent_coordination.tasks(task_id),
    requested_by text NOT NULL,
    requested_session_id uuid REFERENCES agent_coordination.sessions(session_id),
    action text NOT NULL,
    target text NOT NULL,
    scope_hash char(64) NOT NULL,
    risk text NOT NULL,
    expires_at timestamptz NOT NULL,
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb,
    status text NOT NULL DEFAULT 'pending',
    decided_by text,
    decision_reason text,
    decision_evidence jsonb,
    decided_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (scope_hash ~ '^[0-9a-f]{64}$'),
    CHECK (risk IN ('low', 'medium', 'high', 'critical')),
    CHECK (status IN ('pending', 'approved', 'rejected', 'expired'))
);
CREATE INDEX IF NOT EXISTS approvals_status_expiry_idx
    ON agent_coordination.approvals(status, expires_at);

CREATE TABLE IF NOT EXISTS agent_coordination.events (
    event_id bigserial PRIMARY KEY,
    event_uuid uuid NOT NULL UNIQUE,
    schema_version integer NOT NULL DEFAULT 1,
    protocol_version text NOT NULL DEFAULT 'ACP/1.0',
    event_type text NOT NULL,
    idempotency_key text NOT NULL,
    actor_agent_id text NOT NULL,
    actor_session_id uuid,
    thread_id uuid,
    task_id uuid,
    message_id uuid,
    claim_set_id uuid,
    artifact_id uuid,
    approval_id uuid,
    correlation_id uuid NOT NULL,
    causation_id uuid,
    recipients text[] NOT NULL DEFAULT ARRAY[]::text[],
    ack_required boolean NOT NULL DEFAULT false,
    payload jsonb NOT NULL,
    occurred_at timestamptz NOT NULL,
    previous_event_hash char(64) NOT NULL,
    event_hash char(64) NOT NULL UNIQUE,
    CHECK (previous_event_hash ~ '^[0-9a-f]{64}$'),
    CHECK (event_hash ~ '^[0-9a-f]{64}$')
);
CREATE INDEX IF NOT EXISTS events_thread_cursor_idx
    ON agent_coordination.events(thread_id, event_id);
CREATE INDEX IF NOT EXISTS events_task_cursor_idx
    ON agent_coordination.events(task_id, event_id);
CREATE INDEX IF NOT EXISTS events_actor_cursor_idx
    ON agent_coordination.events(actor_agent_id, event_id);
CREATE INDEX IF NOT EXISTS events_message_idx
    ON agent_coordination.events(message_id, event_id);

CREATE TABLE IF NOT EXISTS agent_coordination.idempotency_records (
    actor_key text NOT NULL,
    idempotency_key text NOT NULL,
    request_sha256 char(64) NOT NULL,
    response_status integer NOT NULL,
    response_body jsonb NOT NULL,
    event_id bigint REFERENCES agent_coordination.events(event_id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (actor_key, idempotency_key),
    CHECK (request_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE OR REPLACE FUNCTION agent_coordination.reject_immutable_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'immutable rows cannot be updated or deleted';
END;
$$;

DROP TRIGGER IF EXISTS events_are_immutable ON agent_coordination.events;
CREATE TRIGGER events_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.events
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();

DROP TRIGGER IF EXISTS artifacts_are_immutable ON agent_coordination.artifacts;
CREATE TRIGGER artifacts_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.artifacts
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();

DROP TRIGGER IF EXISTS messages_are_immutable ON agent_coordination.messages;
CREATE TRIGGER messages_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.messages
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();

DROP TRIGGER IF EXISTS task_transitions_are_immutable ON agent_coordination.task_transitions;
CREATE TRIGGER task_transitions_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.task_transitions
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();
