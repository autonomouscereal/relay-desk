ALTER TABLE agent_coordination.agent_tokens
    DROP CONSTRAINT IF EXISTS agent_tokens_session_scope_check;

-- Tokens issued before v5 were the attended agent credentials.  Upgrade those
-- credentials without changing explicitly scoped dispatcher/admin tokens.
UPDATE agent_coordination.agent_tokens
SET scopes = ARRAY['interactive']::text[]
WHERE scopes = ARRAY['agent']::text[];

ALTER TABLE agent_coordination.agent_tokens
    ALTER COLUMN scopes SET DEFAULT ARRAY['interactive']::text[];

ALTER TABLE agent_coordination.agent_tokens
    ADD CONSTRAINT agent_tokens_session_scope_check
    CHECK (
        scopes = ARRAY['interactive']::text[]
        OR scopes = ARRAY['dispatcher']::text[]
    );

ALTER TABLE agent_coordination.sessions
    ADD COLUMN IF NOT EXISTS auth_token_id uuid
        REFERENCES agent_coordination.agent_tokens(token_id),
    ADD COLUMN IF NOT EXISTS session_kind text NOT NULL DEFAULT 'legacy';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'sessions_session_kind_check'
          AND conrelid = 'agent_coordination.sessions'::regclass
    ) THEN
        ALTER TABLE agent_coordination.sessions
            ADD CONSTRAINT sessions_session_kind_check
            CHECK (session_kind IN ('legacy', 'interactive', 'dispatcher'));
    END IF;
END;
$$;

-- Existing sessions cannot be safely attributed to the exact credential that
-- created them.  They remain usable for non-authoritative coordination only;
-- a new token-bound session is required for v5 authority.
UPDATE agent_coordination.sessions
SET session_kind = 'legacy', auth_token_id = NULL
WHERE auth_token_id IS NULL;

CREATE INDEX IF NOT EXISTS sessions_token_active_idx
    ON agent_coordination.sessions(auth_token_id, session_id)
    WHERE ended_at IS NULL;

CREATE OR REPLACE FUNCTION agent_coordination.valid_tool_classes(items text[])
RETURNS boolean
LANGUAGE sql
IMMUTABLE
STRICT
AS $$
    SELECT cardinality(items) BETWEEN 1 AND 64
       AND array_position(items, NULL) IS NULL
       AND NOT EXISTS (
           SELECT 1
           FROM unnest(items) AS entry(value)
           WHERE value !~ '^[a-z][a-z0-9_.:-]{0,63}$'
       )
       AND cardinality(items) = (
           SELECT count(DISTINCT value)
           FROM unnest(items) AS entry(value)
       )
       AND items = ARRAY(
           SELECT value
           FROM unnest(items) AS entry(value)
           ORDER BY value
       );
$$;

CREATE TABLE IF NOT EXISTS agent_coordination.collaboration_windows (
    window_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES agent_coordination.tasks(task_id),
    task_version integer NOT NULL,
    acceptance_proposal_version integer NOT NULL,
    task_scope_sha256 char(64) NOT NULL,
    assignees text[] NOT NULL,
    requested_by_agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    requested_by_session_id uuid NOT NULL REFERENCES agent_coordination.sessions(session_id),
    duration_seconds integer NOT NULL,
    liveness_seconds integer NOT NULL,
    tool_classes text[] NOT NULL,
    reason text NOT NULL,
    lifecycle_state text NOT NULL DEFAULT 'pending',
    attestation_deadline_at timestamptz NOT NULL,
    activated_at timestamptz,
    expires_at timestamptz,
    revoked_at timestamptz,
    revoked_by_agent_id text,
    revoked_by_session_id uuid REFERENCES agent_coordination.sessions(session_id),
    revoke_reason text,
    closed_at timestamptz,
    close_reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (task_version > 0),
    CHECK (
        acceptance_proposal_version > 0
        AND acceptance_proposal_version < task_version
    ),
    CHECK (task_scope_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (cardinality(assignees) = 2),
    CHECK (array_position(assignees, NULL) IS NULL),
    CHECK (assignees[1] <> assignees[2]),
    CHECK (duration_seconds BETWEEN 5 AND 900),
    CHECK (liveness_seconds BETWEEN 5 AND 3600),
    CHECK (agent_coordination.valid_tool_classes(tool_classes)),
    CHECK (lifecycle_state IN ('pending', 'armed', 'revoked', 'closed')),
    CHECK (attestation_deadline_at > created_at),
    CHECK (attestation_deadline_at <= created_at + interval '120 seconds'),
    CHECK (
        (activated_at IS NULL AND expires_at IS NULL)
        OR (
            activated_at IS NOT NULL
            AND expires_at IS NOT NULL
            AND expires_at > activated_at
            AND expires_at <= activated_at + interval '900 seconds'
        )
    ),
    CHECK (
        lifecycle_state <> 'armed'
        OR (activated_at IS NOT NULL AND expires_at IS NOT NULL)
    ),
    CHECK (
        lifecycle_state <> 'revoked'
        OR (revoked_at IS NOT NULL AND revoked_by_agent_id IS NOT NULL)
    ),
    CHECK (
        lifecycle_state <> 'closed'
        OR (closed_at IS NOT NULL AND close_reason IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS collaboration_windows_task_created_idx
    ON agent_coordination.collaboration_windows(task_id, created_at DESC);
CREATE INDEX IF NOT EXISTS collaboration_windows_lifecycle_expiry_idx
    ON agent_coordination.collaboration_windows(lifecycle_state, expires_at);

CREATE OR REPLACE FUNCTION agent_coordination.validate_collaboration_window()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    current_task_version integer;
    current_task_state text;
    current_assignees text[];
    accepted_agents text[];
    accepted_transition_exists boolean;
BEGIN
    SELECT t.version, t.state, ARRAY(
        SELECT DISTINCT value
        FROM unnest(t.assignees) AS entry(value)
        ORDER BY value
    )
    INTO current_task_version, current_task_state, current_assignees
    FROM agent_coordination.tasks t
    WHERE t.task_id = NEW.task_id;

    SELECT ARRAY(
        SELECT ta.agent_id
        FROM agent_coordination.task_acceptances ta
        WHERE ta.task_id = NEW.task_id
          AND ta.proposal_version = NEW.acceptance_proposal_version
        ORDER BY ta.agent_id
    )
    INTO accepted_agents;

    SELECT EXISTS(
        SELECT 1
        FROM agent_coordination.task_transitions tt
        WHERE tt.task_id = NEW.task_id
          AND tt.to_state = 'accepted'
          AND tt.version = NEW.acceptance_proposal_version + 1
          AND NOT EXISTS (
              SELECT 1
              FROM agent_coordination.task_transitions reset_transition
              WHERE reset_transition.task_id = NEW.task_id
                AND reset_transition.version > tt.version
                AND reset_transition.version <= NEW.task_version
                AND reset_transition.to_state IN (
                    'proposed', 'needs_reconciliation'
                )
          )
    )
    INTO accepted_transition_exists;

    IF current_task_version IS DISTINCT FROM NEW.task_version
       OR current_task_state <> 'in_progress'
       OR current_assignees IS DISTINCT FROM NEW.assignees
       OR accepted_agents IS DISTINCT FROM NEW.assignees
       OR accepted_transition_exists IS NOT TRUE THEN
        RAISE EXCEPTION 'window requires the current exact task assignees and acceptances'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS collaboration_window_is_accepted
    ON agent_coordination.collaboration_windows;
CREATE TRIGGER collaboration_window_is_accepted
BEFORE INSERT ON agent_coordination.collaboration_windows
FOR EACH ROW EXECUTE FUNCTION agent_coordination.validate_collaboration_window();

CREATE TABLE IF NOT EXISTS agent_coordination.collaboration_window_attestations (
    window_id uuid NOT NULL
        REFERENCES agent_coordination.collaboration_windows(window_id),
    agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    session_id uuid NOT NULL REFERENCES agent_coordination.sessions(session_id),
    direct_user_prompt_sha256 char(64) NOT NULL,
    authorization_sha256 char(64) NOT NULL,
    attested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (window_id, agent_id),
    UNIQUE (window_id, session_id),
    UNIQUE (window_id, authorization_sha256),
    CHECK (direct_user_prompt_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (authorization_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE INDEX IF NOT EXISTS collaboration_attestations_session_idx
    ON agent_coordination.collaboration_window_attestations(session_id, attested_at DESC);

CREATE OR REPLACE FUNCTION agent_coordination.validate_collaboration_attestation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    expected_assignees text[];
    session_agent_id text;
    stored_session_kind text;
    session_ended_at timestamptz;
    token_agent_id text;
    token_active boolean;
    token_scopes text[];
BEGIN
    SELECT assignees
    INTO expected_assignees
    FROM agent_coordination.collaboration_windows
    WHERE window_id = NEW.window_id;

    IF expected_assignees IS NULL OR NOT (NEW.agent_id = ANY(expected_assignees)) THEN
        RAISE EXCEPTION 'attestor must be a collaboration-window assignee'
            USING ERRCODE = '23514';
    END IF;

    SELECT s.agent_id, s.session_kind, s.ended_at,
           tok.agent_id, tok.active, tok.scopes
    INTO session_agent_id, stored_session_kind, session_ended_at,
         token_agent_id, token_active, token_scopes
    FROM agent_coordination.sessions s
    JOIN agent_coordination.agent_tokens tok ON tok.token_id = s.auth_token_id
    WHERE s.session_id = NEW.session_id;

    IF session_agent_id IS NULL
       OR session_agent_id <> NEW.agent_id
       OR stored_session_kind <> 'interactive'
       OR session_ended_at IS NOT NULL
       OR token_agent_id <> NEW.agent_id
       OR token_active IS NOT TRUE
       OR token_scopes <> ARRAY['interactive']::text[] THEN
        RAISE EXCEPTION 'attestation requires the assignee token-bound interactive session'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS collaboration_attestation_is_authorized
    ON agent_coordination.collaboration_window_attestations;
CREATE TRIGGER collaboration_attestation_is_authorized
BEFORE INSERT ON agent_coordination.collaboration_window_attestations
FOR EACH ROW EXECUTE FUNCTION agent_coordination.validate_collaboration_attestation();

DROP TRIGGER IF EXISTS collaboration_attestations_are_immutable
    ON agent_coordination.collaboration_window_attestations;
CREATE TRIGGER collaboration_attestations_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.collaboration_window_attestations
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();
