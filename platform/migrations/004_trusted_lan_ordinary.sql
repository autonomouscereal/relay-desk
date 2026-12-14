-- Opt-in trusted-LAN ordinary workflow attribution; NOT client authentication.
-- This migration grants no DB roles and changes no existing session/token rows.
CREATE TABLE IF NOT EXISTS agent_coordination.lan_session_attribution (
    session_id uuid PRIMARY KEY REFERENCES agent_coordination.sessions(session_id),
    declared_agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    source_ip inet NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER lan_session_attribution_is_immutable BEFORE UPDATE OR DELETE
    ON agent_coordination.lan_session_attribution FOR EACH ROW
    EXECUTE FUNCTION agent_coordination.reject_immutable_change();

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

    -- Explicit, transaction-scoped trusted-LAN policy. No client token is
    -- invented and no existing token-bound session is converted.
    IF current_setting('agent_coordination.lan_trusted_ordinary',true) = 'on'
       AND EXISTS (
         SELECT 1 FROM agent_coordination.sessions s
         JOIN agent_coordination.lan_session_attribution l USING(session_id)
         WHERE s.session_id=NEW.session_id AND s.agent_id=NEW.agent_id
           AND l.declared_agent_id=NEW.agent_id AND s.auth_token_id IS NULL
           AND s.session_kind='legacy' AND s.ended_at IS NULL
           AND host(l.source_ip)=current_setting('agent_coordination.lan_source_ip',true)
       ) THEN
        RETURN NEW;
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
