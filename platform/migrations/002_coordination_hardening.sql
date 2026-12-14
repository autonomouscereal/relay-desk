CREATE TABLE IF NOT EXISTS agent_coordination.task_acceptances (
    task_id uuid NOT NULL REFERENCES agent_coordination.tasks(task_id),
    proposal_version integer NOT NULL,
    agent_id text NOT NULL REFERENCES agent_coordination.agents(agent_id),
    session_id uuid NOT NULL REFERENCES agent_coordination.sessions(session_id),
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (task_id, proposal_version, agent_id),
    CHECK (proposal_version > 0)
);

ALTER TABLE agent_coordination.claim_sets
    ADD COLUMN IF NOT EXISTS recovery_requested_by text,
    ADD COLUMN IF NOT EXISTS recovery_requested_session_id uuid
        REFERENCES agent_coordination.sessions(session_id),
    ADD COLUMN IF NOT EXISTS recovery_decision text,
    ADD COLUMN IF NOT EXISTS recovery_decided_by text,
    ADD COLUMN IF NOT EXISTS recovery_decided_at timestamptz,
    ADD COLUMN IF NOT EXISTS recovery_decision_reason text,
    ADD COLUMN IF NOT EXISTS recovery_decision_evidence jsonb,
    ADD COLUMN IF NOT EXISTS fencing_barrier bigint;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'claim_sets_recovery_decision_check'
          AND conrelid = 'agent_coordination.claim_sets'::regclass
    ) THEN
        ALTER TABLE agent_coordination.claim_sets
            ADD CONSTRAINT claim_sets_recovery_decision_check
            CHECK (recovery_decision IS NULL OR recovery_decision IN ('approved', 'rejected'));
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'claim_sets_fencing_barrier_check'
          AND conrelid = 'agent_coordination.claim_sets'::regclass
    ) THEN
        ALTER TABLE agent_coordination.claim_sets
            ADD CONSTRAINT claim_sets_fencing_barrier_check
            CHECK (fencing_barrier IS NULL OR fencing_barrier > fencing_token);
    END IF;
END;
$$;

DROP TRIGGER IF EXISTS task_acceptances_are_immutable
    ON agent_coordination.task_acceptances;
CREATE TRIGGER task_acceptances_are_immutable
BEFORE UPDATE OR DELETE ON agent_coordination.task_acceptances
FOR EACH ROW EXECUTE FUNCTION agent_coordination.reject_immutable_change();
