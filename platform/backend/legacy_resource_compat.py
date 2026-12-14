"""Retire expired legacy reservations only when a conflicting resource is used.

Callers hold agent_coordination:resource_claims before any row locks. Historical
rows and original fences remain intact; an audited higher barrier ends authority.
"""
from .db import EventSpec, emit_event
from .errors import ApiError
from .validation import resources_overlap, modes_conflict


async def retire_expired_legacy(connection, resources, actor_agent_id, key):
    rows = await connection.fetch("""
        SELECT cs.claim_set_id, cs.task_id, cs.owner_agent_id, cs.fencing_token,
               t.thread_id, t.assignees, rc.kind, rc.resource_key, rc.match_key, rc.mode
        FROM agent_coordination.claim_sets cs
        JOIN agent_coordination.tasks t USING(task_id)
        JOIN agent_coordination.resource_claims rc USING(claim_set_id)
        WHERE cs.status IN ('active','recovery_requested')
          AND cs.lease_expires_at <= clock_timestamp()
        ORDER BY cs.claim_set_id, rc.resource_key
        FOR UPDATE OF cs
    """)
    selected = {}
    for row in rows:
        held = {"kind": row["kind"], "key": row["resource_key"],
                "match_key": row["match_key"], "mode": row["mode"]}
        if any(resources_overlap(requested, held)
               and modes_conflict(requested["mode"], held["mode"]) for requested in resources):
            selected[row["claim_set_id"]] = row
    barriers = []
    for claim_id, row in selected.items():
        barrier = await connection.fetchval("SELECT nextval('agent_coordination.fencing_token_seq')")
        if barrier <= row["fencing_token"]:
            raise ApiError(503, "fencing_barrier_unavailable", "A higher recovery fence is required")
        changed = await connection.fetchval("""
            UPDATE agent_coordination.claim_sets
            SET status='released', released_at=clock_timestamp(), fencing_barrier=$2,
                release_reason='Expired legacy reservation retired for topic/resource coordination'
            WHERE claim_set_id=$1 AND status IN ('active','recovery_requested')
              AND lease_expires_at <= clock_timestamp()
            RETURNING claim_set_id
        """, claim_id, barrier)
        if changed is None:
            raise ApiError(409, "legacy_claim_changed", "Legacy resource ownership changed")
        await emit_event(connection, EventSpec(
            event_type="LEGACY_CLAIM_EXPIRED", actor_agent_id=actor_agent_id,
            actor_session_id=None, idempotency_key=key, thread_id=row["thread_id"],
            task_id=row["task_id"], claim_set_id=claim_id,
            recipients=list(dict.fromkeys([row["owner_agent_id"], *row["assignees"]])),
            payload={"previous_fencing_token": row["fencing_token"],
                     "fencing_barrier": barrier, "reason": "topic_resource_expired_claim_retirement",
                     "resources_released": True, "original_session_inherited": False}))
        barriers.append({"claim_set_id": str(claim_id), "fencing_barrier": barrier})
    return barriers
