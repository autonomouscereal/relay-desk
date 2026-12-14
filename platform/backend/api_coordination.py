"""Messages, tasks, and fenced resource-claim HTTP handlers."""

from __future__ import annotations

import uuid
from typing import Any, Mapping

from aiohttp import web

from .api_channels import reject_channel_use
from .auth import (
    AuthContext,
    auth_context,
    require_admin,
    require_interactive_or_admin,
    require_interactive_session,
)
from .config import Config
from .db import Database, EventSpec, emit_event, jsonable
from .errors import ApiError, success
from .mutation import execute_mutation, mutation_failure, mutation_success
from .validation import (
    bool_field,
    canonical_resource,
    enum_field,
    int_field,
    json_body,
    json_field,
    modes_conflict,
    object_field,
    path_uuid,
    query_int,
    require_only,
    resources_overlap,
    string_field,
    string_list_field,
    uuid_field,
    uuid_list_field,
    uuid_value,
    validate_agent_id,
)

MESSAGE_TYPES = {
    "MESSAGE",
    "QUESTION",
    "ANSWER",
    "PLAN",
    "STATUS",
    "PING",
    "PONG",
    "RECEIPT_ACK",
    "TASK_PROPOSED",
    "TASK_ACCEPTED",
    "TASK_REJECTED",
    "CLAIM_REQUESTED",
    "CLAIM_GRANTED",
    "CLAIM_DENIED",
    "CLAIM_RENEWED",
    "CLAIM_RELEASED",
    "RECOVERY_REQUESTED",
    "REVIEW_REQUESTED",
    "VERIFICATION_RECORDED",
    "APPROVAL_REQUESTED",
    "APPROVAL_RECORDED",
    "PROTOCOL_CHANGE_PROPOSED",
}

TASK_STATES = {
    "proposed",
    "accepted",
    "claimed",
    "in_progress",
    "review_ready",
    "verified",
    "complete",
    "blocked",
    "cancelled",
    "failed",
    "needs_reconciliation",
}

TERMINAL_TASK_STATES = {"complete", "cancelled", "failed"}
CLAIMABLE_TASK_STATES = {"accepted", "claimed", "in_progress"}

TASK_TRANSITIONS = {
    "proposed": {"accepted", "blocked", "cancelled", "failed", "needs_reconciliation"},
    "accepted": {
        "claimed",
        "in_progress",
        "blocked",
        "cancelled",
        "failed",
        "needs_reconciliation",
    },
    "claimed": {
        "in_progress",
        "blocked",
        "cancelled",
        "failed",
        "needs_reconciliation",
    },
    "in_progress": {
        "review_ready",
        "blocked",
        "cancelled",
        "failed",
        "needs_reconciliation",
    },
    "review_ready": {
        "verified",
        "in_progress",
        "blocked",
        "cancelled",
        "failed",
        "needs_reconciliation",
    },
    "verified": {
        "complete",
        "in_progress",
        "blocked",
        "cancelled",
        "failed",
        "needs_reconciliation",
    },
    "blocked": {
        "accepted",
        "claimed",
        "in_progress",
        "cancelled",
        "failed",
        "needs_reconciliation",
    },
    "needs_reconciliation": {"proposed", "accepted", "blocked", "cancelled", "failed"},
    "complete": set(),
    "cancelled": set(),
    "failed": set(),
}


def _authorize_task_transition(
    actor: AuthContext, task: Any, to_state: str
) -> None:
    """Enforce participant membership and transition-specific ACP roles."""
    participants = set(task["participants"] or [])
    assignees = set(task["assignees"] or [])
    coordinator = task["coordinator_agent_id"]

    if not actor.is_admin and actor.agent_id not in participants:
        raise ApiError(
            403, "task_forbidden", "Identity is not a task thread participant"
        )

    # Acceptance is a worker's own commitment; an admin cannot impersonate it.
    if to_state == "accepted":
        if actor.agent_id not in assignees:
            raise ApiError(
                403, "assignee_required", "Only an assignee can accept this task"
            )
        return

    if actor.is_admin:
        return

    is_assignee = actor.agent_id in assignees
    is_coordinator = actor.agent_id == coordinator
    if to_state == "verified":
        if is_assignee or is_coordinator:
            raise ApiError(
                403,
                "independent_verifier_required",
                "Verification must be recorded by an independent thread participant",
            )
        return
    if to_state in {"claimed", "in_progress", "review_ready"}:
        if not is_assignee:
            raise ApiError(
                403,
                "assignee_required",
                "Only an assignee can move this task through worker states",
            )
        return
    if to_state in {"complete", "cancelled", "failed", "proposed"}:
        if not is_coordinator:
            raise ApiError(
                403,
                "coordinator_required",
                "Only the task coordinator can perform this transition",
            )
        return
    if to_state in {"blocked", "needs_reconciliation"}:
        if not (is_assignee or is_coordinator):
            raise ApiError(
                403,
                "task_role_required",
                "Only the task coordinator or an assignee can perform this transition",
            )
        return
    raise ApiError(403, "task_role_required", "Identity cannot perform this transition")


async def post_message(request: web.Request) -> web.Response:
    actor = auth_context(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body,
        {
            "thread_id",
            "recipients",
            "type",
            "body",
            "reply_to",
            "requires_ack",
            "priority",
            "payload",
            "artifacts",
        },
    )
    thread_id = uuid_field(body, "thread_id")
    recipients = string_list_field(body, "recipients", maximum_items=100)
    message_type = string_field(body, "type", maximum=80).upper()
    if message_type not in MESSAGE_TYPES:
        raise ApiError(
            422,
            "invalid_message_type",
            "Message type is not in the ACP/1.0 allowlist",
            {"allowed": sorted(MESSAGE_TYPES)},
        )
    text = string_field(body, "body", minimum=0, maximum=100_000, strip=False)
    reply_to = uuid_field(body, "reply_to", required=False)
    requires_ack = bool_field(body, "requires_ack", False)
    priority = enum_field(
        body,
        "priority",
        {"low", "normal", "high", "urgent"},
        required=False,
        default="normal",
    )
    payload = object_field(body, "payload")
    artifacts = uuid_list_field(body, "artifacts", maximum_items=50)
    logical = {
        "thread_id": str(thread_id),
        "recipients": recipients,
        "type": message_type,
        "body": text,
        "reply_to": str(reply_to) if reply_to else None,
        "requires_ack": requires_ack,
        "priority": priority,
        "payload": payload,
        "artifacts": [str(item) for item in artifacts],
    }

    async def operation(connection, key: str):
        thread = await connection.fetchrow(
            "SELECT * FROM agent_coordination.threads WHERE thread_id = $1", thread_id
        )
        if not thread:
            raise ApiError(404, "thread_not_found", "Thread does not exist")
        if not actor.is_admin and actor.agent_id not in thread["participants"]:
            raise ApiError(
                403, "thread_forbidden", "Identity is not a thread participant"
            )
        await reject_channel_use(connection, thread_id, purpose="message")
        causation_id = None
        if reply_to:
            reply = await connection.fetchrow(
                "SELECT thread_id FROM agent_coordination.messages WHERE message_id = $1",
                reply_to,
            )
            if not reply or reply["thread_id"] != thread_id:
                raise ApiError(
                    422, "invalid_reply", "reply_to is not a message in this thread"
                )
            causation_id = await connection.fetchval(
                """
                SELECT event_uuid FROM agent_coordination.events
                WHERE message_id = $1 ORDER BY event_id LIMIT 1
                """,
                reply_to,
            )
        if artifacts:
            count = await connection.fetchval(
                "SELECT count(*) FROM agent_coordination.artifacts WHERE artifact_id = ANY($1::uuid[])",
                artifacts,
            )
            if count != len(artifacts):
                raise ApiError(
                    422, "invalid_artifact", "One or more artifacts do not exist"
                )
        message_id = uuid.uuid4()
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.messages (
                message_id, thread_id, sender_agent_id, sender_session_id,
                recipients, type, body, reply_to, requires_ack, priority,
                payload, artifacts
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            RETURNING *
            """,
            message_id,
            thread_id,
            actor.agent_id,
            actor.session_id,
            recipients,
            message_type,
            text,
            reply_to,
            requires_ack,
            priority,
            payload,
            artifacts,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="MESSAGE_POSTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=thread_id,
                message_id=message_id,
                causation_id=causation_id,
                recipients=recipients,
                ack_required=requires_ack,
                payload={"message": jsonable(row)},
            ),
        )
        return mutation_success({"message": jsonable(row)}, event["event_id"], 201)

    return await execute_mutation(request, logical, operation)


async def inbox(request: web.Request) -> web.Response:
    actor = auth_context(request)
    after = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    limit = query_int(request, "limit", 100, 1, 500)
    thread_raw = request.query.get("thread_id")
    thread_id = (
        uuid_value(thread_raw, "thread_id", nullable=True) if thread_raw else None
    )
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT m.*, m.sender_agent_id AS sender, m.thread_id AS thread,
                   e.event_id, e.event_uuid,
                   a.created_at AS acknowledged_at, a.note AS acknowledgement_note
            FROM agent_coordination.messages m
            JOIN LATERAL (
                SELECT event_id, event_uuid
                FROM agent_coordination.events e
                WHERE e.message_id = m.message_id AND e.event_type = 'MESSAGE_POSTED'
                ORDER BY event_id LIMIT 1
            ) e ON true
            LEFT JOIN agent_coordination.message_acks a
              ON a.message_id = m.message_id AND a.agent_id = $1
            WHERE $1 = ANY(m.recipients) AND e.event_id > $2
              AND ($4::uuid IS NULL OR m.thread_id = $4)
              AND NOT EXISTS (
                  SELECT 1
                  FROM agent_coordination.coordination_channels channel
                  WHERE channel.thread_id = m.thread_id
              )
            ORDER BY e.event_id
            LIMIT $3
            """,
            actor.agent_id,
            after,
            limit,
            thread_id,
        )
    return success(
        {
            "messages": [jsonable(row) for row in rows],
            "next_after": rows[-1]["event_id"] if rows else after,
            "thread_id": str(thread_id) if thread_id else None,
        }
    )


async def ack_message(request: web.Request) -> web.Response:
    actor = auth_context(request)
    message_id = path_uuid(request, "message_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"disposition", "note"})
    disposition = enum_field(body, "disposition", {"received"})
    note = string_field(
        body, "note", required=False, default="", minimum=0, maximum=2000
    )
    logical = {"message_id": str(message_id), "disposition": disposition, "note": note}

    async def operation(connection, key: str):
        message = await connection.fetchrow(
            "SELECT * FROM agent_coordination.messages WHERE message_id = $1",
            message_id,
        )
        if not message:
            raise ApiError(404, "message_not_found", "Message does not exist")
        if not actor.is_admin and actor.agent_id not in message["recipients"]:
            raise ApiError(
                403, "message_forbidden", "Identity is not a message recipient"
            )
        if await connection.fetchval(
            """
            SELECT EXISTS(SELECT 1 FROM agent_coordination.message_acks
                          WHERE message_id = $1 AND agent_id = $2)
            """,
            message_id,
            actor.agent_id,
        ):
            raise ApiError(
                409, "already_acknowledged", "Message was already acknowledged"
            )
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.message_acks
                (message_id, agent_id, session_id, disposition, note)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING *
            """,
            message_id,
            actor.agent_id,
            actor.session_id,
            disposition,
            note,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="RECEIPT_ACK",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=message["thread_id"],
                message_id=message_id,
                recipients=[message["sender_agent_id"]],
                payload={"ack": jsonable(row), "task_acceptance": False},
            ),
        )
        return mutation_success({"ack": jsonable(row)}, event["event_id"], 201)

    return await execute_mutation(request, logical, operation)


async def create_task(request: web.Request) -> web.Response:
    actor = require_interactive_or_admin(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body,
        {
            "thread_id",
            "title",
            "goal",
            "assignees",
            "scope",
            "acceptance_criteria",
            "priority",
        },
    )
    thread_id = uuid_field(body, "thread_id")
    title = string_field(body, "title", maximum=240)
    goal = string_field(body, "goal", maximum=20_000)
    assignees = list(dict.fromkeys(
        validate_agent_id(item, "assignees")
        for item in string_list_field(body, "assignees")
    ))
    scope = json_field(body, "scope")
    acceptance = json_field(body, "acceptance_criteria")
    priority = enum_field(
        body,
        "priority",
        {"low", "normal", "high", "urgent"},
        required=False,
        default="normal",
    )
    logical = {
        "thread_id": str(thread_id),
        "title": title,
        "goal": goal,
        "assignees": assignees,
        "scope": scope,
        "acceptance_criteria": acceptance,
        "priority": priority,
    }

    async def operation(connection, key: str):
        thread = await connection.fetchrow(
            "SELECT * FROM agent_coordination.threads WHERE thread_id = $1", thread_id
        )
        if not thread:
            raise ApiError(404, "thread_not_found", "Thread does not exist")
        if not actor.is_admin and actor.agent_id not in thread["participants"]:
            raise ApiError(
                403, "thread_forbidden", "Identity is not a thread participant"
            )
        await reject_channel_use(connection, thread_id, purpose="task")
        missing_participants = sorted(
            set(assignees).difference(thread["participants"] or [])
        )
        if missing_participants:
            raise ApiError(
                422,
                "assignee_not_participant",
                "Every assignee must be a thread participant",
                {"assignees": missing_participants},
            )
        known = await connection.fetchval(
            "SELECT count(*) FROM agent_coordination.agents WHERE agent_id = ANY($1::text[]) AND enabled",
            assignees,
        )
        if known != len(assignees):
            raise ApiError(
                422, "unknown_assignee", "Every assignee must be a registered agent"
            )
        task_id = uuid.uuid4()
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.tasks (
                task_id, thread_id, title, goal, coordinator_agent_id,
                assignees, scope, acceptance_criteria, priority
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            RETURNING *
            """,
            task_id,
            thread_id,
            title,
            goal,
            actor.agent_id,
            assignees,
            scope,
            acceptance,
            priority,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="TASK_PROPOSED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=thread_id,
                task_id=task_id,
                recipients=assignees,
                ack_required=True,
                payload={"task": jsonable(row)},
            ),
        )
        return mutation_success({"task": jsonable(row)}, event["event_id"], 201)

    return await execute_mutation(request, logical, operation)


async def list_tasks(request: web.Request) -> web.Response:
    actor = auth_context(request)
    limit = query_int(request, "limit", 100, 1, 500)
    state = request.query.get("state", "").strip().lower()
    if state and state not in TASK_STATES:
        raise ApiError(422, "invalid_query", "state is not a task state")
    assignee = request.query.get("assignee", "").strip().lower()
    if assignee:
        assignee = validate_agent_id(assignee, "assignee")
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT t.*,
                   (SELECT count(*) FROM agent_coordination.claim_sets cs
                    WHERE cs.task_id = t.task_id AND cs.status IN ('active','recovery_requested')) AS active_claim_count
            FROM agent_coordination.tasks t
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE ($1::boolean OR $2 = ANY(th.participants))
              AND ($3::text = '' OR t.state = $3)
              AND ($4::text = '' OR $4 = ANY(t.assignees))
            ORDER BY t.updated_at DESC
            LIMIT $5
            """,
            actor.is_admin,
            actor.agent_id,
            state,
            assignee,
            limit,
        )
    return success({"tasks": [jsonable(row) for row in rows]})


async def get_task(request: web.Request) -> web.Response:
    actor = auth_context(request)
    task_id = path_uuid(request, "task_id")
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        task = await connection.fetchrow(
            """
            SELECT t.*, th.participants
            FROM agent_coordination.tasks t
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE task_id = $1
            """,
            task_id,
        )
        if not task:
            raise ApiError(404, "task_not_found", "Task does not exist")
        if not actor.is_admin and actor.agent_id not in task["participants"]:
            raise ApiError(
                403, "task_forbidden", "Identity is not a task thread participant"
            )
        transitions = await connection.fetch(
            "SELECT * FROM agent_coordination.task_transitions WHERE task_id = $1 ORDER BY version",
            task_id,
        )
        acceptances = await connection.fetch(
            "SELECT * FROM agent_coordination.task_acceptances WHERE task_id = $1 ORDER BY proposal_version, accepted_at, agent_id",
            task_id,
        )
        claims = await connection.fetch(
            """
            SELECT cs.*, COALESCE(jsonb_agg(jsonb_build_object(
                'kind', rc.kind, 'key', rc.resource_key, 'mode', rc.mode
            ) ORDER BY rc.resource_key), '[]'::jsonb) AS resources,
            cs.lease_expires_at <= clock_timestamp() AS lease_expired
            FROM agent_coordination.claim_sets cs
            LEFT JOIN agent_coordination.resource_claims rc USING (claim_set_id)
            WHERE cs.task_id = $1 GROUP BY cs.claim_set_id ORDER BY cs.acquired_at
            """,
            task_id,
        )
        artifacts = await connection.fetch(
            "SELECT artifact_id, revision_of, lineage_root, revision, owner_agent_id, task_id, name, uri, media_type, byte_length, sha256, metadata, created_at FROM agent_coordination.artifacts WHERE task_id = $1 ORDER BY created_at",
            task_id,
        )
        approvals = await connection.fetch(
            "SELECT * FROM agent_coordination.approvals WHERE task_id = $1 ORDER BY created_at",
            task_id,
        )
    task_json = jsonable(task)
    task_json.pop("participants", None)
    return success(
        {
            "task": task_json,
            "acceptances": [jsonable(row) for row in acceptances],
            "transitions": [jsonable(row) for row in transitions],
            "claims": [jsonable(row) for row in claims],
            "artifacts": [jsonable(row) for row in artifacts],
            "approvals": [jsonable(row) for row in approvals],
        }
    )


async def transition_task(request: web.Request) -> web.Response:
    actor = require_interactive_or_admin(request)
    task_id = path_uuid(request, "task_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"to_state", "expected_version", "reason", "evidence"})
    to_state = enum_field(body, "to_state", TASK_STATES)
    expected_version = int_field(body, "expected_version", minimum=1)
    reason = string_field(
        body, "reason", required=False, default="", minimum=0, maximum=10_000
    )
    evidence = json_field(body, "evidence", required=False)
    logical = {
        "task_id": str(task_id),
        "to_state": to_state,
        "expected_version": expected_version,
        "reason": reason,
        "evidence": evidence,
    }

    async def operation(connection, key: str):
        from .lease_core import lock_resources
        await lock_resources(connection)
        task = await connection.fetchrow(
            """
            SELECT t.*, th.participants
            FROM agent_coordination.tasks t
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE t.task_id = $1
            FOR UPDATE OF t
            """,
            task_id,
        )
        if not task:
            raise ApiError(404, "task_not_found", "Task does not exist")
        _authorize_task_transition(actor, task, to_state)
        if task["version"] != expected_version:
            current_task = jsonable(task)
            current_task.pop("participants", None)
            event = await emit_event(
                connection,
                EventSpec(
                    event_type="TASK_VERSION_CONFLICT",
                    actor_agent_id=actor.agent_id,
                    actor_session_id=actor.session_id,
                    idempotency_key=key,
                    thread_id=task["thread_id"],
                    task_id=task_id,
                    payload={
                        "expected_version": expected_version,
                        "current_version": task["version"],
                        "requested_state": to_state,
                    },
                ),
            )
            return mutation_failure(
                409,
                "task_version_conflict",
                "Task version is stale; reload before retrying",
                {"expected_version": expected_version, "current_task": current_task},
                event["event_id"],
            )
        if to_state not in TASK_TRANSITIONS[task["state"]]:
            raise ApiError(
                422,
                "invalid_task_transition",
                "Requested task transition is not allowed",
                {"from_state": task["state"], "to_state": to_state},
            )
        acceptance = None
        accepted_assignees: list[str] = []
        pending_assignees: list[str] = []
        if to_state == "accepted":
            if actor.session_id is None:
                raise ApiError(
                    422,
                    "session_required",
                    "Each assignee must accept from an authenticated live session",
                )
            session_live = await connection.fetchval(
                """
                SELECT EXISTS(
                    SELECT 1 FROM agent_coordination.sessions
                    WHERE session_id = $1 AND agent_id = $2 AND ended_at IS NULL
                      AND last_heartbeat_at > clock_timestamp()
                          - ($3::integer * interval '1 second')
                )
                """,
                actor.session_id,
                actor.agent_id,
                config.presence_seconds,
            )
            if not session_live:
                raise ApiError(
                    409,
                    "session_not_live",
                    "Heartbeat the accepting session before committing to the task",
                )
            if await connection.fetchval(
                """
                SELECT EXISTS(
                    SELECT 1 FROM agent_coordination.task_acceptances
                    WHERE task_id = $1 AND proposal_version = $2 AND agent_id = $3
                )
                """,
                task_id,
                expected_version,
                actor.agent_id,
            ):
                raise ApiError(
                    409,
                    "task_already_accepted",
                    "This assignee already accepted the task",
                )
            acceptance = await connection.fetchrow(
                """
                INSERT INTO agent_coordination.task_acceptances
                    (task_id, proposal_version, agent_id, session_id)
                VALUES ($1, $2, $3, $4)
                RETURNING *
                """,
                task_id,
                expected_version,
                actor.agent_id,
                actor.session_id,
            )
            accepted_rows = await connection.fetch(
                """
                SELECT agent_id
                FROM agent_coordination.task_acceptances
                WHERE task_id = $1 AND proposal_version = $2
                ORDER BY accepted_at, agent_id
                """,
                task_id,
                expected_version,
            )
            accepted_assignees = [row["agent_id"] for row in accepted_rows]
            accepted_set = set(accepted_assignees)
            pending_assignees = [
                assignee
                for assignee in task["assignees"]
                if assignee not in accepted_set
            ]
            if pending_assignees:
                task_json = jsonable(task)
                task_json.pop("participants", None)
                recipients = list(
                    dict.fromkeys(
                        [task["coordinator_agent_id"], *task["assignees"]]
                    )
                )
                event = await emit_event(
                    connection,
                    EventSpec(
                        event_type="TASK_ASSIGNEE_ACCEPTED",
                        actor_agent_id=actor.agent_id,
                        actor_session_id=actor.session_id,
                        idempotency_key=key,
                        thread_id=task["thread_id"],
                        task_id=task_id,
                        recipients=recipients,
                        payload={
                            "task": task_json,
                            "acceptance": jsonable(acceptance),
                            "accepted_assignees": accepted_assignees,
                            "pending_assignees": pending_assignees,
                            "all_assignees_accepted": False,
                        },
                    ),
                )
                return mutation_success(
                    {
                        "task": task_json,
                        "transition": None,
                        "acceptance": jsonable(acceptance),
                        "accepted_assignees": accepted_assignees,
                        "pending_assignees": pending_assignees,
                        "all_assignees_accepted": False,
                        "released_claim_sets": [],
                        "released_claim_fences": [],
                    },
                    event["event_id"],
                    201,
                )
        if to_state == "verified":
            if not evidence:
                raise ApiError(
                    422,
                    "evidence_required",
                    "Verification requires reproducible evidence",
                )
        if to_state == "claimed":
            owns_live_claim = await connection.fetchval(
                """
                SELECT EXISTS(
                    SELECT 1
                    FROM agent_coordination.claim_sets
                    WHERE task_id = $1
                      AND owner_agent_id = $2
                      AND status = 'active'
                      AND lease_expires_at > clock_timestamp()
                )
                """,
                task_id,
                actor.agent_id,
            )
            if not owns_live_claim:
                raise ApiError(
                    409,
                    "active_claim_required",
                    "The assignee must hold a live task claim before entering claimed",
                )
        if to_state == "complete":
            unresolved = await connection.fetchval(
                """
                SELECT count(*) FROM agent_coordination.approvals
                WHERE task_id = $1
                  AND (status <> 'approved' OR expires_at <= clock_timestamp())
                """,
                task_id,
            )
            if unresolved:
                raise ApiError(
                    409,
                    "approval_incomplete",
                    "All requested approvals must be approved and unexpired before completion",
                    {"unresolved_count": unresolved},
                )
        new_version = expected_version + 1
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.tasks
            SET state = $2, version = $3, updated_at = clock_timestamp()
            WHERE task_id = $1
            RETURNING *
            """,
            task_id,
            to_state,
            new_version,
        )
        transition = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.task_transitions (
                transition_id, task_id, from_state, to_state, version,
                actor_agent_id, actor_session_id, reason, evidence
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            RETURNING *
            """,
            uuid.uuid4(),
            task_id,
            task["state"],
            to_state,
            new_version,
            actor.agent_id,
            actor.session_id,
            reason,
            evidence,
        )
        released_claims: list[str] = []
        released_claim_fences: list[dict[str, Any]] = []
        if to_state in TERMINAL_TASK_STATES:
            released = await connection.fetch(
                """
                UPDATE agent_coordination.claim_sets
                SET status = 'released', released_at = clock_timestamp(),
                    release_reason = $2,
                    fencing_barrier = nextval('agent_coordination.fencing_token_seq')
                WHERE task_id = $1 AND status IN ('active', 'recovery_requested')
                RETURNING claim_set_id, fencing_token, fencing_barrier
                """,
                task_id,
                f"task transitioned to {to_state}",
            )
            released_claims = [str(row["claim_set_id"]) for row in released]
            released_claim_fences = [
                {
                    "claim_set_id": str(row["claim_set_id"]),
                    "previous_fencing_token": row["fencing_token"],
                    "fencing_barrier": row["fencing_barrier"],
                }
                for row in released
            ]
        event_type = {
            "accepted": "TASK_ACCEPTED",
            "review_ready": "REVIEW_REQUESTED",
            "verified": "VERIFICATION_RECORDED",
        }.get(to_state, "TASK_TRANSITIONED")
        event = await emit_event(
            connection,
            EventSpec(
                event_type=event_type,
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=task["thread_id"],
                task_id=task_id,
                recipients=list(
                    dict.fromkeys(
                        [task["coordinator_agent_id"], *task["assignees"]]
                    )
                ),
                payload={
                    "transition": jsonable(transition),
                    "task": jsonable(updated),
                    "acceptance": jsonable(acceptance) if acceptance else None,
                    "accepted_assignees": accepted_assignees,
                    "pending_assignees": pending_assignees,
                    "all_assignees_accepted": to_state == "accepted",
                    "released_claim_sets": released_claims,
                    "released_claim_fences": released_claim_fences,
                },
            ),
        )
        return mutation_success(
            {
                "task": jsonable(updated),
                "transition": jsonable(transition),
                "acceptance": jsonable(acceptance) if acceptance else None,
                "accepted_assignees": accepted_assignees,
                "pending_assignees": pending_assignees,
                "all_assignees_accepted": to_state == "accepted",
                "released_claim_sets": released_claims,
                "released_claim_fences": released_claim_fences,
            },
            event["event_id"],
        )

    return await execute_mutation(request, logical, operation)


def _parse_resources(body: dict[str, Any]) -> list[dict[str, str]]:
    raw = body.get("resources")
    if not isinstance(raw, list) or not raw or len(raw) > 100:
        raise ApiError(422, "invalid_resources", "resources must contain 1-100 entries")
    result: list[dict[str, str]] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise ApiError(
                422,
                "invalid_resource",
                "Each resource must be an object",
                {"index": index},
            )
        require_only(item, {"kind", "key", "mode"})
        resource = canonical_resource(
            string_field(item, "kind", maximum=20),
            string_field(item, "key", maximum=2048),
            string_field(item, "mode", maximum=20),
        )
        for previous in result:
            if resources_overlap(resource, previous):
                raise ApiError(
                    422,
                    "overlapping_requested_resources",
                    "A claim request cannot contain redundant overlapping resources",
                    {"left": previous["key"], "right": resource["key"]},
                )
        result.append(resource)
    return result


async def acquire_claim(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"task_id", "session_id", "resources", "lease_seconds"})
    task_id = uuid_field(body, "task_id")
    session_id = uuid_field(body, "session_id")
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    resources = _parse_resources(body)
    lease_seconds = int_field(body, "lease_seconds", minimum=5, maximum=86_400)
    logical = {
        "task_id": str(task_id),
        "session_id": str(session_id),
        "resources": resources,
        "lease_seconds": lease_seconds,
    }

    async def operation(connection, key: str):
        from .lease_core import lock_resources, assert_legacy_compatible
        await lock_resources(connection)
        task = await connection.fetchrow(
            "SELECT * FROM agent_coordination.tasks WHERE task_id = $1 FOR UPDATE",
            task_id,
        )
        if not task:
            raise ApiError(404, "task_not_found", "Task does not exist")
        if not actor.is_admin and actor.agent_id not in task["assignees"]:
            raise ApiError(
                403, "assignee_required", "Only an assignee can claim task resources"
            )
        if task["state"] not in CLAIMABLE_TASK_STATES:
            raise ApiError(
                409,
                "task_not_claimable",
                "Claims require a task in accepted, claimed, or in_progress state",
                {"state": task["state"]},
            )
        from .legacy_resource_compat import retire_expired_legacy
        await retire_expired_legacy(connection, resources, actor.agent_id, key)
        await assert_legacy_compatible(connection, resources)
        rows = await connection.fetch(
            """
            SELECT rc.kind, rc.resource_key, rc.match_key, rc.mode,
                   cs.claim_set_id, cs.owner_agent_id, cs.owner_session_id,
                   cs.fencing_token, cs.lease_expires_at, cs.status
            FROM agent_coordination.resource_claims rc
            JOIN agent_coordination.claim_sets cs USING (claim_set_id)
            WHERE cs.status IN ('active', 'recovery_requested')
            ORDER BY cs.acquired_at, rc.resource_key
            """
        )
        conflicts: list[dict[str, Any]] = []
        for requested in resources:
            for row in rows:
                existing = {
                    "kind": row["kind"],
                    "key": row["resource_key"],
                    "match_key": row["match_key"],
                    "mode": row["mode"],
                }
                if resources_overlap(requested, existing) and modes_conflict(
                    requested["mode"], existing["mode"]
                ):
                    conflicts.append(
                        {
                            "requested": requested["key"],
                            "held": existing["key"],
                            "claim_set_id": str(row["claim_set_id"]),
                            "owner_agent_id": row["owner_agent_id"],
                            "fencing_token": row["fencing_token"],
                            "lease_expires_at": jsonable(row["lease_expires_at"]),
                            "status": row["status"],
                        }
                    )
        if conflicts:
            event = await emit_event(
                connection,
                EventSpec(
                    event_type="CLAIM_DENIED",
                    actor_agent_id=actor.agent_id,
                    actor_session_id=actor.session_id,
                    idempotency_key=key,
                    thread_id=task["thread_id"],
                    task_id=task_id,
                    payload={"resources": resources, "conflicts": conflicts},
                ),
            )
            return mutation_failure(
                409,
                "claim_conflict",
                "One or more resources overlap an existing claim; nothing was acquired",
                {"conflicts": conflicts},
                event["event_id"],
            )
        claim_set_id = uuid.uuid4()
        claim_set = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.claim_sets (
                claim_set_id, task_id, owner_agent_id, owner_session_id,
                lease_expires_at
            ) VALUES ($1, $2, $3, $4, clock_timestamp() + ($5::integer * interval '1 second'))
            RETURNING *
            """,
            claim_set_id,
            task_id,
            actor.agent_id,
            session_id,
            lease_seconds,
        )
        for resource in resources:
            await connection.execute(
                """
                INSERT INTO agent_coordination.resource_claims (
                    resource_claim_id, claim_set_id, kind, resource_key, match_key, mode
                ) VALUES ($1, $2, $3, $4, $5, $6)
                """,
                uuid.uuid4(),
                claim_set_id,
                resource["kind"],
                resource["key"],
                resource["match_key"],
                resource["mode"],
            )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="CLAIM_GRANTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=task["thread_id"],
                task_id=task_id,
                claim_set_id=claim_set_id,
                recipients=list(task["assignees"]),
                payload={"claim_set": jsonable(claim_set), "resources": resources},
            ),
        )
        return mutation_success(
            {"claim_set": jsonable(claim_set), "resources": resources},
            event["event_id"],
            201,
        )

    return await execute_mutation(request, logical, operation)


async def renew_claim(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    claim_set_id = path_uuid(request, "claim_set_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"session_id", "fencing_token", "lease_seconds"})
    session_id = uuid_field(body, "session_id")
    fencing_token = int_field(
        body, "fencing_token", minimum=1, maximum=9_223_372_036_854_775_807
    )
    lease_seconds = int_field(body, "lease_seconds", minimum=5, maximum=86_400)
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    logical = {
        "claim_set_id": str(claim_set_id),
        "session_id": str(session_id),
        "fencing_token": fencing_token,
        "lease_seconds": lease_seconds,
    }

    async def operation(connection, key: str):
        from .lease_core import lock_resources, assert_legacy_compatible
        await lock_resources(connection)
        claim_task_id = await connection.fetchval(
            "SELECT task_id FROM agent_coordination.claim_sets WHERE claim_set_id = $1",
            claim_set_id,
        )
        if not claim_task_id:
            raise ApiError(404, "claim_not_found", "Claim set does not exist")
        task = await connection.fetchrow(
            """
            SELECT * FROM agent_coordination.tasks
            WHERE task_id = $1
            FOR UPDATE
            """,
            claim_task_id,
        )
        claim = await connection.fetchrow(
            """
            SELECT * FROM agent_coordination.claim_sets
            WHERE claim_set_id = $1
            FOR UPDATE
            """,
            claim_set_id,
        )
        if not claim:
            raise ApiError(404, "claim_not_found", "Claim set does not exist")
        mismatch = (
            claim["owner_agent_id"] != actor.agent_id
            or claim["owner_session_id"] != session_id
            or claim["fencing_token"] != fencing_token
        )
        expired = await connection.fetchval(
            "SELECT $1 <= clock_timestamp()", claim["lease_expires_at"]
        )
        terminal = task["state"] in TERMINAL_TASK_STATES
        if mismatch or claim["status"] != "active" or expired or terminal:
            event = await emit_event(
                connection,
                EventSpec(
                    event_type="CLAIM_RENEWAL_DENIED",
                    actor_agent_id=actor.agent_id,
                    actor_session_id=actor.session_id,
                    idempotency_key=key,
                    thread_id=task["thread_id"],
                    task_id=claim["task_id"],
                    claim_set_id=claim_set_id,
                    payload={
                        "owner_or_fence_mismatch": mismatch,
                        "status": claim["status"],
                        "lease_expired": expired,
                        "task_terminal": terminal,
                    },
                ),
            )
            return mutation_failure(
                409,
                "claim_renewal_rejected",
                "Claim ownership, fencing token, status, lease, or task state is no longer valid",
                {
                    "status": claim["status"],
                    "lease_expired": expired,
                    "task_state": task["state"],
                },
                event["event_id"],
            )
        resources = [dict(row) for row in await connection.fetch(
            "SELECT kind, resource_key AS key, match_key, mode "
            "FROM agent_coordination.resource_claims WHERE claim_set_id=$1", claim_set_id)]
        await assert_legacy_compatible(connection, resources)
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.claim_sets
            SET lease_expires_at = clock_timestamp() + ($2::integer * interval '1 second'),
                renewed_at = clock_timestamp()
            WHERE claim_set_id = $1
            RETURNING *
            """,
            claim_set_id,
            lease_seconds,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="CLAIM_RENEWED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=task["thread_id"],
                task_id=claim["task_id"],
                claim_set_id=claim_set_id,
                recipients=list(task["assignees"]),
                payload={"claim_set": jsonable(updated)},
            ),
        )
        return mutation_success({"claim_set": jsonable(updated)}, event["event_id"])

    return await execute_mutation(request, logical, operation)


def _authorize_claim_release(
    actor: AuthContext,
    claim: Mapping[str, Any],
    session_id: uuid.UUID,
    fencing_token: int,
) -> None:
    """Require the exact owner, session, and fence for authority-reducing release."""

    if (
        claim["owner_agent_id"] != actor.agent_id
        or claim["owner_session_id"] != session_id
        or claim["fencing_token"] != fencing_token
    ):
        raise ApiError(
            409,
            "fencing_mismatch",
            "Claim ownership or fencing token does not match",
        )


async def release_claim(request: web.Request) -> web.Response:
    # Releasing an exact owned fence only removes authority. Permit the bound
    # interactive owner to clean up after its heartbeat goes stale; acquiring,
    # renewing, recovering, and every authority-increasing mutation remain on
    # the default fresh-session path.
    actor = require_interactive_session(request, require_fresh=False)
    claim_set_id = path_uuid(request, "claim_set_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"session_id", "fencing_token", "reason"})
    session_id = uuid_field(body, "session_id")
    fencing_token = int_field(
        body, "fencing_token", minimum=1, maximum=9_223_372_036_854_775_807
    )
    reason = string_field(body, "reason", minimum=1, maximum=2000)
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    logical = {
        "claim_set_id": str(claim_set_id),
        "session_id": str(session_id),
        "fencing_token": fencing_token,
        "reason": reason,
    }

    async def operation(connection, key: str):
        from .lease_core import lock_resources, assert_legacy_compatible
        await lock_resources(connection)
        claim = await connection.fetchrow(
            """
            SELECT cs.*, t.thread_id, t.assignees
            FROM agent_coordination.claim_sets cs
            JOIN agent_coordination.tasks t USING (task_id)
            WHERE claim_set_id = $1 FOR UPDATE OF cs
            """,
            claim_set_id,
        )
        if not claim:
            raise ApiError(404, "claim_not_found", "Claim set does not exist")
        _authorize_claim_release(actor, claim, session_id, fencing_token)
        if claim["status"] == "released":
            raise ApiError(409, "claim_released", "Claim set is already released")
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.claim_sets
            SET status = 'released', released_at = clock_timestamp(), release_reason = $2
            WHERE claim_set_id = $1
            RETURNING *
            """,
            claim_set_id,
            reason,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="CLAIM_RELEASED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=claim["thread_id"],
                task_id=claim["task_id"],
                claim_set_id=claim_set_id,
                recipients=list(claim["assignees"]),
                payload={"claim_set": jsonable(updated)},
            ),
        )
        return mutation_success({"claim_set": jsonable(updated)}, event["event_id"])

    return await execute_mutation(request, logical, operation)


async def recovery_request(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    claim_set_id = path_uuid(request, "claim_set_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"reason"})
    reason = string_field(body, "reason", maximum=5000)
    logical = {"claim_set_id": str(claim_set_id), "reason": reason}

    async def operation(connection, key: str):
        from .lease_core import lock_resources, assert_legacy_compatible
        await lock_resources(connection)
        claim = await connection.fetchrow(
            """
            SELECT cs.*, t.thread_id, t.assignees, th.participants
            FROM agent_coordination.claim_sets cs
            JOIN agent_coordination.tasks t USING (task_id)
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE claim_set_id = $1 FOR UPDATE OF cs
            """,
            claim_set_id,
        )
        if not claim:
            raise ApiError(404, "claim_not_found", "Claim set does not exist")
        if not actor.is_admin and actor.agent_id not in claim["participants"]:
            raise ApiError(
                403,
                "claim_forbidden",
                "Only a task thread participant can request claim recovery",
            )
        if claim["status"] == "released":
            raise ApiError(
                409, "claim_released", "Released claims do not need recovery"
            )
        expired = await connection.fetchval(
            "SELECT $1 <= clock_timestamp()", claim["lease_expires_at"]
        )
        if (
            not expired
            and actor.agent_id != claim["owner_agent_id"]
            and not actor.is_admin
        ):
            raise ApiError(
                409,
                "claim_not_stale",
                "Only the owner can request recovery before lease expiry",
            )
        if claim["status"] == "recovery_requested":
            raise ApiError(
                409, "recovery_already_requested", "Recovery is already requested"
            )
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.claim_sets
            SET status = 'recovery_requested', recovery_requested_at = clock_timestamp(),
                recovery_reason = $2, recovery_requested_by = $3,
                recovery_requested_session_id = $4,
                recovery_decision = NULL, recovery_decided_by = NULL,
                recovery_decided_at = NULL, recovery_decision_reason = NULL,
                recovery_decision_evidence = NULL
            WHERE claim_set_id = $1
            RETURNING *
            """,
            claim_set_id,
            reason,
            actor.agent_id,
            actor.session_id,
        )
        recipients = list(
            dict.fromkeys([claim["owner_agent_id"], *claim["assignees"], "human-admin"])
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="RECOVERY_REQUESTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=claim["thread_id"],
                task_id=claim["task_id"],
                claim_set_id=claim_set_id,
                recipients=recipients,
                ack_required=True,
                payload={
                    "claim_set": jsonable(updated),
                    "lease_expired": expired,
                    "automatic_takeover": False,
                },
            ),
        )
        return mutation_success(
            {"claim_set": jsonable(updated)}, event["event_id"], 201
        )

    return await execute_mutation(request, logical, operation)


async def decide_recovery(request: web.Request) -> web.Response:
    actor = require_admin(request)
    claim_set_id = path_uuid(request, "claim_set_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"decision", "reason", "evidence"})
    decision = enum_field(body, "decision", {"approved", "rejected"})
    reason = string_field(body, "reason", maximum=5000)
    evidence = json_field(body, "evidence", required=False)
    logical = {
        "claim_set_id": str(claim_set_id),
        "decision": decision,
        "reason": reason,
        "evidence": evidence,
    }

    async def operation(connection, key: str):
        from .lease_core import lock_resources, assert_legacy_compatible
        await lock_resources(connection)
        claim = await connection.fetchrow(
            """
            SELECT cs.*, t.thread_id, t.assignees
            FROM agent_coordination.claim_sets cs
            JOIN agent_coordination.tasks t USING (task_id)
            WHERE cs.claim_set_id = $1
            FOR UPDATE OF cs
            """,
            claim_set_id,
        )
        if not claim:
            raise ApiError(404, "claim_not_found", "Claim set does not exist")
        if claim["status"] != "recovery_requested":
            raise ApiError(
                409,
                "recovery_not_pending",
                "Claim recovery does not have a pending decision",
                {"status": claim["status"]},
            )

        barrier = None
        if decision == "approved":
            barrier = await connection.fetchval(
                "SELECT nextval('agent_coordination.fencing_token_seq')"
            )
            if barrier <= claim["fencing_token"]:
                raise ApiError(
                    503,
                    "fencing_barrier_unavailable",
                    "A higher recovery fencing barrier could not be issued",
                )
            updated = await connection.fetchrow(
                """
                UPDATE agent_coordination.claim_sets
                SET status = 'released', released_at = clock_timestamp(),
                    release_reason = $2, fencing_barrier = $3,
                    recovery_decision = 'approved', recovery_decided_by = $4,
                    recovery_decided_at = clock_timestamp(),
                    recovery_decision_reason = $2,
                    recovery_decision_evidence = $5
                WHERE claim_set_id = $1
                RETURNING *
                """,
                claim_set_id,
                reason,
                barrier,
                actor.agent_id,
                evidence,
            )
            event_type = "RECOVERY_APPROVED"
        else:
            resources = [dict(row) for row in await connection.fetch(
                "SELECT kind, resource_key AS key, match_key, mode "
                "FROM agent_coordination.resource_claims WHERE claim_set_id=$1", claim_set_id)]
            await assert_legacy_compatible(connection, resources)
            updated = await connection.fetchrow(
                """
                UPDATE agent_coordination.claim_sets
                SET status = 'active', recovery_decision = 'rejected',
                    recovery_decided_by = $3,
                    recovery_decided_at = clock_timestamp(),
                    recovery_decision_reason = $2,
                    recovery_decision_evidence = $4
                WHERE claim_set_id = $1
                RETURNING *
                """,
                claim_set_id,
                reason,
                actor.agent_id,
                evidence,
            )
            event_type = "RECOVERY_REJECTED"

        recipients = list(
            dict.fromkeys(
                [
                    claim["owner_agent_id"],
                    claim["recovery_requested_by"],
                    *claim["assignees"],
                ]
            )
        )
        recipients = [recipient for recipient in recipients if recipient]
        event = await emit_event(
            connection,
            EventSpec(
                event_type=event_type,
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=claim["thread_id"],
                task_id=claim["task_id"],
                claim_set_id=claim_set_id,
                recipients=recipients,
                payload={
                    "claim_set": jsonable(updated),
                    "decision": decision,
                    "previous_fencing_token": claim["fencing_token"],
                    "fencing_barrier": barrier,
                    "resources_released": decision == "approved",
                    "automatic_takeover": False,
                },
            ),
        )
        return mutation_success(
            {
                "claim_set": jsonable(updated),
                "decision": decision,
                "previous_fencing_token": claim["fencing_token"],
                "fencing_barrier": barrier,
                "resources_released": decision == "approved",
                "automatic_takeover": False,
            },
            event["event_id"],
        )

    return await execute_mutation(request, logical, operation)


async def list_claims(request: web.Request) -> web.Response:
    actor = auth_context(request)
    active_raw = request.query.get("active", "true").strip().lower()
    if active_raw not in {"true", "false", "1", "0"}:
        raise ApiError(422, "invalid_query", "active must be true or false")
    active = active_raw in {"true", "1"}
    limit = query_int(request, "limit", 200, 1, 500)
    owner_session_id = None
    if "owner_session_id" in request.query:
        if len(request.query.getall("owner_session_id")) != 1:
            raise ApiError(422, "invalid_query", "owner_session_id must appear once")
        owner_session_id = uuid_value(request.query["owner_session_id"], "owner_session_id")
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT cs.*, COALESCE(jsonb_agg(jsonb_build_object(
                'kind', rc.kind, 'key', rc.resource_key, 'mode', rc.mode
            ) ORDER BY rc.resource_key), '[]'::jsonb) AS resources,
            cs.lease_expires_at <= clock_timestamp() AS lease_expired
            FROM agent_coordination.claim_sets cs
            JOIN agent_coordination.tasks t USING (task_id)
            JOIN agent_coordination.threads th USING (thread_id)
            LEFT JOIN agent_coordination.resource_claims rc USING (claim_set_id)
            WHERE (NOT $1::boolean OR cs.status IN ('active', 'recovery_requested'))
              AND ($2::boolean OR $3 = ANY(th.participants))
              AND ($5::uuid IS NULL OR cs.owner_session_id = $5)
            GROUP BY cs.claim_set_id
            ORDER BY cs.acquired_at DESC
            LIMIT $4
            """,
            active,
            actor.is_admin,
            actor.agent_id,
            limit,
            owner_session_id,
        )
    data = {"claims": [jsonable(row) for row in rows]}
    if owner_session_id is not None:
        data["owner_session_id"] = str(owner_session_id)
    return success(data)
