"""Body-free, actor-bound attention indexes for background listeners."""

from __future__ import annotations

from typing import Any

from aiohttp import web

from .auth import auth_context
from .db import Database, jsonable
from .errors import ApiError, success
from .validation import query_int

ATTENTION_TASK_STATES = {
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


def _task_attention_item(row: Any) -> dict[str, Any]:
    item = jsonable(row)
    item.update(
        {
            "body_free": True,
            "attention_only": True,
            "execution_authority": False,
        }
    )
    return item


async def task_attention(request: web.Request) -> web.Response:
    actor = auth_context(request)
    extras = sorted(set(request.query).difference({"state", "after", "limit"}))
    if extras:
        raise ApiError(
            422,
            "unknown_query",
            "Attention endpoint received unsupported query parameters",
            {"parameters": extras},
        )
    state = request.query.get("state", "proposed").strip().lower()
    if state not in ATTENTION_TASK_STATES:
        raise ApiError(422, "invalid_query", "state is not a task state")
    after = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    limit = query_int(request, "limit", 25, 1, 25)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT state_event.event_id,
                   (
                       state_event.actor_agent_id = $1
                       AND $5::uuid IS NOT NULL
                       AND state_event.actor_session_id = $5
                   ) AS self_suppressed,
                   task.task_id, task.thread_id, task.state, task.version,
                   task.priority, task.created_at, task.updated_at
            FROM agent_coordination.tasks task
            JOIN agent_coordination.threads thread USING (thread_id)
            JOIN LATERAL (
                SELECT event.event_id, event.actor_agent_id,
                       event.actor_session_id
                FROM agent_coordination.events event
                WHERE event.task_id = task.task_id
                  AND event.event_type IN (
                      'TASK_PROPOSED', 'TASK_ACCEPTED', 'TASK_TRANSITIONED',
                      'REVIEW_REQUESTED', 'VERIFICATION_RECORDED'
                  )
                  AND event.payload -> 'task' ->> 'state' = task.state
                  AND event.payload -> 'task' ->> 'version' = task.version::text
                ORDER BY event.event_id
                LIMIT 1
            ) state_event ON true
            WHERE $1 = ANY(task.assignees)
              AND $1 = ANY(thread.participants)
              AND task.state = $2
              AND state_event.event_id > $3
            ORDER BY state_event.event_id
            LIMIT $4
            """,
            actor.agent_id,
            state,
            after,
            limit,
            actor.session_id,
        )
    items = [_task_attention_item(row) for row in rows]
    return success(
        {
            "tasks": items,
            "next_after": items[-1]["event_id"] if items else after,
            "assignee_agent_id": actor.agent_id,
            "state": state,
            "body_free": True,
            "execution_authority": False,
        }
    )
