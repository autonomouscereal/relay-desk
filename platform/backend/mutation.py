"""Transactional mutation and idempotency orchestration."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from aiohttp import web

from .auth import auth_context, session_free_path
from .db import Database, EventSpec, emit_event
from .errors import ApiError
from .validation import content_hash, idempotency_key


@dataclass(slots=True)
class MutationResponse:
    body: dict[str, Any]
    status: int
    event_id: int


def mutation_success(data: Any, event_id: int, status: int = 200) -> MutationResponse:
    return MutationResponse(
        {"ok": True, "data": data, "event_id": event_id},
        status,
        event_id,
    )


def mutation_failure(
    status: int,
    code: str,
    message: str,
    details: dict[str, Any],
    event_id: int,
) -> MutationResponse:
    return MutationResponse(
        {
            "ok": False,
            "error": {"code": code, "message": message, "details": details},
        },
        status,
        event_id,
    )


Operation = Callable[[Any, str], Awaitable[MutationResponse]]
BodyTransform = Callable[[dict[str, Any]], dict[str, Any]]
ReplayGuard = Callable[[Any, dict[str, Any]], Awaitable[None]]


def _idempotency_actor_key(context: Any, *, session_free: bool = False) -> str:
    """Namespace replay records to the exact authenticated authority."""
    if session_free:
        # Topic retries survive native-session replacement and endpoint failover.
        # Handlers revalidate membership and operation capabilities before replay.
        return f"topic-agent:{context.agent_id}"
    if context.is_admin:
        # Preserve the existing administrator namespace. The configured admin
        # credential is not represented by an agent_tokens row/token_id.
        base = context.agent_id
    elif context.token_id is not None:
        base = f"token:{context.token_id}"
    else:
        # Preserve the existing loopback-development namespace. Production
        # agent credentials always carry a token_id.
        base = context.agent_id
    if context.session_id is not None:
        return f"{base}:session:{context.session_id}"
    return base


async def execute_mutation(
    request: web.Request,
    logical_payload: dict[str, Any],
    operation: Operation,
    *,
    store_transform: BodyTransform | None = None,
    replay_transform: BodyTransform | None = None,
    replay_guard: ReplayGuard | None = None,
) -> web.Response:
    context = auth_context(request)
    key = idempotency_key(request)
    request_digest = content_hash(
        {"method": request.method, "path": request.path, "body": logical_payload}
    )
    topic_operation = session_free_path(request.path)
    actor_key = _idempotency_actor_key(context, session_free=topic_operation)
    if not topic_operation and getattr(request.app.get('config'),'lan_declared_identity',False) is True:
        from .lan_identity import peer_ip
        actor_key='lan:'+peer_ip(request)+':'+actor_key
    database: Database = request.app["database"]
    pool = database.require_pool()
    result: MutationResponse | None = None
    conflict: ApiError | None = None

    async with pool.acquire() as connection:
        async with connection.transaction():
            if getattr(context,'lan_ordinary',False) is True:
                from .lan_identity import peer_ip
                await connection.execute("SELECT set_config('agent_coordination.lan_trusted_ordinary','on',true),set_config('agent_coordination.lan_source_ip',$1,true)",peer_ip(request))
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                f"coordd:idempotency:{actor_key}:{key}",
            )
            previous = await connection.fetchrow(
                """
                SELECT request_sha256, response_status, response_body, event_id
                FROM agent_coordination.idempotency_records
                WHERE actor_key = $1 AND idempotency_key = $2
                """,
                actor_key,
                key,
            )
            if previous:
                if previous["request_sha256"] != request_digest:
                    event = await emit_event(
                        connection,
                        EventSpec(
                            event_type="IDEMPOTENCY_CONFLICT",
                            actor_agent_id=context.agent_id,
                            actor_session_id=context.session_id,
                            idempotency_key=key,
                            payload={
                                "original_request_sha256": previous["request_sha256"],
                                "conflicting_request_sha256": request_digest,
                                "method": request.method,
                                "path": request.path,
                            },
                        ),
                    )
                    conflict = ApiError(
                        409,
                        "idempotency_conflict",
                        "Idempotency-Key was already used for different content",
                        {"audit_event_id": event["event_id"]},
                    )
                else:
                    body = copy.deepcopy(previous["response_body"])
                    if replay_guard:
                        await replay_guard(connection, body)
                    if replay_transform:
                        body = replay_transform(body)
                    result = MutationResponse(
                        body,
                        previous["response_status"],
                        previous["event_id"] or 0,
                    )
            else:
                result = await operation(connection, key)
                stored_body = copy.deepcopy(result.body)
                if store_transform:
                    stored_body = store_transform(stored_body)
                await connection.execute(
                    """
                    INSERT INTO agent_coordination.idempotency_records (
                        actor_key, idempotency_key, request_sha256,
                        response_status, response_body, event_id
                    ) VALUES ($1, $2, $3, $4, $5, $6)
                    """,
                    actor_key,
                    key,
                    request_digest,
                    result.status,
                    stored_body,
                    result.event_id,
                )

    if conflict:
        raise conflict
    assert result is not None
    return web.json_response(result.body, status=result.status)
