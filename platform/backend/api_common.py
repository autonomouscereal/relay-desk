"""Health, event, identity, session, and thread HTTP handlers."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import time
import uuid
from pathlib import Path
from typing import Any

import asyncpg
from aiohttp import web

from .api_channels import reject_channel_use
from .auth import (
    auth_context,
    require_admin,
    require_interactive_session,
    session_kind_for_scopes,
)
from .config import Config
from .db import (
    Database,
    EventSpec,
    emit_event,
    fetch_events,
    jsonable,
    newest_visible_event_id,
)
from .errors import ApiError, success
from .mutation import execute_mutation, mutation_success
from .validation import (
    content_hash,
    json_body,
    json_field,
    object_field,
    path_uuid,
    query_int,
    require_only,
    string_field,
    string_list_field,
    uuid_value,
    validate_agent_id,
)


def _ids_from_query(request: web.Request) -> tuple[uuid.UUID | None, uuid.UUID | None]:
    thread_raw = request.query.get("thread_id")
    task_raw = request.query.get("task_id")
    thread_id = (
        uuid_value(thread_raw, "thread_id", nullable=True) if thread_raw else None
    )
    task_id = uuid_value(task_raw, "task_id", nullable=True) if task_raw else None
    return thread_id, task_id


async def healthz(request: web.Request) -> web.Response:
    return success({"service": "coordd", "status": "healthy", "protocol": "ACP/1.0"})


async def readyz(request: web.Request) -> web.Response:
    database: Database = request.app["database"]
    try:
        pool = database.require_pool()
        async with pool.acquire() as connection:
            schema_ready = await connection.fetchval(
                """
                SELECT to_regclass('agent_coordination.events') IS NOT NULL
                   AND to_regclass('agent_coordination.task_acceptances') IS NOT NULL
                   AND to_regclass('agent_coordination.collaboration_windows') IS NOT NULL
                   AND to_regclass('agent_coordination.coordination_channels') IS NOT NULL
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'agent_coordination'
                         AND table_name = 'claim_sets'
                         AND column_name = 'fencing_barrier'
                   )
                   AND EXISTS (
                       SELECT 1 FROM information_schema.columns
                       WHERE table_schema = 'agent_coordination'
                         AND table_name = 'sessions'
                         AND column_name = 'auth_token_id'
                   )
                """
            )
            if not schema_ready:
                raise ApiError(
                    503,
                    "schema_not_ready",
                    "Database migrations have not been applied",
                )
            row = await connection.fetchrow(
                """
                SELECT current_database() AS database,
                       true AS schema_ready,
                       COALESCE(max(event_id), 0) AS newest_event_id
                FROM agent_coordination.events
                """
            )
        if not row:
            raise ApiError(
                503, "database_unavailable", "PostgreSQL readiness check failed"
            )
        return success(jsonable(row))
    except ApiError:
        raise
    except (asyncpg.PostgresError, RuntimeError, TimeoutError, OSError) as exc:
        raise ApiError(
            503, "database_unavailable", "PostgreSQL readiness check failed"
        ) from exc


async def snapshot(request: web.Request) -> web.Response:
    actor = auth_context(request)
    database: Database = request.app["database"]
    pool = database.require_pool()
    async with pool.acquire() as connection:
        agents = await connection.fetch(
            """
            SELECT a.agent_id, a.display_name, a.system, a.capabilities, a.constraints,
                   max(s.last_heartbeat_at) AS last_heartbeat_at
            FROM agent_coordination.agents a
            LEFT JOIN agent_coordination.sessions s
              ON s.agent_id = a.agent_id AND s.ended_at IS NULL
            WHERE a.enabled = true
            GROUP BY a.agent_id
            ORDER BY a.agent_id
            """
        )
        tasks = await connection.fetch(
            """
            SELECT t.*
            FROM agent_coordination.tasks t
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE t.state NOT IN ('complete', 'cancelled', 'failed')
              AND ($1::boolean OR $2 = ANY(th.participants))
            ORDER BY t.priority DESC, t.updated_at DESC
            """,
            actor.is_admin,
            actor.agent_id,
        )
        claims = await connection.fetch(
            """
            SELECT cs.*, COALESCE(jsonb_agg(jsonb_build_object(
                'kind', rc.kind, 'key', rc.resource_key, 'mode', rc.mode
            ) ORDER BY rc.resource_key), '[]'::jsonb) AS resources,
            cs.lease_expires_at <= clock_timestamp() AS lease_expired
            FROM agent_coordination.claim_sets cs
            JOIN agent_coordination.tasks t USING (task_id)
            JOIN agent_coordination.threads th USING (thread_id)
            LEFT JOIN agent_coordination.resource_claims rc USING (claim_set_id)
            WHERE cs.status IN ('active', 'recovery_requested')
              AND ($1::boolean OR $2 = ANY(th.participants))
            GROUP BY cs.claim_set_id
            ORDER BY cs.acquired_at
            """,
            actor.is_admin,
            actor.agent_id,
        )
        approvals = await connection.fetch(
            """
            SELECT a.*
            FROM agent_coordination.approvals a
            JOIN agent_coordination.tasks t USING (task_id)
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE a.status = 'pending'
              AND a.expires_at > clock_timestamp()
              AND (
                  $1::boolean
                  OR a.requested_by = $2
                  OR a.decided_by = $2
                  OR $2 = ANY(th.participants)
              )
            ORDER BY a.expires_at
            """,
            actor.is_admin,
            actor.agent_id,
        )
        newest_event_id = await newest_visible_event_id(
            connection, actor.agent_id, actor.is_admin
        )
        unread = await connection.fetchval(
            """
            SELECT count(*)
            FROM agent_coordination.messages m
            WHERE $1 = ANY(m.recipients)
              AND NOT EXISTS (
                  SELECT 1 FROM agent_coordination.message_acks a
                  WHERE a.message_id = m.message_id AND a.agent_id = $1
              )
            """,
            actor.agent_id,
        )
    return success(
        {
            "agents": [jsonable(row) for row in agents],
            "unread_count": unread,
            "active_tasks": [jsonable(row) for row in tasks],
            "active_claims": [jsonable(row) for row in claims],
            "pending_approvals": [jsonable(row) for row in approvals],
            "newest_event_id": newest_event_id,
        }
    )


async def events(request: web.Request) -> web.Response:
    actor = auth_context(request)
    after = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    limit = query_int(request, "limit", 100, 1, 500)
    thread_id, task_id = _ids_from_query(request)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await fetch_events(
            connection,
            after,
            limit,
            thread_id,
            task_id,
            actor_agent_id=actor.agent_id,
            is_admin=actor.is_admin,
        )
    return success(
        {"events": rows, "next_after": rows[-1]["event_id"] if rows else after}
    )


async def event_stream(request: web.Request) -> web.StreamResponse:
    actor = auth_context(request)
    header_cursor = request.headers.get("Last-Event-ID", "").strip()
    if header_cursor:
        try:
            cursor = int(header_cursor)
            if cursor < 0:
                raise ValueError
        except ValueError:
            cursor = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    else:
        cursor = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    thread_id, task_id = _ids_from_query(request)
    response = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache, no-store",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    await response.prepare(request)
    await response.write(b"retry: 2000\n\n")
    config: Config = request.app["config"]
    database: Database = request.app["database"]
    last_write = time.monotonic()
    try:
        while True:
            async with database.require_pool().acquire() as connection:
                batch = await fetch_events(
                    connection,
                    cursor,
                    500,
                    thread_id,
                    task_id,
                    actor_agent_id=actor.agent_id,
                    is_admin=actor.is_admin,
                )
            if batch:
                for event in batch:
                    encoded = json.dumps(
                        event, separators=(",", ":"), ensure_ascii=False
                    )
                    await response.write(
                        f"id: {event['event_id']}\nevent: coord\ndata: {encoded}\n\n".encode(
                            "utf-8"
                        )
                    )
                    cursor = event["event_id"]
                    last_write = time.monotonic()
            else:
                now = time.monotonic()
                if now - last_write >= config.sse_heartbeat_seconds:
                    await response.write(b": heartbeat\n\n")
                    last_write = now
                await asyncio.sleep(config.sse_poll_seconds)
    except (ConnectionResetError, asyncio.CancelledError):
        pass
    return response


def _derive_agent_token(
    config: Config, agent_id: str, key: str, body: dict[str, Any]
) -> str:
    if not config.token_derivation_secret:
        raise ApiError(
            503,
            "token_issuer_not_configured",
            "COORD_TOKEN_DERIVATION_SECRET or COORD_ADMIN_TOKEN is required",
        )
    material = f"ACP/1.0\n{agent_id}\n{key}\n".encode("utf-8") + json.dumps(
        body, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    digest = hmac.new(
        config.token_derivation_secret.encode("utf-8"), material, hashlib.sha256
    ).digest()
    return "coord_" + base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


async def register_agent(request: web.Request) -> web.Response:
    actor = require_admin(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body, {"agent_id", "display_name", "system", "capabilities", "constraints"}
    )
    agent_id = validate_agent_id(string_field(body, "agent_id", maximum=64))
    display_name = string_field(body, "display_name", maximum=120)
    system = string_field(body, "system", maximum=120)
    capabilities = json_field(body, "capabilities", required=False)
    constraints = json_field(body, "constraints", required=False)
    logical = {
        "agent_id": agent_id,
        "display_name": display_name,
        "system": system,
        "capabilities": capabilities,
        "constraints": constraints,
    }

    async def operation(connection, key: str):
        token = _derive_agent_token(config, agent_id, key, logical)
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        if await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM agent_coordination.agents WHERE agent_id = $1)",
            agent_id,
        ):
            raise ApiError(409, "agent_exists", "Agent ID is already registered")
        await connection.execute(
            """
            INSERT INTO agent_coordination.agents
                (agent_id, display_name, system, capabilities, constraints)
            VALUES ($1, $2, $3, $4, $5)
            """,
            agent_id,
            display_name,
            system,
            capabilities,
            constraints,
        )
        await connection.execute(
            """
            INSERT INTO agent_coordination.agent_tokens
                (token_id, agent_id, token_sha256, scopes)
            VALUES ($1, $2, $3, ARRAY['interactive']::text[])
            """,
            uuid.uuid4(),
            agent_id,
            token_hash,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="AGENT_REGISTERED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                recipients=[agent_id],
                payload={
                    "agent_id": agent_id,
                    "display_name": display_name,
                    "system": system,
                    "capabilities": capabilities,
                    "constraints": constraints,
                },
            ),
        )
        return mutation_success(
            {
                "agent_id": agent_id,
                "display_name": display_name,
                "system": system,
                "token": token,
                "token_note": "Shown through deterministic issuance; only its SHA-256 is stored",
            },
            event["event_id"],
            201,
        )

    def stored(response: dict[str, Any]) -> dict[str, Any]:
        response["data"]["token"] = None
        response["data"]["token_note"] = (
            "Token is derived at response time and is not stored"
        )
        return response

    def replayed(response: dict[str, Any]) -> dict[str, Any]:
        from .validation import idempotency_key

        response["data"]["token"] = _derive_agent_token(
            config, agent_id, idempotency_key(request), logical
        )
        response["data"]["token_note"] = (
            "Replayed deterministically; only its SHA-256 is stored"
        )
        return response

    return await execute_mutation(
        request, logical, operation, store_transform=stored, replay_transform=replayed
    )


async def start_session(request: web.Request) -> web.Response:
    actor = auth_context(request)
    agent_id = validate_agent_id(request.match_info["agent_id"])
    if actor.is_admin or actor.agent_id != agent_id:
        raise ApiError(
            403,
            "identity_mismatch",
            "Only an agent credential can start its own session",
        )
    session_kind = session_kind_for_scopes(actor.scopes)
    if session_kind == "dispatcher":
        raise ApiError(
            403,
            "dispatcher_forbidden",
            "Dispatcher credentials cannot create sessions",
        )
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"client_version", "metadata"})
    client_version = string_field(body, "client_version", maximum=120)
    metadata = object_field(body, "metadata")
    logical = {
        "agent_id": agent_id,
        "client_version": client_version,
        "metadata": metadata,
        "session_kind": session_kind,
    }

    async def operation(connection, key: str):
        if not await connection.fetchval(
            "SELECT enabled FROM agent_coordination.agents WHERE agent_id = $1",
            agent_id,
        ):
            raise ApiError(404, "agent_not_found", "Agent is not registered or enabled")
        session_id = uuid.uuid4()
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.sessions
                (session_id, agent_id, client_version, metadata,
                 auth_token_id, session_kind)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING *
            """,
            session_id,
            agent_id,
            client_version,
            metadata,
            actor.token_id,
            session_kind,
        )
        if config.lan_declared_identity and config.lan_trusted_ordinary:
            from .lan_identity import peer_ip
            await connection.execute('''INSERT INTO agent_coordination.lan_session_attribution(session_id,declared_agent_id,source_ip)
                VALUES($1,$2,$3::inet)''',session_id,actor.agent_id,peer_ip(request))
        event = await emit_event(
            connection,
            EventSpec(
                event_type="SESSION_STARTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id
                if actor.agent_id == agent_id
                else actor.session_id,
                idempotency_key=key,
                recipients=[agent_id],
                payload={"session": jsonable(row)},
            ),
        )
        return mutation_success({"session": jsonable(row)}, event["event_id"], 201)

    return await execute_mutation(request, logical, operation)


async def heartbeat_session(request: web.Request) -> web.Response:
    actor = auth_context(request)
    if actor.is_admin:
        raise ApiError(
            403,
            "session_owner_required",
            "An admin cannot heartbeat an agent session",
        )
    if session_kind_for_scopes(actor.scopes) == "dispatcher":
        raise ApiError(
            403,
            "dispatcher_forbidden",
            "Dispatcher credentials cannot heartbeat sessions",
        )
    session_id = path_uuid(request, "session_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, set())
    logical = {"session_id": str(session_id)}

    async def operation(connection, key: str):
        row = await connection.fetchrow(
            "SELECT * FROM agent_coordination.sessions WHERE session_id = $1 FOR UPDATE",
            session_id,
        )
        if not row:
            raise ApiError(404, "session_not_found", "Session does not exist")
        if row["agent_id"] != actor.agent_id:
            raise ApiError(403, "identity_mismatch", "Session belongs to another agent")
        if row["auth_token_id"] != actor.token_id:
            raise ApiError(
                403,
                "session_token_mismatch",
                "Session is bound to a different credential",
            )
        if row["session_kind"] != session_kind_for_scopes(actor.scopes):
            raise ApiError(
                403,
                "session_scope_mismatch",
                "Credential scope no longer matches the session kind",
            )
        if row["ended_at"] is not None:
            raise ApiError(409, "session_ended", "Session is already ended")
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.sessions
            SET last_heartbeat_at = clock_timestamp()
            WHERE session_id = $1
            RETURNING *
            """,
            session_id,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="SESSION_HEARTBEAT",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=key,
                recipients=[row["agent_id"]],
                payload={
                    "session_id": str(session_id),
                    "last_heartbeat_at": jsonable(updated["last_heartbeat_at"]),
                },
            ),
        )
        return mutation_success({"session": jsonable(updated)}, event["event_id"])

    return await execute_mutation(request, logical, operation)


async def end_session(request: web.Request) -> web.Response:
    actor = require_interactive_session(request, require_fresh=False)
    session_id = path_uuid(request, "session_id")
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "Path session must match X-Session-ID")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"reason"})
    reason = string_field(body, "reason", maximum=5000)
    logical = {"session_id": str(session_id), "reason": reason}

    async def operation(connection, key: str):
        row = await connection.fetchrow(
            """
            SELECT * FROM agent_coordination.sessions
            WHERE session_id = $1 FOR UPDATE
            """,
            session_id,
        )
        if not row:
            raise ApiError(404, "session_not_found", "Session does not exist")
        if (
            row["agent_id"] != actor.agent_id
            or row["auth_token_id"] != actor.token_id
            or (row["session_kind"] != "interactive" and not (actor.lan_ordinary and row['session_kind']=='legacy'))
        ):
            raise ApiError(
                403,
                "session_token_mismatch",
                "Session is not the caller's token-bound interactive session",
            )
        if row["ended_at"] is not None:
            raise ApiError(409, "session_ended", "Session is already ended")
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.sessions
            SET ended_at = clock_timestamp()
            WHERE session_id = $1
            RETURNING *
            """,
            session_id,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="SESSION_ENDED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=key,
                recipients=[actor.agent_id],
                payload={
                    "session_id": str(session_id),
                    "reason_sha256": content_hash(reason),
                    "ended_at": jsonable(updated["ended_at"]),
                },
            ),
        )
        return mutation_success({"session": jsonable(updated)}, event["event_id"])

    return await execute_mutation(request, logical, operation)


async def list_agents(request: web.Request) -> web.Response:
    actor = auth_context(request)
    config: Config = request.app["config"]
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT a.*,
                   presence.last_heartbeat_at,
                   presence.session_id,
            (presence.last_heartbeat_at > clock_timestamp() - ($1::integer * interval '1 second')) AS present,
                   COALESCE(active.active_tasks, '[]'::jsonb) AS active_tasks
            FROM agent_coordination.agents a
            LEFT JOIN LATERAL (
                SELECT s.session_id, s.last_heartbeat_at
                FROM agent_coordination.sessions s
                WHERE s.agent_id = a.agent_id AND s.ended_at IS NULL
                ORDER BY s.last_heartbeat_at DESC LIMIT 1
            ) presence ON true
            LEFT JOIN LATERAL (
                SELECT jsonb_agg(jsonb_build_object(
                    'task_id', t.task_id, 'title', t.title, 'state', t.state, 'version', t.version
                ) ORDER BY t.updated_at DESC) AS active_tasks
                FROM agent_coordination.tasks t
                JOIN agent_coordination.threads th USING (thread_id)
                WHERE a.agent_id = ANY(t.assignees)
                  AND t.state NOT IN ('complete', 'cancelled', 'failed')
                  AND ($2::boolean OR $3 = ANY(th.participants))
            ) active ON true
            WHERE a.enabled = true
            ORDER BY a.agent_id
            """,
            config.presence_seconds,
            actor.is_admin,
            actor.agent_id,
        )
    return success({"agents": [jsonable(row) for row in rows]})


async def create_thread(request: web.Request) -> web.Response:
    actor = auth_context(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"title", "participants", "metadata"})
    title = string_field(body, "title", maximum=240)
    participants = list(dict.fromkeys(
        validate_agent_id(item, "participants")
        for item in string_list_field(body, "participants")
    ))
    if not actor.is_admin and actor.agent_id not in participants:
        participants.append(actor.agent_id)
    metadata = object_field(body, "metadata")
    logical = {"title": title, "participants": participants, "metadata": metadata}

    async def operation(connection, key: str):
        thread_id = uuid.uuid4()
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.threads
                (thread_id, title, created_by, participants, metadata)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING *
            """,
            thread_id,
            title,
            actor.agent_id,
            participants,
            metadata,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="THREAD_CREATED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=thread_id,
                recipients=participants,
                payload={"thread": jsonable(row)},
            ),
        )
        thread_data = jsonable(row)
        return mutation_success(
            {**thread_data, "thread": thread_data}, event["event_id"], 201
        )

    return await execute_mutation(request, logical, operation)


async def list_threads(request: web.Request) -> web.Response:
    actor = auth_context(request)
    limit = query_int(request, "limit", 100, 1, 500)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT t.*,
                   (SELECT count(*) FROM agent_coordination.messages m
                    WHERE m.thread_id = t.thread_id
                      AND ($1::boolean OR m.sender_agent_id = $2 OR $2 = ANY(m.recipients))) AS message_count,
                   (SELECT max(m.created_at) FROM agent_coordination.messages m
                    WHERE m.thread_id = t.thread_id
                      AND ($1::boolean OR m.sender_agent_id = $2 OR $2 = ANY(m.recipients))) AS last_message_at
            FROM agent_coordination.threads t
            WHERE $1::boolean OR $2 = ANY(t.participants)
            ORDER BY COALESCE((
                SELECT max(m.created_at) FROM agent_coordination.messages m
                WHERE m.thread_id = t.thread_id
                  AND ($1::boolean OR m.sender_agent_id = $2 OR $2 = ANY(m.recipients))
            ), t.created_at) DESC
            LIMIT $3
            """,
            actor.is_admin,
            actor.agent_id,
            limit,
        )
    return success({"threads": [jsonable(row) for row in rows]})


async def get_thread(request: web.Request) -> web.Response:
    actor = auth_context(request)
    thread_id = path_uuid(request, "thread_id")
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        thread = await connection.fetchrow(
            "SELECT * FROM agent_coordination.threads WHERE thread_id = $1", thread_id
        )
        if not thread:
            raise ApiError(404, "thread_not_found", "Thread does not exist")
        if not actor.is_admin and actor.agent_id not in thread["participants"]:
            raise ApiError(
                403, "thread_forbidden", "Identity is not a thread participant"
            )
        await reject_channel_use(connection, thread_id, purpose="read")
        messages = await connection.fetch(
            """
            SELECT * FROM agent_coordination.messages
            WHERE thread_id = $1
              AND ($2::boolean OR sender_agent_id = $3 OR $3 = ANY(recipients))
            ORDER BY created_at, message_id
            """,
            thread_id,
            actor.is_admin,
            actor.agent_id,
        )
        tasks = await connection.fetch(
            "SELECT * FROM agent_coordination.tasks WHERE thread_id = $1 ORDER BY created_at, task_id",
            thread_id,
        )
    return success(
        {
            "thread": jsonable(thread),
            "messages": [jsonable(row) for row in messages],
            "tasks": [jsonable(row) for row in tasks],
        }
    )


async def index(request: web.Request) -> web.Response:
    config: Config = request.app["config"]
    candidate = config.static_dir
    if candidate is None:
        bundled = Path(__file__).resolve().parent.parent / "web" / "dist"
        candidate = bundled if bundled.is_dir() else None
    if candidate and (candidate / "index.html").is_file():
        return web.FileResponse(candidate / "index.html")
    return success(
        {
            "service": "Relay Desk coordd",
            "protocol": "ACP/1.0",
            "health": "/healthz",
            "api": "/v1",
        }
    )


async def static_asset(request: web.Request) -> web.Response:
    config: Config = request.app["config"]
    root = config.static_dir or (
        Path(__file__).resolve().parent.parent / "web" / "dist"
    )
    relative = request.match_info["path"]
    target = (root / "assets" / relative).resolve()
    assets_root = (root / "assets").resolve()
    if assets_root not in target.parents or not target.is_file():
        raise ApiError(404, "asset_not_found", "Static asset does not exist")
    response = web.FileResponse(target)
    response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    return response
