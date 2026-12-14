"""Non-authoritative global and project coordination channels."""

from __future__ import annotations

import re
import uuid
from typing import Any

import asyncpg
from aiohttp import web

from .auth import AuthContext, auth_context
from .config import Config
from .db import Database, EventSpec, emit_event, jsonable
from .errors import ApiError, success
from .mutation import execute_mutation, mutation_success
from .validation import (
    canonical_json,
    enum_field,
    json_body,
    object_field,
    path_uuid,
    query_int,
    require_only,
    string_field,
    string_list_field,
    uuid_value,
    validate_agent_id,
)

GLOBAL_CHANNEL_KEY = "lobby"
GLOBAL_CHANNEL_TITLE = "Relay Global Lobby"
CHANNEL_KINDS = {"global", "project"}
CHANNEL_MESSAGE_TYPES = {"ANNOUNCEMENT", "REFERRAL", "QUESTION", "STATUS"}
CHANNEL_KEY_RE = re.compile(r"^[a-z0-9][a-z0-9._:/-]{0,127}$")
CHANNEL_LOCK_NAMESPACE = "agent_coordination.coordination_channels:v1"
MAX_CHANNEL_BODY_CHARS = 2_000
MAX_CHANNEL_PAYLOAD_BYTES = 16_384


def _channel_descriptor(row: Any) -> dict[str, Any]:
    return {
        "thread_id": str(row["thread_id"]),
        "kind": row["kind"],
        "channel_key": row["channel_key"],
        "title": row["title"],
        "participants": list(row["participants"] or []),
        "created_at": jsonable(row["created_at"]),
        "execution_authority": False,
    }


async def _enabled_agents(connection: Any) -> list[str]:
    rows = await connection.fetch(
        """
        SELECT agent_id
        FROM agent_coordination.agents
        WHERE enabled = true
        ORDER BY agent_id
        """
    )
    return [row["agent_id"] for row in rows]


async def _ensure_channel_record(
    connection: Any,
    actor: AuthContext,
    *,
    kind: str,
    channel_key: str,
    title: str,
    participants: list[str],
    lock_timeout_ms: int = 3_000,
) -> tuple[dict[str, Any], bool]:
    """Create/reconcile one channel while serializing cross-token races."""

    await connection.fetchval(
        "SELECT set_config('lock_timeout', $1, true)",
        f"{lock_timeout_ms}ms",
    )
    try:
        await connection.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))",
            CHANNEL_LOCK_NAMESPACE,
            f"{kind}:{channel_key}",
        )
    except asyncpg.LockNotAvailableError as exc:
        raise ApiError(
            503,
            "channel_lock_timeout",
            "Timed out waiting to reconcile the coordination channel",
            {
                "retry_after_seconds": 1,
                "lock_timeout_ms": lock_timeout_ms,
            },
            headers={"Retry-After": "1"},
        ) from exc
    existing = await connection.fetchrow(
        """
        SELECT channel.thread_id, channel.kind, channel.channel_key,
               channel.created_at, thread.title, thread.participants
        FROM agent_coordination.coordination_channels channel
        JOIN agent_coordination.threads thread USING (thread_id)
        WHERE channel.kind = $1 AND channel.channel_key = $2
        FOR UPDATE OF thread
        """,
        kind,
        channel_key,
    )
    enabled_agents = await _enabled_agents(connection)
    enabled_set = set(enabled_agents)

    if kind == "global":
        desired_participants = enabled_agents
    else:
        unknown = sorted(set(participants).difference(enabled_set))
        if unknown:
            raise ApiError(
                422,
                "unknown_channel_participant",
                "Every project channel participant must be an enabled agent",
                {"participants": unknown},
            )
        desired_participants = sorted(set(participants))

    if existing:
        current_participants = set(existing["participants"] or [])
        if (
            kind == "project"
            and not actor.is_admin
            and actor.agent_id not in current_participants
        ):
            raise ApiError(
                403,
                "channel_forbidden",
                "Only a project channel member can reconcile its membership",
            )
        if kind == "project":
            desired_participants = sorted(
                current_participants.union(desired_participants)
            )
        desired_title = GLOBAL_CHANNEL_TITLE if kind == "global" else existing["title"]
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.threads
            SET participants = $2, title = $3
            WHERE thread_id = $1
            RETURNING thread_id, title, participants
            """,
            existing["thread_id"],
            desired_participants,
            desired_title,
        )
        channel = {
            "thread_id": existing["thread_id"],
            "kind": existing["kind"],
            "channel_key": existing["channel_key"],
            "created_at": existing["created_at"],
            "title": updated["title"],
            "participants": updated["participants"],
        }
        return channel, False

    thread_id = uuid.uuid4()
    metadata = {
        "coordination_channel": {"kind": kind, "channel_key": channel_key},
        "execution_authority": False,
    }
    thread = await connection.fetchrow(
        """
        INSERT INTO agent_coordination.threads
            (thread_id, title, created_by, participants, metadata)
        VALUES ($1, $2, 'relay-system', $3, $4)
        RETURNING thread_id, title, participants
        """,
        thread_id,
        title,
        desired_participants,
        metadata,
    )
    registry = await connection.fetchrow(
        """
        INSERT INTO agent_coordination.coordination_channels
            (thread_id, kind, channel_key)
        VALUES ($1, $2, $3)
        RETURNING thread_id, kind, channel_key, created_at
        """,
        thread_id,
        kind,
        channel_key,
    )
    return {
        "thread_id": registry["thread_id"],
        "kind": registry["kind"],
        "channel_key": registry["channel_key"],
        "created_at": registry["created_at"],
        "title": thread["title"],
        "participants": thread["participants"],
    }, True


async def ensure_channel(request: web.Request) -> web.Response:
    actor = auth_context(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"kind", "channel_key", "title", "participants"})
    kind = enum_field(body, "kind", CHANNEL_KINDS)

    if kind == "global":
        channel_key = string_field(
            body,
            "channel_key",
            required=False,
            default=GLOBAL_CHANNEL_KEY,
            maximum=128,
        ).lower()
        if channel_key != GLOBAL_CHANNEL_KEY:
            raise ApiError(
                422,
                "invalid_global_channel",
                f"The global channel key must be {GLOBAL_CHANNEL_KEY!r}",
            )
        if "participants" in body:
            raise ApiError(
                422,
                "global_membership_server_managed",
                "Global channel membership is managed by the server",
            )
        if "title" in body:
            raise ApiError(
                422,
                "global_title_server_managed",
                "The global channel title is managed by the server",
            )
        title = GLOBAL_CHANNEL_TITLE
        participants: list[str] = []
    else:
        channel_key = string_field(body, "channel_key", maximum=128).lower()
        if not CHANNEL_KEY_RE.fullmatch(channel_key):
            raise ApiError(
                422,
                "invalid_channel_key",
                "Project channel_key must use lowercase safe characters",
            )
        participants = list(
            dict.fromkeys(
                validate_agent_id(item, "participants")
                for item in string_list_field(
                    body, "participants", maximum_items=100, item_maximum=64
                )
            )
        )
        if not actor.is_admin and actor.agent_id not in participants:
            participants.append(actor.agent_id)
        participants.sort()
        title = string_field(
            body,
            "title",
            required=False,
            default=f"Project: {channel_key}",
            maximum=240,
        )

    logical = {
        "kind": kind,
        "channel_key": channel_key,
        "title": title,
        "participants": participants,
        "execution_authority": False,
    }

    async def operation(connection: Any, key: str):
        channel, created = await _ensure_channel_record(
            connection,
            actor,
            kind=kind,
            channel_key=channel_key,
            title=title,
            participants=participants,
            lock_timeout_ms=config.channel_lock_timeout_ms,
        )
        descriptor = _channel_descriptor(channel)
        event = await emit_event(
            connection,
            EventSpec(
                event_type="CHANNEL_CREATED" if created else "CHANNEL_ENSURED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=channel["thread_id"],
                recipients=list(channel["participants"] or []),
                payload={
                    "channel": descriptor,
                    "execution_authority": False,
                },
            ),
        )
        return mutation_success(
            {"channel": descriptor, "created": created, "execution_authority": False},
            event["event_id"],
            201 if created else 200,
        )

    return await execute_mutation(request, logical, operation)


async def list_channels(request: web.Request) -> web.Response:
    actor = auth_context(request)
    limit = query_int(request, "limit", 100, 1, 500)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT channel.thread_id, channel.kind, channel.channel_key,
                   channel.created_at, thread.title,
                   CASE
                       WHEN channel.kind = 'global' THEN ARRAY(
                           SELECT member.agent_id
                           FROM agent_coordination.agents member
                           WHERE member.enabled = true
                           ORDER BY member.agent_id
                       )
                       ELSE thread.participants
                   END AS participants
            FROM agent_coordination.coordination_channels channel
            JOIN agent_coordination.threads thread USING (thread_id)
            WHERE $1::boolean
               OR $2 = ANY(thread.participants)
               OR (
                   channel.kind = 'global'
                   AND EXISTS (
                       SELECT 1 FROM agent_coordination.agents actor_agent
                       WHERE actor_agent.agent_id = $2 AND actor_agent.enabled = true
                   )
               )
            ORDER BY channel.kind, channel.channel_key
            LIMIT $3
            """,
            actor.is_admin,
            actor.agent_id,
            limit,
        )
    return success(
        {
            "channels": [_channel_descriptor(row) for row in rows],
            "execution_authority": False,
        }
    )


async def _channel_for_actor(
    connection: Any, thread_id: uuid.UUID, actor: AuthContext, *, lock: bool = False
) -> Any:
    suffix = " FOR UPDATE OF thread" if lock else ""
    row = await connection.fetchrow(
        """
        SELECT channel.thread_id, channel.kind, channel.channel_key,
               channel.created_at, thread.title, thread.participants,
               EXISTS (
                   SELECT 1 FROM agent_coordination.agents actor_agent
                   WHERE actor_agent.agent_id = $2 AND actor_agent.enabled = true
               ) AS actor_enabled
        FROM agent_coordination.coordination_channels channel
        JOIN agent_coordination.threads thread USING (thread_id)
        WHERE channel.thread_id = $1
        """
        + suffix,
        thread_id,
        actor.agent_id,
    )
    if not row:
        raise ApiError(404, "channel_not_found", "Coordination channel does not exist")
    visible = (
        actor.is_admin
        or actor.agent_id in (row["participants"] or [])
        or (row["kind"] == "global" and row["actor_enabled"])
    )
    if not visible:
        raise ApiError(403, "channel_forbidden", "Identity is not a channel member")
    return row


def _feed_item(row: Any) -> dict[str, Any]:
    raw = jsonable(row)
    referral_state = raw.pop("referral_state", None)
    referral_reason = raw.pop("referral_reason", None)
    channel = {
        "thread_id": raw["thread_id"],
        "kind": raw.pop("channel_kind"),
        "channel_key": raw.pop("channel_key"),
        "title": raw.pop("channel_title"),
    }
    event_id = raw.pop("event_id")
    item = {
        "event_id": event_id,
        "channel": channel,
        "message": raw,
        "execution_authority": False,
    }
    if raw["type"] == "REFERRAL":
        state = referral_state or "tombstone"
        item["referral"] = {
            "state": state,
            "tombstone": state != "available",
            "reason": referral_reason,
        }
    return item


async def channel_feed(request: web.Request) -> web.Response:
    actor = auth_context(request)
    thread_id = path_uuid(request, "thread_id")
    after = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    limit = query_int(request, "limit", 100, 1, 500)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        await _channel_for_actor(connection, thread_id, actor)
        rows = await connection.fetch(
            """
            SELECT event.event_id, message.*,
                   channel.kind AS channel_kind, channel.channel_key,
                   thread.title AS channel_title,
                   CASE
                       WHEN message.type <> 'REFERRAL' THEN NULL
                       WHEN referral_thread.thread_id IS NULL THEN 'tombstone'
                       WHEN NOT (
                           $5::boolean
                           OR $6 = ANY(referral_thread.participants)
                           OR (
                               referral_channel.kind = 'global'
                               AND EXISTS (
                                   SELECT 1
                                   FROM agent_coordination.agents referral_actor
                                   WHERE referral_actor.agent_id = $6
                                     AND referral_actor.enabled = true
                               )
                           )
                       ) THEN 'tombstone'
                       WHEN message.payload ? 'target_task_id'
                            AND referral_task.task_id IS NULL THEN 'tombstone'
                       ELSE 'available'
                   END AS referral_state,
                   CASE
                       WHEN message.type <> 'REFERRAL' THEN NULL
                       WHEN referral_thread.thread_id IS NULL
                           THEN 'target_thread_missing'
                       WHEN NOT (
                           $5::boolean
                           OR $6 = ANY(referral_thread.participants)
                           OR (
                               referral_channel.kind = 'global'
                               AND EXISTS (
                                   SELECT 1
                                   FROM agent_coordination.agents referral_actor
                                   WHERE referral_actor.agent_id = $6
                                     AND referral_actor.enabled = true
                               )
                           )
                       ) THEN 'target_inaccessible'
                       WHEN message.payload ? 'target_task_id'
                            AND referral_task.task_id IS NULL
                           THEN 'target_task_missing_or_reassigned'
                       ELSE NULL
                   END AS referral_reason
            FROM agent_coordination.messages message
            JOIN LATERAL (
                SELECT event_id
                FROM agent_coordination.events event
                WHERE event.message_id = message.message_id
                  AND event.event_type = 'CHANNEL_MESSAGE_POSTED'
                ORDER BY event.event_id
                LIMIT 1
            ) event ON true
            JOIN agent_coordination.coordination_channels channel USING (thread_id)
            JOIN agent_coordination.threads thread USING (thread_id)
            LEFT JOIN agent_coordination.threads referral_thread
              ON message.type = 'REFERRAL'
             AND referral_thread.thread_id::text =
                 message.payload ->> 'target_thread_id'
            LEFT JOIN agent_coordination.coordination_channels referral_channel
              ON referral_channel.thread_id = referral_thread.thread_id
            LEFT JOIN agent_coordination.tasks referral_task
              ON message.type = 'REFERRAL'
             AND referral_task.task_id::text = message.payload ->> 'target_task_id'
             AND referral_task.thread_id = referral_thread.thread_id
            WHERE message.thread_id = $1
              AND event.event_id > $2
              AND message.type = ANY($4::text[])
            ORDER BY event.event_id
            LIMIT $3
            """,
            thread_id,
            after,
            limit,
            sorted(CHANNEL_MESSAGE_TYPES),
            actor.is_admin,
            actor.agent_id,
        )
    items = [_feed_item(row) for row in rows]
    return success(
        {
            "messages": items,
            "next_after": items[-1]["event_id"] if items else after,
            "thread_id": str(thread_id),
            "execution_authority": False,
        }
    )


async def aggregate_channel_feed(request: web.Request) -> web.Response:
    actor = auth_context(request)
    kind_raw = request.query.get("kind", "").strip().lower()
    if kind_raw not in CHANNEL_KINDS:
        raise ApiError(
            422,
            "invalid_query",
            "kind must be one of: global, project",
        )
    after = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    limit = query_int(request, "limit", 100, 1, 500)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        rows = await connection.fetch(
            """
            SELECT event.event_id, message.*,
                   channel.kind AS channel_kind, channel.channel_key,
                   thread.title AS channel_title,
                   CASE
                       WHEN message.type <> 'REFERRAL' THEN NULL
                       WHEN referral_thread.thread_id IS NULL THEN 'tombstone'
                       WHEN NOT (
                           $4::boolean
                           OR $5 = ANY(referral_thread.participants)
                           OR (
                               referral_channel.kind = 'global'
                               AND EXISTS (
                                   SELECT 1
                                   FROM agent_coordination.agents referral_actor
                                   WHERE referral_actor.agent_id = $5
                                     AND referral_actor.enabled = true
                               )
                           )
                       ) THEN 'tombstone'
                       WHEN message.payload ? 'target_task_id'
                            AND referral_task.task_id IS NULL THEN 'tombstone'
                       ELSE 'available'
                   END AS referral_state,
                   CASE
                       WHEN message.type <> 'REFERRAL' THEN NULL
                       WHEN referral_thread.thread_id IS NULL
                           THEN 'target_thread_missing'
                       WHEN NOT (
                           $4::boolean
                           OR $5 = ANY(referral_thread.participants)
                           OR (
                               referral_channel.kind = 'global'
                               AND EXISTS (
                                   SELECT 1
                                   FROM agent_coordination.agents referral_actor
                                   WHERE referral_actor.agent_id = $5
                                     AND referral_actor.enabled = true
                               )
                           )
                       ) THEN 'target_inaccessible'
                       WHEN message.payload ? 'target_task_id'
                            AND referral_task.task_id IS NULL
                           THEN 'target_task_missing_or_reassigned'
                       ELSE NULL
                   END AS referral_reason
            FROM agent_coordination.messages message
            JOIN LATERAL (
                SELECT event_id
                FROM agent_coordination.events event
                WHERE event.message_id = message.message_id
                  AND event.event_type = 'CHANNEL_MESSAGE_POSTED'
                ORDER BY event.event_id
                LIMIT 1
            ) event ON true
            JOIN agent_coordination.coordination_channels channel USING (thread_id)
            JOIN agent_coordination.threads thread USING (thread_id)
            LEFT JOIN agent_coordination.threads referral_thread
              ON message.type = 'REFERRAL'
             AND referral_thread.thread_id::text =
                 message.payload ->> 'target_thread_id'
            LEFT JOIN agent_coordination.coordination_channels referral_channel
              ON referral_channel.thread_id = referral_thread.thread_id
            LEFT JOIN agent_coordination.tasks referral_task
              ON message.type = 'REFERRAL'
             AND referral_task.task_id::text = message.payload ->> 'target_task_id'
             AND referral_task.thread_id = referral_thread.thread_id
            WHERE channel.kind = $1
              AND event.event_id > $2
              AND message.type = ANY($6::text[])
              AND (
                  $4::boolean
                  OR $5 = ANY(thread.participants)
                  OR (
                      channel.kind = 'global'
                      AND EXISTS (
                          SELECT 1 FROM agent_coordination.agents actor_agent
                          WHERE actor_agent.agent_id = $5
                            AND actor_agent.enabled = true
                      )
                  )
              )
            ORDER BY event.event_id
            LIMIT $3
            """,
            kind_raw,
            after,
            limit,
            actor.is_admin,
            actor.agent_id,
            sorted(CHANNEL_MESSAGE_TYPES),
        )
    items = [_feed_item(row) for row in rows]
    return success(
        {
            "kind": kind_raw,
            "messages": items,
            "next_after": items[-1]["event_id"] if items else after,
            "execution_authority": False,
        }
    )


async def _validate_referral(
    connection: Any,
    actor: AuthContext,
    target_thread_id: uuid.UUID,
    target_task_id: uuid.UUID | None,
) -> None:
    target_thread = await connection.fetchrow(
        """
        SELECT thread.participants, channel.kind AS channel_kind,
               EXISTS (
                   SELECT 1 FROM agent_coordination.agents target_actor
                   WHERE target_actor.agent_id = $2
                     AND target_actor.enabled = true
               ) AS actor_enabled
        FROM agent_coordination.threads thread
        LEFT JOIN agent_coordination.coordination_channels channel USING (thread_id)
        WHERE thread.thread_id = $1
        """,
        target_thread_id,
        actor.agent_id,
    )
    if not target_thread:
        raise ApiError(422, "invalid_referral", "Referral target thread does not exist")
    visible = (
        actor.is_admin
        or actor.agent_id in (target_thread["participants"] or [])
        or (
            target_thread["channel_kind"] == "global"
            and target_thread["actor_enabled"]
        )
    )
    if not visible:
        raise ApiError(
            403,
            "referral_target_forbidden",
            "Sender is not a participant in the referral target thread",
        )
    if target_task_id is not None:
        task_thread_id = await connection.fetchval(
            "SELECT thread_id FROM agent_coordination.tasks WHERE task_id = $1",
            target_task_id,
        )
        if task_thread_id is None or task_thread_id != target_thread_id:
            raise ApiError(
                422,
                "invalid_referral",
                "Referral target task does not belong to the target thread",
            )


async def post_channel_message(request: web.Request) -> web.Response:
    actor = auth_context(request)
    thread_id = path_uuid(request, "thread_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"type", "body", "payload"})
    message_type = string_field(body, "type", maximum=80).upper()
    if message_type not in CHANNEL_MESSAGE_TYPES:
        raise ApiError(
            422,
            "invalid_channel_message_type",
            "Channel messages are limited to non-authoritative high-level types",
            {"allowed": sorted(CHANNEL_MESSAGE_TYPES)},
        )
    text = string_field(
        body,
        "body",
        minimum=0,
        maximum=MAX_CHANNEL_BODY_CHARS,
        strip=False,
    )
    payload = dict(object_field(body, "payload"))
    if len(canonical_json(payload).encode("utf-8")) > MAX_CHANNEL_PAYLOAD_BYTES:
        raise ApiError(
            413,
            "channel_payload_too_large",
            "Channel message payload exceeds the size limit",
        )

    target_thread_id: uuid.UUID | None = None
    target_task_id: uuid.UUID | None = None
    if message_type == "REFERRAL":
        extra_payload_fields = sorted(
            set(payload).difference({"target_thread_id", "target_task_id"})
        )
        if extra_payload_fields:
            raise ApiError(
                422,
                "invalid_channel_payload",
                "REFERRAL payload only accepts target thread/task pointers",
                {"fields": extra_payload_fields},
            )
        if "target_thread_id" not in payload:
            raise ApiError(
                422,
                "invalid_referral",
                "REFERRAL payload requires target_thread_id",
            )
        target_thread_id = uuid_value(payload["target_thread_id"], "target_thread_id")
        if "target_task_id" in payload:
            target_task_id = uuid_value(payload["target_task_id"], "target_task_id")
        payload["target_thread_id"] = str(target_thread_id)
        if target_task_id is not None:
            payload["target_task_id"] = str(target_task_id)
    elif payload:
        raise ApiError(
            422,
            "invalid_channel_payload",
            "This channel message type requires an empty sender payload",
            {"fields": sorted(payload)},
        )
    payload["execution_authority"] = False
    payload["channel_message"] = True
    logical = {
        "thread_id": str(thread_id),
        "type": message_type,
        "body": text,
        "payload": payload,
        "execution_authority": False,
    }

    async def operation(connection: Any, key: str):
        channel = await _channel_for_actor(connection, thread_id, actor, lock=True)
        if target_thread_id is not None:
            await _validate_referral(
                connection, actor, target_thread_id, target_task_id
            )

        if channel["kind"] == "global":
            members = await _enabled_agents(connection)
            if list(channel["participants"] or []) != members:
                await connection.execute(
                    """
                    UPDATE agent_coordination.threads
                    SET participants = $2
                    WHERE thread_id = $1
                    """,
                    thread_id,
                    members,
                )
        else:
            rows = await connection.fetch(
                """
                SELECT agent_id
                FROM agent_coordination.agents
                WHERE enabled = true AND agent_id = ANY($1::text[])
                ORDER BY agent_id
                """,
                list(channel["participants"] or []),
            )
            members = [row["agent_id"] for row in rows]
        recipients = [member for member in members if member != actor.agent_id]

        rate = await connection.fetchrow(
            """
            SELECT count(*)::integer AS message_count,
                   COALESCE(
                       GREATEST(
                           1,
                           CEIL(EXTRACT(EPOCH FROM (
                               min(created_at) + interval '1 minute'
                               - clock_timestamp()
                           )))::integer
                       ),
                       1
                   ) AS retry_after_seconds
            FROM agent_coordination.messages
            WHERE thread_id = $1
              AND sender_agent_id = $2
              AND created_at >= clock_timestamp() - interval '1 minute'
            """,
            thread_id,
            actor.agent_id,
        )
        if rate["message_count"] >= config.channel_message_rate_limit:
            retry_after = rate["retry_after_seconds"]
            raise ApiError(
                429,
                "channel_rate_limited",
                "Channel message burst limit exceeded",
                {
                    "limit": config.channel_message_rate_limit,
                    "window_seconds": 60,
                    "retry_after_seconds": retry_after,
                },
                headers={"Retry-After": str(retry_after)},
            )

        message_payload = {
            **payload,
            "channel_kind": channel["kind"],
            "channel_key": channel["channel_key"],
            "execution_authority": False,
        }
        if (
            len(canonical_json(message_payload).encode("utf-8"))
            > MAX_CHANNEL_PAYLOAD_BYTES
        ):
            raise ApiError(
                413,
                "channel_payload_too_large",
                "Stamped channel message payload exceeds the size limit",
            )

        message_id = uuid.uuid4()
        message = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.messages (
                message_id, thread_id, sender_agent_id, sender_session_id,
                recipients, type, body, requires_ack, priority, payload
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, false, 'normal', $8)
            RETURNING *
            """,
            message_id,
            thread_id,
            actor.agent_id,
            actor.session_id,
            recipients,
            message_type,
            text,
            message_payload,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="CHANNEL_MESSAGE_POSTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=thread_id,
                message_id=message_id,
                recipients=recipients,
                payload={
                    "message_id": str(message_id),
                    "type": message_type,
                    "sender_agent_id": actor.agent_id,
                    "sender_session_id": str(actor.session_id)
                    if actor.session_id
                    else None,
                    "channel": {
                        "thread_id": str(thread_id),
                        "kind": channel["kind"],
                        "channel_key": channel["channel_key"],
                    },
                    "referral": {
                        key: payload[key]
                        for key in ("target_thread_id", "target_task_id")
                        if key in payload
                    }
                    if message_type == "REFERRAL"
                    else None,
                    "body_free": True,
                    "execution_authority": False,
                },
            ),
        )
        return mutation_success(
            {
                "message": jsonable(message),
                "recipients": recipients,
                "channel": {
                    "thread_id": str(thread_id),
                    "kind": channel["kind"],
                    "channel_key": channel["channel_key"],
                },
                "execution_authority": False,
            },
            event["event_id"],
            201,
        )

    return await execute_mutation(request, logical, operation)


async def reject_channel_use(
    connection: Any, thread_id: uuid.UUID, *, purpose: str
) -> None:
    channel = await connection.fetchrow(
        """
        SELECT kind, channel_key
        FROM agent_coordination.coordination_channels
        WHERE thread_id = $1
        """,
        thread_id,
    )
    if not channel:
        return
    if purpose == "task":
        raise ApiError(
            422,
            "channel_task_forbidden",
            "Tasks must be created in an ordinary exact-scope thread",
            {"kind": channel["kind"], "channel_key": channel["channel_key"]},
        )
    if purpose == "read":
        raise ApiError(
            409,
            "channel_feed_required",
            "Use the typed channel feed to read coordination channel messages",
            {"kind": channel["kind"], "channel_key": channel["channel_key"]},
        )
    raise ApiError(
        409,
        "channel_endpoint_required",
        "Use the channel message endpoint for coordination channel messages",
        {"kind": channel["kind"], "channel_key": channel["channel_key"]},
    )
