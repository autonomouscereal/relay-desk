"""Raw asyncpg access, migrations, and immutable event hashing."""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg

from .config import Config
from .validation import canonical_json

GENESIS_HASH = "0" * 64

EVENT_HASH_FIELDS = (
    "event_id",
    "event_uuid",
    "schema_version",
    "protocol_version",
    "event_type",
    "idempotency_key",
    "actor_agent_id",
    "actor_session_id",
    "thread_id",
    "task_id",
    "message_id",
    "claim_set_id",
    "artifact_id",
    "approval_id",
    "correlation_id",
    "causation_id",
    "recipients",
    "ack_required",
    "payload",
    "occurred_at",
    "previous_event_hash",
)


async def _configure_connection(connection: asyncpg.Connection) -> None:
    for type_name in ("json", "jsonb"):
        await connection.set_type_codec(
            type_name,
            schema="pg_catalog",
            encoder=lambda value: json.dumps(
                value, separators=(",", ":"), ensure_ascii=False
            ),
            decoder=json.loads,
        )


def jsonable(value: Any) -> Any:
    if isinstance(value, asyncpg.Record):
        return {key: jsonable(item) for key, item in value.items()}
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (datetime, date)):
        if isinstance(value, datetime) and value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, bytes):
        return value.hex()
    return value


def _canonical_event_timestamp(value: datetime | str) -> str:
    """Normalize database or API timestamps to the ACP/1.0 hash representation."""
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise TypeError("occurred_at must be a datetime or ISO-8601 string")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")


def event_hash_payload(event: Any) -> dict[str, Any]:
    """Return the exact API-reproducible logical envelope covered by the hash."""
    normalized = jsonable(event)
    payload = {field: normalized.get(field) for field in EVENT_HASH_FIELDS}
    payload["occurred_at"] = _canonical_event_timestamp(payload["occurred_at"])
    return payload


def recompute_event_hash(event: Any) -> str:
    """Recompute an event hash from a database row or its JSON API form."""
    return hashlib.sha256(
        canonical_json(event_hash_payload(event)).encode("utf-8")
    ).hexdigest()


class _PoolAcquireProxy:
    """Apply the configured default acquire timeout to pool.acquire() calls."""

    def __init__(self, pool: asyncpg.Pool, default_timeout: float) -> None:
        self._pool = pool
        self._default_timeout = default_timeout

    def acquire(self, *, timeout: float | None = None):
        return self._pool.acquire(
            timeout=self._default_timeout if timeout is None else timeout
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._pool, name)


class Database:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.pool: asyncpg.Pool | None = None
        self._connect_lock = asyncio.Lock()

    async def connect(self) -> None:
        async with self._connect_lock:
            if self.pool is not None:
                return
            if not self.config.database_dsn:
                raise RuntimeError("COORD_DATABASE_DSN is required")
            self.pool = await asyncpg.create_pool(
                dsn=self.config.database_dsn,
                min_size=self.config.pool_min_size,
                max_size=self.config.pool_max_size,
                timeout=self.config.pool_acquire_timeout_seconds,
                command_timeout=self.config.command_timeout_seconds,
                init=_configure_connection,
            )

    async def close(self) -> None:
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    def acquire(self, *, timeout: float | None = None):
        effective = (
            self.config.pool_acquire_timeout_seconds
            if timeout is None
            else timeout
        )
        return self.require_pool().acquire(timeout=effective)

    def require_pool(self) -> asyncpg.Pool:
        if self.pool is None:
            raise asyncpg.PostgresConnectionError("database pool is not initialized")
        return _PoolAcquireProxy(  # type: ignore[return-value]
            self.pool, self.config.pool_acquire_timeout_seconds
        )


async def apply_migrations(dsn: str, migrations_dir: Path) -> list[str]:
    if not dsn:
        raise RuntimeError("COORD_DATABASE_DSN is required")
    connection = await asyncpg.connect(dsn=dsn)
    applied: list[str] = []
    try:
        await _configure_connection(connection)
        await connection.execute(
            "SELECT pg_advisory_lock(hashtext('coordd:migrations'))"
        )
        try:
            for path in sorted(migrations_dir.glob("*.sql")):
                sql = path.read_text(encoding="utf-8")
                digest = hashlib.sha256(sql.encode("utf-8")).hexdigest()
                exists = await connection.fetchval(
                    "SELECT to_regclass('agent_coordination.schema_migrations')"
                )
                previous = None
                if exists:
                    previous = await connection.fetchrow(
                        """
                        SELECT sha256
                        FROM agent_coordination.schema_migrations
                        WHERE migration_name = $1
                        """,
                        path.name,
                    )
                if previous:
                    if previous["sha256"] != digest:
                        raise RuntimeError(f"Migration checksum changed: {path.name}")
                    continue
                async with connection.transaction():
                    await connection.execute(sql)
                    await connection.execute(
                        """
                        INSERT INTO agent_coordination.schema_migrations
                            (migration_name, sha256)
                        VALUES ($1, $2)
                        """,
                        path.name,
                        digest,
                    )
                applied.append(path.name)
        finally:
            await connection.execute(
                "SELECT pg_advisory_unlock(hashtext('coordd:migrations'))"
            )
    finally:
        await connection.close()
    return applied


@dataclass(slots=True)
class EventSpec:
    event_type: str
    actor_agent_id: str
    actor_session_id: uuid.UUID | None
    idempotency_key: str
    payload: dict[str, Any]
    thread_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    message_id: uuid.UUID | None = None
    claim_set_id: uuid.UUID | None = None
    artifact_id: uuid.UUID | None = None
    approval_id: uuid.UUID | None = None
    correlation_id: uuid.UUID | None = None
    causation_id: uuid.UUID | None = None
    recipients: list[str] | None = None
    ack_required: bool = False


async def emit_event(connection: asyncpg.Connection, spec: EventSpec) -> dict[str, Any]:
    from .lan_identity import attribution
    declared = attribution.get()
    if declared:
        spec.payload = {**spec.payload, '_attribution':dict(declared)}
    # A single transaction-scoped lock makes the previous hash and allocated event ID atomic.
    await connection.execute(
        "SELECT pg_advisory_xact_lock(hashtext('agent_coordination:event_chain'))"
    )
    event_id = await connection.fetchval(
        "SELECT nextval('agent_coordination.events_event_id_seq')"
    )
    occurred_at = await connection.fetchval("SELECT clock_timestamp()")
    previous_hash = await connection.fetchval(
        "SELECT event_hash FROM agent_coordination.events ORDER BY event_id DESC LIMIT 1"
    )
    previous_hash = previous_hash or GENESIS_HASH
    event_uuid = uuid.uuid4()
    correlation_id = spec.correlation_id or uuid.uuid4()
    logical = {
        "event_id": event_id,
        "event_uuid": str(event_uuid),
        "schema_version": 1,
        "protocol_version": "ACP/1.0",
        "event_type": spec.event_type,
        "idempotency_key": spec.idempotency_key,
        "actor_agent_id": spec.actor_agent_id,
        "actor_session_id": str(spec.actor_session_id)
        if spec.actor_session_id
        else None,
        "thread_id": str(spec.thread_id) if spec.thread_id else None,
        "task_id": str(spec.task_id) if spec.task_id else None,
        "message_id": str(spec.message_id) if spec.message_id else None,
        "claim_set_id": str(spec.claim_set_id) if spec.claim_set_id else None,
        "artifact_id": str(spec.artifact_id) if spec.artifact_id else None,
        "approval_id": str(spec.approval_id) if spec.approval_id else None,
        "correlation_id": str(correlation_id),
        "causation_id": str(spec.causation_id) if spec.causation_id else None,
        "recipients": spec.recipients or [],
        "ack_required": spec.ack_required,
        "payload": spec.payload,
        "occurred_at": _canonical_event_timestamp(occurred_at),
        "previous_event_hash": previous_hash,
    }
    event_hash = recompute_event_hash(logical)
    row = await connection.fetchrow(
        """
        INSERT INTO agent_coordination.events (
            event_id, event_uuid, schema_version, protocol_version, event_type,
            idempotency_key, actor_agent_id, actor_session_id, thread_id, task_id,
            message_id, claim_set_id, artifact_id, approval_id, correlation_id,
            causation_id, recipients, ack_required, payload, occurred_at,
            previous_event_hash, event_hash
        ) VALUES (
            $1, $2, 1, 'ACP/1.0', $3, $4, $5, $6, $7, $8,
            $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20
        )
        RETURNING *
        """,
        event_id,
        event_uuid,
        spec.event_type,
        spec.idempotency_key,
        spec.actor_agent_id,
        spec.actor_session_id,
        spec.thread_id,
        spec.task_id,
        spec.message_id,
        spec.claim_set_id,
        spec.artifact_id,
        spec.approval_id,
        correlation_id,
        spec.causation_id,
        spec.recipients or [],
        spec.ack_required,
        spec.payload,
        occurred_at,
        previous_hash,
        event_hash,
    )
    await connection.execute(
        "SELECT pg_notify('agent_coordination_events', $1)", str(event_id)
    )
    return jsonable(row)


async def fetch_events(
    connection: asyncpg.Connection,
    after: int,
    limit: int,
    thread_id: uuid.UUID | None = None,
    task_id: uuid.UUID | None = None,
    *,
    actor_agent_id: str,
    is_admin: bool,
) -> list[dict[str, Any]]:
    rows = await connection.fetch(
        """
        SELECT e.*
        FROM agent_coordination.events e
        WHERE e.event_id > $1
          AND ($2::uuid IS NULL OR e.thread_id = $2)
          AND ($3::uuid IS NULL OR e.task_id = $3)
          AND (
              $5::boolean
              OR e.actor_agent_id = $6
              OR $6 = ANY(e.recipients)
              OR (
                  e.message_id IS NULL
                  AND (
                      EXISTS (
                          SELECT 1
                          FROM agent_coordination.threads th
                          WHERE th.thread_id = e.thread_id
                            AND $6 = ANY(th.participants)
                      )
                      OR EXISTS (
                          SELECT 1
                          FROM agent_coordination.tasks visible_task
                          JOIN agent_coordination.threads visible_thread
                            USING (thread_id)
                          WHERE visible_task.task_id = e.task_id
                            AND $6 = ANY(visible_thread.participants)
                      )
                  )
              )
          )
        ORDER BY e.event_id ASC
        LIMIT $4
        """,
        after,
        thread_id,
        task_id,
        limit,
        is_admin,
        actor_agent_id,
    )
    return [jsonable(row) for row in rows]


async def newest_visible_event_id(
    connection: asyncpg.Connection, actor_agent_id: str, is_admin: bool
) -> int:
    """Return the newest event cursor visible under the replay policy."""
    value = await connection.fetchval(
        """
        SELECT COALESCE(max(e.event_id), 0)
        FROM agent_coordination.events e
        WHERE $1::boolean
           OR e.actor_agent_id = $2
           OR $2 = ANY(e.recipients)
           OR (
               e.message_id IS NULL
               AND (
                   EXISTS (
                       SELECT 1
                       FROM agent_coordination.threads th
                       WHERE th.thread_id = e.thread_id
                         AND $2 = ANY(th.participants)
                   )
                   OR EXISTS (
                       SELECT 1
                       FROM agent_coordination.tasks visible_task
                       JOIN agent_coordination.threads visible_thread
                         USING (thread_id)
                       WHERE visible_task.task_id = e.task_id
                         AND $2 = ANY(visible_thread.participants)
                   )
               )
           )
        """,
        is_admin,
        actor_agent_id,
    )
    return int(value or 0)
