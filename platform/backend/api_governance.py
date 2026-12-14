"""Immutable artifacts, human approvals, and audit replay handlers."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import uuid
from typing import Any

from aiohttp import web

from .auth import auth_context, require_admin, require_interactive_session
from .config import Config
from .db import Database, EventSpec, emit_event, fetch_events, jsonable
from .errors import ApiError, success
from .mutation import execute_mutation, mutation_failure, mutation_success
from .validation import (
    enum_field,
    int_field,
    json_body,
    json_field,
    object_field,
    path_uuid,
    query_int,
    require_only,
    string_field,
    timestamp_field,
    uuid_field,
    uuid_value,
    validate_sha256,
)


def _decode_content(value: Any, maximum: int) -> bytes:
    if not isinstance(value, str):
        raise ApiError(422, "invalid_field", "content_base64 must be a string")
    if len(value) > ((maximum + 2) // 3) * 4 + 8:
        raise ApiError(
            413, "artifact_too_large", "Artifact exceeds the configured size limit"
        )
    try:
        decoded = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ApiError(
            422, "invalid_field", "content_base64 is not valid base64"
        ) from exc
    if len(decoded) > maximum:
        raise ApiError(
            413, "artifact_too_large", "Artifact exceeds the configured size limit"
        )
    return decoded


async def _artifact_request(
    request: web.Request, config: Config
) -> tuple[dict[str, Any], bytes | None]:
    content_type = request.content_type.lower()
    if content_type == "multipart/form-data":
        metadata: dict[str, Any] | None = None
        content: bytes | None = None
        file_name = ""
        file_media_type = ""
        reader = await request.multipart()
        async for part in reader:
            if part.name == "metadata":
                raw = await part.read(decode=True)
                if len(raw) > config.max_json_bytes:
                    raise ApiError(
                        413, "request_too_large", "Artifact metadata is too large"
                    )
                try:
                    parsed = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise ApiError(
                        400, "malformed_json", "Multipart metadata is not valid JSON"
                    ) from exc
                if not isinstance(parsed, dict):
                    raise ApiError(
                        400, "malformed_json", "Multipart metadata must be an object"
                    )
                metadata = parsed
            elif part.name == "file":
                file_name = part.filename or "artifact.bin"
                file_media_type = part.headers.get(
                    "Content-Type", "application/octet-stream"
                )
                chunks: list[bytes] = []
                length = 0
                while True:
                    chunk = await part.read_chunk(64 * 1024)
                    if not chunk:
                        break
                    length += len(chunk)
                    if length > config.max_artifact_bytes:
                        raise ApiError(
                            413,
                            "artifact_too_large",
                            "Artifact exceeds the configured size limit",
                        )
                    chunks.append(chunk)
                content = b"".join(chunks)
            else:
                # Unknown multipart fields are consumed but never interpreted.
                await part.release()
        if metadata is None:
            metadata = {}
        if content is None:
            raise ApiError(
                422, "missing_field", "Multipart uploads require a file part"
            )
        metadata.setdefault("name", file_name)
        metadata.setdefault("media_type", file_media_type)
        return metadata, content

    data = await json_body(
        request, config.max_artifact_bytes * 2 + config.max_json_bytes
    )
    content = (
        _decode_content(data["content_base64"], config.max_artifact_bytes)
        if "content_base64" in data
        else None
    )
    return data, content


async def create_artifact(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    config: Config = request.app["config"]
    body, content = await _artifact_request(request, config)
    require_only(
        body,
        {
            "task_id",
            "name",
            "media_type",
            "content_base64",
            "uri",
            "sha256",
            "byte_length",
            "metadata",
            "revision_of",
        },
    )
    task_id = uuid_field(body, "task_id", required=False)
    revision_of = uuid_field(body, "revision_of", required=False)
    name = string_field(body, "name", maximum=255)
    media_type = string_field(body, "media_type", maximum=255).lower()
    uri = string_field(body, "uri", required=False, default="", minimum=0, maximum=4096)
    metadata = object_field(body, "metadata")
    supplied_hash = string_field(
        body, "sha256", required=False, default="", minimum=0, maximum=64
    )

    if content is not None:
        actual_length = len(content)
        actual_hash = hashlib.sha256(content).hexdigest()
        if supplied_hash and validate_sha256(supplied_hash) != actual_hash:
            raise ApiError(
                422, "artifact_hash_mismatch", "Supplied SHA-256 does not match content"
            )
        if "byte_length" in body:
            claimed_length = int_field(
                body, "byte_length", minimum=0, maximum=config.max_artifact_bytes
            )
            if claimed_length != actual_length:
                raise ApiError(
                    422,
                    "artifact_length_mismatch",
                    "byte_length does not match content",
                )
    else:
        if not uri:
            raise ApiError(
                422,
                "artifact_content_required",
                "Metadata-only artifacts require an immutable URI",
            )
        actual_hash = validate_sha256(string_field(body, "sha256", maximum=64))
        actual_length = int_field(
            body, "byte_length", minimum=0, maximum=9_223_372_036_854_775_807
        )
    logical = {
        "task_id": str(task_id) if task_id else None,
        "revision_of": str(revision_of) if revision_of else None,
        "name": name,
        "media_type": media_type,
        "uri": uri or None,
        "sha256": actual_hash,
        "byte_length": actual_length,
        "metadata": metadata,
        "content_stored": content is not None,
    }

    async def operation(connection, key: str):
        thread_id = None
        recipients: list[str] = []
        if task_id:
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
                    403, "task_forbidden", "Identity is not a task participant"
                )
            thread_id = task["thread_id"]
            recipients = list(task["assignees"])
        artifact_id = uuid.uuid4()
        if revision_of:
            parent = await connection.fetchrow(
                "SELECT * FROM agent_coordination.artifacts WHERE artifact_id = $1",
                revision_of,
            )
            if not parent:
                raise ApiError(
                    404, "artifact_not_found", "Parent artifact does not exist"
                )
            if task_id != parent["task_id"]:
                raise ApiError(
                    422, "artifact_lineage_mismatch", "Revision must retain its task"
                )
            lineage_root = parent["lineage_root"]
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 1))",
                str(lineage_root),
            )
            revision = await connection.fetchval(
                "SELECT COALESCE(max(revision), 0) + 1 FROM agent_coordination.artifacts WHERE lineage_root = $1",
                lineage_root,
            )
        else:
            lineage_root = artifact_id
            revision = 1
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.artifacts (
                artifact_id, revision_of, lineage_root, revision,
                owner_agent_id, owner_session_id, task_id, name, uri,
                media_type, byte_length, sha256, content, metadata
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            RETURNING artifact_id, revision_of, lineage_root, revision,
                owner_agent_id, owner_session_id, task_id, name, uri,
                media_type, byte_length, sha256, metadata, created_at,
                content IS NOT NULL AS content_stored
            """,
            artifact_id,
            revision_of,
            lineage_root,
            revision,
            actor.agent_id,
            actor.session_id,
            task_id,
            name,
            uri or None,
            media_type,
            actual_length,
            actual_hash,
            content,
            metadata,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="ARTIFACT_REGISTERED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=thread_id,
                task_id=task_id,
                artifact_id=artifact_id,
                recipients=recipients,
                payload={"artifact": jsonable(row)},
            ),
        )
        return mutation_success({"artifact": jsonable(row)}, event["event_id"], 201)

    return await execute_mutation(request, logical, operation)


async def get_artifact(request: web.Request) -> web.Response:
    actor = auth_context(request)
    artifact_id = path_uuid(request, "artifact_id")
    include_content = request.query.get("content", "0").strip().lower() in {"1", "true"}
    config: Config = request.app["config"]
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        row = await connection.fetchrow(
            """
            SELECT a.*, th.participants
            FROM agent_coordination.artifacts a
            LEFT JOIN agent_coordination.tasks t ON t.task_id = a.task_id
            LEFT JOIN agent_coordination.threads th ON th.thread_id = t.thread_id
            WHERE a.artifact_id = $1
            """,
            artifact_id,
        )
    if not row:
        raise ApiError(404, "artifact_not_found", "Artifact does not exist")
    participants = row["participants"] or []
    if (
        not actor.is_admin
        and actor.agent_id != row["owner_agent_id"]
        and actor.agent_id not in participants
    ):
        raise ApiError(
            403, "artifact_forbidden", "Identity cannot access this artifact"
        )
    result = jsonable(row)
    result.pop("participants", None)
    content = row["content"]
    result.pop("content", None)
    result["content_stored"] = content is not None
    if include_content:
        if content is None:
            result["content_base64"] = None
        elif len(content) > config.max_artifact_bytes:
            raise ApiError(
                413, "artifact_too_large", "Artifact exceeds content response policy"
            )
        else:
            result["content_base64"] = base64.b64encode(content).decode("ascii")
    return success({"artifact": result})


async def request_approval(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body,
        {"task_id", "action", "target", "scope_hash", "risk", "expires_at", "evidence"},
    )
    task_id = uuid_field(body, "task_id")
    action = string_field(body, "action", maximum=240)
    target = string_field(body, "target", maximum=4096)
    scope_hash = validate_sha256(
        string_field(body, "scope_hash", maximum=64), "scope_hash"
    )
    risk = enum_field(body, "risk", {"low", "medium", "high", "critical"})
    expires_at = timestamp_field(body, "expires_at")
    evidence = json_field(body, "evidence", required=False)
    logical = {
        "task_id": str(task_id),
        "action": action,
        "target": target,
        "scope_hash": scope_hash,
        "risk": risk,
        "expires_at": expires_at.isoformat(),
        "evidence": evidence,
    }

    async def operation(connection, key: str):
        if not await connection.fetchval("SELECT $1 > clock_timestamp()", expires_at):
            raise ApiError(422, "approval_expired", "expires_at must be in the future")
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
            raise ApiError(403, "task_forbidden", "Identity is not a task participant")
        if task["state"] in {"complete", "cancelled", "failed"}:
            raise ApiError(
                409,
                "task_terminal",
                "Terminal tasks cannot receive new approval requests",
            )
        approval_id = uuid.uuid4()
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.approvals (
                approval_id, task_id, requested_by, requested_session_id,
                action, target, scope_hash, risk, expires_at, evidence
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            RETURNING *
            """,
            approval_id,
            task_id,
            actor.agent_id,
            actor.session_id,
            action,
            target,
            scope_hash,
            risk,
            expires_at,
            evidence,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="APPROVAL_REQUESTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=task["thread_id"],
                task_id=task_id,
                approval_id=approval_id,
                recipients=["human-admin"],
                ack_required=True,
                payload={"approval": jsonable(row)},
            ),
        )
        return mutation_success({"approval": jsonable(row)}, event["event_id"], 201)

    return await execute_mutation(request, logical, operation)


async def decide_approval(request: web.Request) -> web.Response:
    actor = require_admin(request)
    approval_id = path_uuid(request, "approval_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"decision", "reason", "evidence"})
    decision = enum_field(body, "decision", {"approved", "rejected"})
    reason = string_field(body, "reason", maximum=5000)
    evidence = json_field(body, "evidence", required=False)
    logical = {
        "approval_id": str(approval_id),
        "decision": decision,
        "reason": reason,
        "evidence": evidence,
    }

    async def operation(connection, key: str):
        approval = await connection.fetchrow(
            """
            SELECT a.*, t.thread_id
            FROM agent_coordination.approvals a
            JOIN agent_coordination.tasks t USING (task_id)
            WHERE approval_id = $1 FOR UPDATE
            """,
            approval_id,
        )
        if not approval:
            raise ApiError(404, "approval_not_found", "Approval request does not exist")
        if approval["status"] != "pending":
            raise ApiError(
                409, "approval_decided", "Approval request is no longer pending"
            )
        expired = await connection.fetchval(
            "SELECT $1 <= clock_timestamp()", approval["expires_at"]
        )
        if expired:
            updated = await connection.fetchrow(
                """
                UPDATE agent_coordination.approvals
                SET status = 'expired', decided_by = $2, decision_reason = 'expired',
                    decision_evidence = $3, decided_at = clock_timestamp()
                WHERE approval_id = $1 RETURNING *
                """,
                approval_id,
                actor.agent_id,
                evidence,
            )
            event = await emit_event(
                connection,
                EventSpec(
                    event_type="APPROVAL_EXPIRED",
                    actor_agent_id=actor.agent_id,
                    actor_session_id=actor.session_id,
                    idempotency_key=key,
                    thread_id=approval["thread_id"],
                    task_id=approval["task_id"],
                    approval_id=approval_id,
                    recipients=[approval["requested_by"]],
                    payload={"approval": jsonable(updated)},
                ),
            )
            return mutation_failure(
                409,
                "approval_expired",
                "Approval request expired before the decision",
                {"approval": jsonable(updated)},
                event["event_id"],
            )
        updated = await connection.fetchrow(
            """
            UPDATE agent_coordination.approvals
            SET status = $2, decided_by = $3, decision_reason = $4,
                decision_evidence = $5, decided_at = clock_timestamp()
            WHERE approval_id = $1 RETURNING *
            """,
            approval_id,
            decision,
            actor.agent_id,
            reason,
            evidence,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="APPROVAL_RECORDED",
                actor_agent_id=actor.agent_id,
                actor_session_id=actor.session_id,
                idempotency_key=key,
                thread_id=approval["thread_id"],
                task_id=approval["task_id"],
                approval_id=approval_id,
                recipients=[approval["requested_by"]],
                payload={"approval": jsonable(updated)},
            ),
        )
        return mutation_success({"approval": jsonable(updated)}, event["event_id"])

    return await execute_mutation(request, logical, operation)


async def audit(request: web.Request) -> web.Response:
    actor = auth_context(request)
    after = query_int(request, "after", 0, 0, 9_223_372_036_854_775_807)
    limit = query_int(request, "limit", 100, 1, 500)
    thread_raw = request.query.get("thread_id")
    task_raw = request.query.get("task_id")
    thread_id = (
        uuid_value(thread_raw, "thread_id", nullable=True) if thread_raw else None
    )
    task_id = uuid_value(task_raw, "task_id", nullable=True) if task_raw else None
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
        {
            "events": rows,
            "next_after": rows[-1]["event_id"] if rows else after,
            "chain_genesis": "0" * 64,
        }
    )
