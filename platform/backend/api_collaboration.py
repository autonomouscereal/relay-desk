"""Bounded, dual-live interactive tool-collaboration windows."""

from __future__ import annotations

import math
import re
import uuid
from datetime import datetime, timedelta
from typing import Any

from aiohttp import web

from .auth import (
    auth_context,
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
    content_hash,
    int_field,
    json_body,
    path_uuid,
    query_int,
    require_only,
    resources_overlap,
    string_field,
    string_list_field,
    uuid_field,
    uuid_value,
    validate_sha256,
)

ATTESTATION_SECONDS = 120
MAX_WINDOW_SECONDS = 900
PREFLIGHT_SECONDS = 5
TOOL_CLASS_RE = re.compile(r"^[a-z][a-z0-9_.:-]{0,63}$")
EFFECTIVE_STATES = {"pending", "active", "suspended", "expired", "revoked", "closed"}


def _tool_class(value: str, field: str = "tool_class") -> str:
    normalized = value.strip().lower()
    if not TOOL_CLASS_RE.fullmatch(normalized):
        raise ApiError(
            422,
            "invalid_tool_class",
            f"{field} must match {TOOL_CLASS_RE.pattern}",
            {"field": field},
        )
    return normalized


def _tool_classes(body: dict[str, Any]) -> list[str]:
    values = string_list_field(body, "tool_classes", maximum_items=64, item_maximum=64)
    return sorted({_tool_class(value, "tool_classes") for value in values})


def _authorization_hash(
    *,
    agent_id: str,
    session_id: uuid.UUID,
    task_id: uuid.UUID,
    tool_classes: list[str],
    direct_user_prompt_sha256: str,
) -> str:
    """Canonical direct-user attestation digest required by the v5 contract."""
    return content_hash(
        {
            "agent_id": agent_id,
            "session_id": str(session_id),
            "task_id": str(task_id),
            "tool_classes": sorted(set(tool_classes)),
            "direct_user_prompt_sha256": direct_user_prompt_sha256,
        }
    )


def _validated_authorization_hash(
    supplied: str,
    *,
    agent_id: str,
    session_id: uuid.UUID,
    task_id: uuid.UUID,
    tool_classes: list[str],
    direct_user_prompt_sha256: str,
) -> str:
    expected = _authorization_hash(
        agent_id=agent_id,
        session_id=session_id,
        task_id=task_id,
        tool_classes=tool_classes,
        direct_user_prompt_sha256=direct_user_prompt_sha256,
    )
    if supplied != expected:
        raise ApiError(
            409,
            "window_authorization_mismatch",
            "authorization_sha256 does not match the server canonical digest",
        )
    return expected


def _optional_int(
    body: dict[str, Any], name: str, *, minimum: int, maximum: int
) -> int | None:
    if name not in body or body[name] is None:
        return None
    return int_field(body, name, minimum=minimum, maximum=maximum)


def _preflight_resources(body: dict[str, Any]) -> list[dict[str, str]]:
    raw = body.get("resources", [])
    if raw is None:
        raw = []
    if not isinstance(raw, list) or len(raw) > 100:
        raise ApiError(
            422, "invalid_resources", "resources must be a list of at most 100 entries"
        )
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
        if any(resources_overlap(resource, prior) for prior in result):
            raise ApiError(
                422,
                "overlapping_requested_resources",
                "Preflight resources cannot redundantly overlap",
            )
        result.append(resource)
    return result


def _claim_covers(claimed: dict[str, str], requested: dict[str, str]) -> bool:
    if claimed["kind"] != requested["kind"]:
        return False
    if claimed["kind"] == "file":
        parent = claimed["match_key"].rstrip("/") or "/"
        child = requested["match_key"].rstrip("/") or "/"
        key_covered = child == parent or child.startswith(parent + "/")
    else:
        key_covered = claimed["match_key"] == requested["match_key"]
    if not key_covered:
        return False
    if requested["mode"] in {"write", "exclusive"}:
        return claimed["mode"] in {"write", "exclusive"}
    return True


def _mutation_resources_are_write_capable(resources: list[dict[str, str]]) -> bool:
    return bool(resources) and all(
        resource["mode"] in {"write", "exclusive"} for resource in resources
    )


async def _current_acceptance_proposal_version(
    connection: Any,
    *,
    task_id: uuid.UUID,
    task_version: int,
    assignees: list[str],
) -> int:
    accepted_transition_version = await connection.fetchval(
        """
        SELECT tt.version
        FROM agent_coordination.task_transitions tt
        WHERE tt.task_id = $1
          AND tt.to_state = 'accepted'
          AND tt.version <= $2
          AND NOT EXISTS (
              SELECT 1
              FROM agent_coordination.task_transitions reset_transition
              WHERE reset_transition.task_id = tt.task_id
                AND reset_transition.version > tt.version
                AND reset_transition.version <= $2
                AND reset_transition.to_state IN (
                    'proposed', 'needs_reconciliation'
                )
          )
        ORDER BY tt.version DESC
        LIMIT 1
        """,
        task_id,
        task_version,
    )
    if accepted_transition_version is None or accepted_transition_version <= 1:
        raise ApiError(
            409,
            "window_task_acceptance_missing",
            "Task has no authoritative acceptance transition for its current version",
        )
    proposal_version = int(accepted_transition_version) - 1
    rows = await connection.fetch(
        """
        SELECT agent_id
        FROM agent_coordination.task_acceptances
        WHERE task_id = $1 AND proposal_version = $2
        ORDER BY agent_id
        """,
        task_id,
        proposal_version,
    )
    accepted_agents = [row["agent_id"] for row in rows]
    if accepted_agents != sorted(assignees):
        raise ApiError(
            409,
            "window_task_acceptance_incomplete",
            "Both exact current task assignees must have accepted the governing proposal",
            {
                "proposal_version": proposal_version,
                "accepted_assignees": accepted_agents,
                "required_assignees": sorted(assignees),
            },
        )
    return proposal_version


async def _attestation_session(
    connection: Any,
    *,
    agent_id: str,
    session_id: uuid.UUID,
    token_id: uuid.UUID | None,
    liveness_seconds: int,
) -> Any:
    from .lan_identity import attribution,trusted_ordinary
    if trusted_ordinary() and token_id is None:
        source=attribution.get()['source_ip']
        row=await connection.fetchrow('''SELECT s.*,s.last_heartbeat_at > clock_timestamp()-($4::integer*interval '1 second') AS heartbeat_fresh
            FROM agent_coordination.sessions s JOIN agent_coordination.lan_session_attribution l USING(session_id)
            WHERE s.session_id=$1 AND s.agent_id=$2 AND l.declared_agent_id=$2 AND l.source_ip=$3::inet
              AND s.auth_token_id IS NULL AND s.session_kind='legacy' FOR UPDATE OF s''',session_id,agent_id,source,liveness_seconds)
        if not row or row['ended_at'] is not None or not row['heartbeat_fresh']:
            raise ApiError(409,'window_session_not_fresh','Trusted LAN attestation requires its fresh source-bound session')
        return row
    row = await connection.fetchrow(
        """
        SELECT s.*,
               s.last_heartbeat_at > clock_timestamp()
                   - ($4::integer * interval '1 second') AS heartbeat_fresh,
               tok.active AS token_active,
               tok.scopes AS token_scopes
        FROM agent_coordination.sessions s
        JOIN agent_coordination.agent_tokens tok
          ON tok.token_id = s.auth_token_id
        WHERE s.session_id = $1
          AND s.agent_id = $2
          AND s.auth_token_id = $3
          AND tok.agent_id = $2
        FOR UPDATE OF s
        """,
        session_id,
        agent_id,
        token_id,
        liveness_seconds,
    )
    valid = bool(
        row
        and row["ended_at"] is None
        and row["session_kind"] == "interactive"
        and row["heartbeat_fresh"]
        and row["token_active"]
        and list(row["token_scopes"] or []) == ["interactive"]
    )
    if not valid:
        raise ApiError(
            409,
            "window_session_not_fresh",
            "Attestation requires a fresh, live, token-bound interactive session",
        )
    return row


async def _window_row(
    connection: Any, window_id: uuid.UUID, *, for_update: bool = False
) -> Any:
    lock = " FOR UPDATE OF w" if for_update else ""
    return await connection.fetchrow(
        """
        SELECT w.*, t.thread_id, t.version AS current_task_version,
               t.state AS current_task_state, t.scope AS current_task_scope,
               th.participants AS thread_participants,
               ARRAY(
                   SELECT ta.agent_id
                   FROM agent_coordination.task_acceptances ta
                   WHERE ta.task_id = w.task_id
                     AND ta.proposal_version = w.acceptance_proposal_version
                   ORDER BY ta.agent_id
               ) AS current_accepted_assignees,
               EXISTS(
                   SELECT 1
                   FROM agent_coordination.task_transitions tt
                   WHERE tt.task_id = w.task_id
                     AND tt.to_state = 'accepted'
                     AND tt.version = w.acceptance_proposal_version + 1
                     AND NOT EXISTS (
                         SELECT 1
                         FROM agent_coordination.task_transitions reset_transition
                         WHERE reset_transition.task_id = w.task_id
                           AND reset_transition.version > tt.version
                           AND reset_transition.version <= w.task_version
                           AND reset_transition.to_state IN (
                               'proposed', 'needs_reconciliation'
                           )
                     )
               ) AS acceptance_transition_exists,
               clock_timestamp() AS observed_at
        FROM agent_coordination.collaboration_windows w
        JOIN agent_coordination.tasks t USING (task_id)
        JOIN agent_coordination.threads th USING (thread_id)
        WHERE w.window_id = $1
        """
        + lock,
        window_id,
    )


async def _attestation_rows(connection: Any, window_id: uuid.UUID) -> list[Any]:
    from .lan_identity import trusted_ordinary
    if trusted_ordinary():
        return list(await connection.fetch('''SELECT a.agent_id,a.session_id,a.direct_user_prompt_sha256,a.authorization_sha256,a.attested_at,
            s.session_kind,s.started_at,s.last_heartbeat_at,s.ended_at,s.auth_token_id,
            tok.active AS token_active,tok.scopes AS token_scopes,tok.agent_id AS token_agent_id,
            host(l.source_ip) AS lan_source_ip,l.declared_agent_id AS lan_declared_agent_id
            FROM agent_coordination.collaboration_window_attestations a JOIN agent_coordination.sessions s USING(session_id)
            LEFT JOIN agent_coordination.agent_tokens tok ON tok.token_id=s.auth_token_id
            LEFT JOIN agent_coordination.lan_session_attribution l USING(session_id)
            WHERE a.window_id=$1 ORDER BY a.agent_id''',window_id))
    return list(
        await connection.fetch(
            """
            SELECT a.agent_id, a.session_id, a.direct_user_prompt_sha256,
                   a.authorization_sha256, a.attested_at,
                   s.session_kind, s.started_at, s.last_heartbeat_at, s.ended_at,
                   s.auth_token_id, tok.active AS token_active,
                   tok.scopes AS token_scopes, tok.agent_id AS token_agent_id
            FROM agent_coordination.collaboration_window_attestations a
            JOIN agent_coordination.sessions s USING (session_id)
            LEFT JOIN agent_coordination.agent_tokens tok
              ON tok.token_id = s.auth_token_id
            WHERE a.window_id = $1
            ORDER BY a.agent_id
            """,
            window_id,
        )
    )


def _participant_health(
    attestation: Any, observed_at: datetime, liveness_seconds: int
) -> tuple[bool, list[str]]:
    agent_id = attestation["agent_id"]
    from .lan_identity import attribution,trusted_ordinary
    lan=bool(trusted_ordinary() and attestation.get('lan_declared_agent_id')==agent_id
        and attestation.get('lan_source_ip') in attribution.get().get('allowed_sources',[])
        and attestation.get('auth_token_id') is None and attestation['session_kind']=='legacy')
    reasons: list[str] = []
    if attestation["ended_at"] is not None:
        reasons.append(f"session_ended:{agent_id}")
    if attestation["session_kind"] != "interactive" and not lan:
        reasons.append(f"session_kind_invalid:{agent_id}")
    if not lan and (not attestation["token_active"] or list(attestation["token_scopes"] or []) != [
        "interactive"
    ]):
        reasons.append(f"session_token_invalid:{agent_id}")
    if not lan and attestation["token_agent_id"] != agent_id:
        reasons.append(f"session_token_owner_invalid:{agent_id}")
    heartbeat_deadline = attestation["last_heartbeat_at"] + timedelta(
        seconds=liveness_seconds
    )
    if heartbeat_deadline <= observed_at:
        reasons.append(f"heartbeat_stale:{agent_id}")
    return not reasons, reasons


async def _window_representation(
    connection: Any, row: Any
) -> tuple[dict[str, Any], list[Any]]:
    attestations = await _attestation_rows(connection, row["window_id"])
    by_agent = {item["agent_id"]: item for item in attestations}
    observed_at = row["observed_at"]
    liveness_seconds = int(row["liveness_seconds"])
    participants: list[dict[str, Any]] = []
    liveness_reasons: list[str] = []
    for agent_id in row["assignees"]:
        item = by_agent.get(agent_id)
        if item is None:
            participants.append(
                {
                    "agent_id": agent_id,
                    "session_id": None,
                    "attested_at": None,
                    "direct_user_prompt_sha256": None,
                    "authorization_sha256": None,
                    "session_kind": None,
                    "started_at": None,
                    "last_heartbeat_at": None,
                    "ended_at": None,
                    "heartbeat_fresh": False,
                    "session_live": False,
                }
            )
            continue
        healthy, reasons = _participant_health(item, observed_at, liveness_seconds)
        heartbeat_fresh = (
            item["last_heartbeat_at"] + timedelta(seconds=liveness_seconds)
            > observed_at
        )
        liveness_reasons.extend(reasons)
        participants.append(
            {
                "agent_id": agent_id,
                "session_id": str(item["session_id"]),
                "attested_at": jsonable(item["attested_at"]),
                "direct_user_prompt_sha256": item["direct_user_prompt_sha256"],
                "authorization_sha256": item["authorization_sha256"],
                "session_kind": item["session_kind"],
                "started_at": jsonable(item["started_at"]),
                "last_heartbeat_at": jsonable(item["last_heartbeat_at"]),
                "ended_at": jsonable(item["ended_at"]),
                "heartbeat_fresh": heartbeat_fresh,
                "session_live": healthy,
            }
        )

    lifecycle = row["lifecycle_state"]
    suspension_reasons: list[str] = []
    if lifecycle == "revoked":
        effective_state = "revoked"
    elif lifecycle == "closed":
        effective_state = "closed"
    elif lifecycle == "pending":
        if row["attestation_deadline_at"] <= observed_at:
            effective_state = "expired"
            suspension_reasons.append("attestation_deadline_elapsed")
        else:
            effective_state = "pending"
    elif row["expires_at"] is None or row["expires_at"] <= observed_at:
        effective_state = "expired"
        suspension_reasons.append("hard_expiry_elapsed")
    else:
        current_scope_sha256 = content_hash(row["current_task_scope"])
        if row["current_task_state"] != "in_progress":
            effective_state = "closed"
            suspension_reasons.append("task_not_in_progress")
        elif int(row["current_task_version"]) != int(row["task_version"]):
            effective_state = "closed"
            suspension_reasons.append("task_version_changed")
        elif current_scope_sha256 != row["task_scope_sha256"]:
            effective_state = "closed"
            suspension_reasons.append("task_scope_changed")
        elif (
            list(row["current_accepted_assignees"] or []) != sorted(row["assignees"])
            or not row["acceptance_transition_exists"]
        ):
            effective_state = "closed"
            suspension_reasons.append("task_acceptance_changed")
        elif {item["agent_id"] for item in attestations} != set(row["assignees"]):
            effective_state = "suspended"
            suspension_reasons.append("attestation_set_mismatch")
        elif liveness_reasons:
            effective_state = "suspended"
            suspension_reasons.extend(liveness_reasons)
        else:
            effective_state = "active"

    deadline = (
        row["attestation_deadline_at"] if lifecycle == "pending" else row["expires_at"]
    )
    remaining_seconds = 0
    if deadline is not None and effective_state not in {"revoked", "closed", "expired"}:
        remaining_seconds = max(0, math.ceil((deadline - observed_at).total_seconds()))
    representation = {
        "window_id": str(row["window_id"]),
        "task_id": str(row["task_id"]),
        "task_version": row["task_version"],
        "acceptance_proposal_version": row["acceptance_proposal_version"],
        "task_scope_sha256": row["task_scope_sha256"],
        "assignees": list(row["assignees"]),
        "tool_classes": list(row["tool_classes"]),
        "reason": row["reason"],
        "lifecycle_state": lifecycle,
        "effective_state": effective_state,
        "duration_seconds": row["duration_seconds"],
        "liveness_seconds": liveness_seconds,
        "attestation_deadline_at": jsonable(row["attestation_deadline_at"]),
        "activated_at": jsonable(row["activated_at"]),
        "expires_at": jsonable(row["expires_at"]),
        "created_at": jsonable(row["created_at"]),
        "revoked_at": jsonable(row["revoked_at"]),
        "revoked_by_agent_id": row["revoked_by_agent_id"],
        "revoke_reason": row["revoke_reason"],
        "remaining_seconds": remaining_seconds,
        "suspension_reasons": suspension_reasons,
        "participants": participants,
    }
    return representation, attestations


def _assert_visible(actor: Any, row: Any) -> None:
    if not actor.is_admin and actor.agent_id not in (row["thread_participants"] or []):
        raise ApiError(
            403, "window_forbidden", "Identity is not a task thread participant"
        )


async def create_window(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body,
        {
            "task_id",
            "session_id",
            "duration_seconds",
            "tool_classes",
            "direct_user_prompt_sha256",
            "reason",
        },
    )
    task_id = uuid_field(body, "task_id")
    session_id = uuid_field(body, "session_id")
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    duration_seconds = int_field(
        body, "duration_seconds", minimum=5, maximum=MAX_WINDOW_SECONDS
    )
    tool_classes = _tool_classes(body)
    prompt_hash = validate_sha256(
        string_field(body, "direct_user_prompt_sha256", maximum=64),
        "direct_user_prompt_sha256",
    )
    reason = string_field(body, "reason", maximum=5000)
    authorization_hash = _authorization_hash(
        agent_id=actor.agent_id,
        session_id=session_id,
        task_id=task_id,
        tool_classes=tool_classes,
        direct_user_prompt_sha256=prompt_hash,
    )
    logical = {
        "task_id": str(task_id),
        "session_id": str(session_id),
        "duration_seconds": duration_seconds,
        "tool_classes": tool_classes,
        "direct_user_prompt_sha256": prompt_hash,
        "reason": reason,
    }

    async def operation(connection: Any, key: str):
        task = await connection.fetchrow(
            """
            SELECT t.*, th.participants
            FROM agent_coordination.tasks t
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE task_id = $1
            FOR UPDATE OF t
            """,
            task_id,
        )
        if not task:
            raise ApiError(404, "task_not_found", "Task does not exist")
        assignees = sorted(set(task["assignees"] or []))
        if len(assignees) != 2:
            raise ApiError(
                409,
                "window_requires_two_assignees",
                "Collaboration windows require exactly two distinct task assignees",
            )
        if actor.agent_id not in assignees:
            raise ApiError(
                403, "assignee_required", "Only a task assignee can propose a window"
            )
        if task["state"] != "in_progress":
            raise ApiError(
                409,
                "window_task_ineligible",
                "Collaboration windows require an in_progress task",
                {"task_state": task["state"]},
            )
        await _attestation_session(
            connection,
            agent_id=actor.agent_id,
            session_id=session_id,
            token_id=actor.token_id,
            liveness_seconds=config.presence_seconds,
        )
        acceptance_proposal_version = await _current_acceptance_proposal_version(
            connection,
            task_id=task_id,
            task_version=int(task["version"]),
            assignees=assignees,
        )
        task_scope_sha256 = content_hash(task["scope"])
        existing = await connection.fetchval(
            """
            SELECT w.window_id
            FROM agent_coordination.collaboration_windows w
            WHERE w.task_id = $1
              AND w.task_version = $2
              AND w.task_scope_sha256 = $3
              AND (
                  (w.lifecycle_state = 'pending'
                   AND w.attestation_deadline_at > clock_timestamp())
                  OR
                  (w.lifecycle_state = 'armed'
                   AND w.expires_at > clock_timestamp())
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM agent_coordination.collaboration_window_attestations a
                  JOIN agent_coordination.sessions s USING (session_id)
                  WHERE a.window_id = w.window_id AND s.ended_at IS NOT NULL
              )
            ORDER BY w.created_at DESC
            LIMIT 1
            """,
            task_id,
            task["version"],
            task_scope_sha256,
        )
        if existing:
            raise ApiError(
                409,
                "window_exists",
                "This task already has a live or resumable collaboration window",
                {"window_id": str(existing)},
            )
        window_id = uuid.uuid4()
        created_at = await connection.fetchval("SELECT clock_timestamp()")
        row = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.collaboration_windows (
                window_id, task_id, task_version, acceptance_proposal_version,
                task_scope_sha256, assignees,
                requested_by_agent_id, requested_by_session_id,
                duration_seconds, liveness_seconds, tool_classes, reason,
                attestation_deadline_at, created_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
                $13::timestamptz + ($14::integer * interval '1 second'),
                $13::timestamptz
            )
            RETURNING *
            """,
            window_id,
            task_id,
            task["version"],
            acceptance_proposal_version,
            task_scope_sha256,
            assignees,
            actor.agent_id,
            session_id,
            duration_seconds,
            config.presence_seconds,
            tool_classes,
            reason,
            created_at,
            ATTESTATION_SECONDS,
        )
        attestation = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.collaboration_window_attestations (
                window_id, agent_id, session_id, direct_user_prompt_sha256,
                authorization_sha256, attested_at
            ) VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING *
            """,
            window_id,
            actor.agent_id,
            session_id,
            prompt_hash,
            authorization_hash,
            created_at,
        )
        proposed = await emit_event(
            connection,
            EventSpec(
                event_type="COLLAB_WINDOW_PROPOSED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=key,
                thread_id=task["thread_id"],
                task_id=task_id,
                recipients=assignees,
                ack_required=True,
                payload={
                    "window_id": str(window_id),
                    "task_version": task["version"],
                    "acceptance_proposal_version": acceptance_proposal_version,
                    "task_scope_sha256": task_scope_sha256,
                    "tool_classes": tool_classes,
                    "duration_seconds": duration_seconds,
                    "attestation_deadline_at": jsonable(row["attestation_deadline_at"]),
                    "reason_sha256": content_hash(reason),
                },
            ),
        )
        attested = await emit_event(
            connection,
            EventSpec(
                event_type="COLLAB_WINDOW_ATTESTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=f"{key}:attestation",
                thread_id=task["thread_id"],
                task_id=task_id,
                recipients=assignees,
                payload={
                    "window_id": str(window_id),
                    "agent_id": actor.agent_id,
                    "session_id": str(session_id),
                    "direct_user_prompt_sha256": prompt_hash,
                    "authorization_sha256": authorization_hash,
                    "proposal_event_id": proposed["event_id"],
                },
            ),
        )
        full_row = await _window_row(connection, window_id)
        representation, _ = await _window_representation(connection, full_row)
        return mutation_success(
            {
                "window": representation,
                "attestation": jsonable(attestation),
            },
            attested["event_id"],
            201,
        )

    return await execute_mutation(request, logical, operation)


async def attest_window(request: web.Request) -> web.Response:
    actor = require_interactive_session(request)
    window_id = path_uuid(request, "window_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body,
        {"session_id", "authorization_sha256", "direct_user_prompt_sha256"},
    )
    session_id = uuid_field(body, "session_id")
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    supplied_authorization = validate_sha256(
        string_field(body, "authorization_sha256", maximum=64),
        "authorization_sha256",
    )
    prompt_hash = validate_sha256(
        string_field(body, "direct_user_prompt_sha256", maximum=64),
        "direct_user_prompt_sha256",
    )
    logical = {
        "window_id": str(window_id),
        "session_id": str(session_id),
        "authorization_sha256": supplied_authorization,
        "direct_user_prompt_sha256": prompt_hash,
    }

    async def operation(connection: Any, key: str):
        row = await _window_row(connection, window_id, for_update=True)
        if not row:
            raise ApiError(
                404, "window_not_found", "Collaboration window does not exist"
            )
        _assert_visible(actor, row)
        if actor.agent_id not in row["assignees"]:
            raise ApiError(
                403, "assignee_required", "Only a task assignee can attest this window"
            )
        if row["lifecycle_state"] == "revoked":
            raise ApiError(409, "window_revoked", "Collaboration window was revoked")
        if row["lifecycle_state"] != "pending":
            raise ApiError(409, "window_not_pending", "Window is no longer pending")
        if await connection.fetchval(
            "SELECT $1 <= clock_timestamp()", row["attestation_deadline_at"]
        ):
            raise ApiError(
                409, "window_attestation_expired", "Attestation deadline has elapsed"
            )
        current_scope_sha256 = content_hash(row["current_task_scope"])
        if (
            row["current_task_state"] != "in_progress"
            or row["current_task_version"] != row["task_version"]
            or current_scope_sha256 != row["task_scope_sha256"]
        ):
            raise ApiError(
                409,
                "window_task_changed",
                "Task state, version, or scope changed after proposal",
            )
        await _attestation_session(
            connection,
            agent_id=actor.agent_id,
            session_id=session_id,
            token_id=actor.token_id,
            liveness_seconds=row["liveness_seconds"],
        )
        expected = _validated_authorization_hash(
            supplied_authorization,
            agent_id=actor.agent_id,
            session_id=session_id,
            task_id=row["task_id"],
            tool_classes=list(row["tool_classes"]),
            direct_user_prompt_sha256=prompt_hash,
        )
        existing = await _attestation_rows(connection, window_id)
        if any(item["agent_id"] == actor.agent_id for item in existing):
            raise ApiError(
                409, "window_already_attested", "Agent already attested this window"
            )
        observed_at = row["observed_at"]
        for peer in existing:
            healthy, _ = _participant_health(
                peer, observed_at, int(row["liveness_seconds"])
            )
            if not healthy:
                raise ApiError(
                    409,
                    "window_peer_session_stale",
                    "The existing participant session is no longer live",
                )
        attestation = await connection.fetchrow(
            """
            INSERT INTO agent_coordination.collaboration_window_attestations (
                window_id, agent_id, session_id, direct_user_prompt_sha256,
                authorization_sha256
            ) VALUES ($1, $2, $3, $4, $5)
            RETURNING *
            """,
            window_id,
            actor.agent_id,
            session_id,
            prompt_hash,
            expected,
        )
        attested = await emit_event(
            connection,
            EventSpec(
                event_type="COLLAB_WINDOW_ATTESTED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=key,
                thread_id=row["thread_id"],
                task_id=row["task_id"],
                recipients=list(row["assignees"]),
                payload={
                    "window_id": str(window_id),
                    "agent_id": actor.agent_id,
                    "session_id": str(session_id),
                    "direct_user_prompt_sha256": prompt_hash,
                    "authorization_sha256": expected,
                },
            ),
        )
        count = await connection.fetchval(
            """
            SELECT count(*)
            FROM agent_coordination.collaboration_window_attestations
            WHERE window_id = $1
            """,
            window_id,
        )
        final_event = attested
        if count == 2:
            activated_at = await connection.fetchval("SELECT clock_timestamp()")
            await connection.execute(
                """
                UPDATE agent_coordination.collaboration_windows
                SET lifecycle_state = 'armed', activated_at = $2::timestamptz,
                    expires_at = $2::timestamptz
                        + ($3::integer * interval '1 second')
                WHERE window_id = $1
                """,
                window_id,
                activated_at,
                row["duration_seconds"],
            )
            final_event = await emit_event(
                connection,
                EventSpec(
                    event_type="COLLAB_WINDOW_ACTIVATED",
                    actor_agent_id=actor.agent_id,
                    actor_session_id=session_id,
                    idempotency_key=f"{key}:activated",
                    thread_id=row["thread_id"],
                    task_id=row["task_id"],
                    recipients=list(row["assignees"]),
                    payload={
                        "window_id": str(window_id),
                        "activated_at": jsonable(activated_at),
                        "expires_at": jsonable(
                            activated_at + timedelta(seconds=row["duration_seconds"])
                        ),
                        "attestation_event_id": attested["event_id"],
                    },
                ),
            )
        refreshed = await _window_row(connection, window_id)
        representation, _ = await _window_representation(connection, refreshed)
        return mutation_success(
            {"window": representation, "attestation": jsonable(attestation)},
            final_event["event_id"],
        )

    return await execute_mutation(request, logical, operation)


async def get_window(request: web.Request) -> web.Response:
    actor = require_interactive_or_admin(request)
    window_id = path_uuid(request, "window_id")
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        row = await _window_row(connection, window_id)
        if not row:
            raise ApiError(
                404, "window_not_found", "Collaboration window does not exist"
            )
        _assert_visible(actor, row)
        representation, _ = await _window_representation(connection, row)
    return success({"window": representation})


async def list_windows(request: web.Request) -> web.Response:
    actor = require_interactive_or_admin(request)
    task_raw = request.query.get("task_id", "").strip()
    task_id = uuid_value(task_raw, "task_id") if task_raw else None
    effective_state = request.query.get("effective_state", "").strip().lower()
    if effective_state and effective_state not in EFFECTIVE_STATES:
        raise ApiError(
            422,
            "invalid_query",
            "effective_state is not a collaboration-window state",
        )
    limit = query_int(request, "limit", 100, 1, 500)
    database: Database = request.app["database"]
    async with database.require_pool().acquire() as connection:
        ids = await connection.fetch(
            """
            SELECT w.window_id
            FROM agent_coordination.collaboration_windows w
            JOIN agent_coordination.tasks t USING (task_id)
            JOIN agent_coordination.threads th USING (thread_id)
            WHERE ($1::uuid IS NULL OR w.task_id = $1)
              AND ($2::boolean OR $3 = ANY(th.participants))
            ORDER BY w.created_at DESC
            LIMIT $4
            """,
            task_id,
            actor.is_admin,
            actor.agent_id,
            limit,
        )
        windows: list[dict[str, Any]] = []
        for item in ids:
            row = await _window_row(connection, item["window_id"])
            representation, _ = await _window_representation(connection, row)
            if (
                not effective_state
                or representation["effective_state"] == effective_state
            ):
                windows.append(representation)
    return success({"windows": windows})


async def _denied_preflight(
    connection: Any,
    *,
    actor: Any,
    key: str,
    row: Any,
    tool_class: str,
    operation_sha256: str,
    mutation: bool,
    claim_set_id: uuid.UUID | None,
    code: str,
    message: str,
    status: int = 409,
    effective_state: str | None = None,
) -> Any:
    event = await emit_event(
        connection,
        EventSpec(
            event_type="COLLAB_TOOL_DENIED",
            actor_agent_id=actor.agent_id,
            actor_session_id=actor.session_id,
            idempotency_key=key,
            thread_id=row["thread_id"],
            task_id=row["task_id"],
            claim_set_id=claim_set_id,
            recipients=list(row["assignees"]),
            payload={
                "window_id": str(row["window_id"]),
                "authorized": False,
                "reason_code": code,
                "effective_state": effective_state,
                "tool_class": tool_class,
                "operation_sha256": operation_sha256,
                "mutation": mutation,
                "claim_set_id": str(claim_set_id) if claim_set_id else None,
            },
        ),
    )
    return mutation_failure(
        status,
        code,
        message,
        {
            "window_id": str(row["window_id"]),
            "effective_state": effective_state,
            "audit_event_id": event["event_id"],
        },
        event["event_id"],
    )


async def preflight_window(request: web.Request) -> web.Response:
    actor = require_interactive_session(request, require_fresh=False)
    window_id = path_uuid(request, "window_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(
        body,
        {
            "session_id",
            "tool_class",
            "operation_sha256",
            "mutation",
            "claim_set_id",
            "fencing_token",
            "resources",
        },
    )
    session_id = uuid_field(body, "session_id")
    if session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    tool_class = _tool_class(string_field(body, "tool_class", maximum=64))
    operation_sha256 = validate_sha256(
        string_field(body, "operation_sha256", maximum=64), "operation_sha256"
    )
    mutation = bool_field(body, "mutation")
    claim_set_id = uuid_field(body, "claim_set_id", required=False)
    fencing_token = _optional_int(
        body, "fencing_token", minimum=1, maximum=9_223_372_036_854_775_807
    )
    if (claim_set_id is None) != (fencing_token is None):
        raise ApiError(
            422,
            "incomplete_claim_fence",
            "claim_set_id and fencing_token must be supplied together",
        )
    resources = _preflight_resources(body)
    logical = {
        "window_id": str(window_id),
        "session_id": str(session_id),
        "tool_class": tool_class,
        "operation_sha256": operation_sha256,
        "mutation": mutation,
        "claim_set_id": str(claim_set_id) if claim_set_id else None,
        "fencing_token": fencing_token,
        "resources": resources,
    }

    async def operation(connection: Any, key: str):
        row = await _window_row(connection, window_id, for_update=True)
        if not row:
            raise ApiError(
                404, "window_not_found", "Collaboration window does not exist"
            )
        _assert_visible(actor, row)
        if actor.agent_id not in row["assignees"]:
            raise ApiError(
                403, "assignee_required", "Only a window assignee can request preflight"
            )
        representation, attestations = await _window_representation(connection, row)
        participant = next(
            (
                item
                for item in attestations
                if item["agent_id"] == actor.agent_id
                and item["session_id"] == session_id
            ),
            None,
        )
        if participant is None:
            return await _denied_preflight(
                connection,
                actor=actor,
                key=key,
                row=row,
                tool_class=tool_class,
                operation_sha256=operation_sha256,
                mutation=mutation,
                claim_set_id=claim_set_id,
                code="window_session_mismatch",
                message="Preflight must use the exact session that attested",
                status=403,
                effective_state=representation["effective_state"],
            )
        if representation["effective_state"] != "active":
            state = representation["effective_state"]
            code = {
                "pending": "window_pending",
                "suspended": "window_suspended",
                "expired": "window_expired",
                "revoked": "window_revoked",
                "closed": "window_closed",
            }[state]
            return await _denied_preflight(
                connection,
                actor=actor,
                key=key,
                row=row,
                tool_class=tool_class,
                operation_sha256=operation_sha256,
                mutation=mutation,
                claim_set_id=claim_set_id,
                code=code,
                message=f"Collaboration window is {state}",
                effective_state=state,
            )
        if tool_class not in row["tool_classes"]:
            return await _denied_preflight(
                connection,
                actor=actor,
                key=key,
                row=row,
                tool_class=tool_class,
                operation_sha256=operation_sha256,
                mutation=mutation,
                claim_set_id=claim_set_id,
                code="window_tool_class_forbidden",
                message="Tool class is outside the attested window scope",
                status=403,
                effective_state="active",
            )
        if (
            mutation
            and resources
            and not _mutation_resources_are_write_capable(resources)
        ):
            return await _denied_preflight(
                connection,
                actor=actor,
                key=key,
                row=row,
                tool_class=tool_class,
                operation_sha256=operation_sha256,
                mutation=True,
                claim_set_id=claim_set_id,
                code="claim_write_mode_required",
                message=(
                    "Mutating preflight resources must use write or exclusive mode"
                ),
                effective_state="active",
            )
        if mutation and (
            claim_set_id is None or fencing_token is None or not resources
        ):
            return await _denied_preflight(
                connection,
                actor=actor,
                key=key,
                row=row,
                tool_class=tool_class,
                operation_sha256=operation_sha256,
                mutation=mutation,
                claim_set_id=claim_set_id,
                code="claim_required",
                message="Mutating preflight requires a claim, fence, and resources",
                effective_state="active",
            )

        claim = None
        if claim_set_id is not None:
            claim = await connection.fetchrow(
                """
                SELECT * FROM agent_coordination.claim_sets
                WHERE claim_set_id = $1
                FOR UPDATE
                """,
                claim_set_id,
            )
            checks = [
                (
                    claim is None,
                    "claim_not_found",
                    "Claim set does not exist",
                ),
                (
                    claim is not None and claim["task_id"] != row["task_id"],
                    "claim_task_mismatch",
                    "Claim belongs to another task",
                ),
                (
                    claim is not None and claim["owner_agent_id"] != actor.agent_id,
                    "claim_owner_mismatch",
                    "Claim belongs to another agent",
                ),
                (
                    claim is not None and claim["owner_session_id"] != session_id,
                    "claim_session_mismatch",
                    "Claim belongs to another session",
                ),
                (
                    claim is not None and claim["status"] != "active",
                    "claim_inactive",
                    "Claim is not active",
                ),
                (
                    claim is not None
                    and claim["lease_expires_at"] <= row["observed_at"],
                    "claim_expired",
                    "Claim lease has expired",
                ),
                (
                    claim is not None
                    and (
                        claim["fencing_token"] != fencing_token
                        or (
                            claim["fencing_barrier"] is not None
                            and fencing_token < claim["fencing_barrier"]
                        )
                    ),
                    "claim_fencing_mismatch",
                    "Claim fencing token does not match",
                ),
            ]
            for failed, code, message in checks:
                if failed:
                    return await _denied_preflight(
                        connection,
                        actor=actor,
                        key=key,
                        row=row,
                        tool_class=tool_class,
                        operation_sha256=operation_sha256,
                        mutation=mutation,
                        claim_set_id=claim_set_id,
                        code=code,
                        message=message,
                        status=403 if code == "claim_owner_mismatch" else 409,
                        effective_state="active",
                    )
            claimed_rows = await connection.fetch(
                """
                SELECT kind, resource_key, match_key, mode
                FROM agent_coordination.resource_claims
                WHERE claim_set_id = $1
                """,
                claim_set_id,
            )
            claimed = [
                {
                    "kind": item["kind"],
                    "key": item["resource_key"],
                    "match_key": item["match_key"],
                    "mode": item["mode"],
                }
                for item in claimed_rows
            ]
            if any(
                not any(_claim_covers(held, requested) for held in claimed)
                for requested in resources
            ):
                return await _denied_preflight(
                    connection,
                    actor=actor,
                    key=key,
                    row=row,
                    tool_class=tool_class,
                    operation_sha256=operation_sha256,
                    mutation=mutation,
                    claim_set_id=claim_set_id,
                    code="claim_resource_uncovered",
                    message="Claim does not cover every requested resource",
                    effective_state="active",
                )

        decision_at = await connection.fetchval("SELECT clock_timestamp()")
        deadlines = [
            decision_at + timedelta(seconds=PREFLIGHT_SECONDS),
            row["expires_at"],
        ]
        deadlines.extend(
            item["last_heartbeat_at"] + timedelta(seconds=row["liveness_seconds"])
            for item in attestations
        )
        if claim is not None:
            deadlines.append(claim["lease_expires_at"])
        valid_until = min(item for item in deadlines if item is not None)
        if valid_until <= decision_at:
            if claim is not None and claim["lease_expires_at"] <= decision_at:
                code = "claim_expired"
                message = "Claim lease expired before authorization was committed"
            elif row["expires_at"] is not None and row["expires_at"] <= decision_at:
                code = "window_expired"
                message = "Window expired before authorization was committed"
            else:
                code = "window_suspended"
                message = (
                    "A participant heartbeat expired before authorization was committed"
                )
            return await _denied_preflight(
                connection,
                actor=actor,
                key=key,
                row=row,
                tool_class=tool_class,
                operation_sha256=operation_sha256,
                mutation=mutation,
                claim_set_id=claim_set_id,
                code=code,
                message=message,
                effective_state="suspended"
                if code == "window_suspended"
                else "expired",
            )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="COLLAB_TOOL_AUTHORIZED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=key,
                thread_id=row["thread_id"],
                task_id=row["task_id"],
                claim_set_id=claim_set_id,
                recipients=list(row["assignees"]),
                payload={
                    "window_id": str(window_id),
                    "authorized": True,
                    "tool_class": tool_class,
                    "operation_sha256": operation_sha256,
                    "mutation": mutation,
                    "claim_set_id": str(claim_set_id) if claim_set_id else None,
                    "fencing_token": fencing_token,
                    "resources_sha256": content_hash(resources),
                    "valid_until": jsonable(valid_until),
                },
            ),
        )
        authorization = {
            "authorized": True,
            "window_id": str(window_id),
            "task_id": str(row["task_id"]),
            "task_version": row["task_version"],
            "agent_id": actor.agent_id,
            "session_id": str(session_id),
            "tool_class": tool_class,
            "operation_sha256": operation_sha256,
            "mutation": mutation,
            "claim_set_id": str(claim_set_id) if claim_set_id else None,
            "fencing_token": fencing_token,
            "valid_until": jsonable(valid_until),
            "audit_event_id": event["event_id"],
        }
        return mutation_success({"authorization": authorization}, event["event_id"])

    return await execute_mutation(request, logical, operation)


async def revoke_window(request: web.Request) -> web.Response:
    actor = auth_context(request)
    if not actor.is_admin:
        actor = require_interactive_session(request, require_fresh=False)
    window_id = path_uuid(request, "window_id")
    config: Config = request.app["config"]
    body = await json_body(request, config.max_json_bytes)
    require_only(body, {"session_id", "reason"})
    session_id = uuid_field(body, "session_id", required=False)
    reason = string_field(body, "reason", maximum=5000)
    if actor.is_admin:
        if session_id is not None:
            raise ApiError(
                422,
                "admin_session_forbidden",
                "Admin revocation must not claim an agent session",
            )
    elif session_id != actor.session_id:
        raise ApiError(403, "session_mismatch", "session_id must match X-Session-ID")
    logical = {
        "window_id": str(window_id),
        "session_id": str(session_id) if session_id else None,
        "reason": reason,
    }

    async def operation(connection: Any, key: str):
        row = await _window_row(connection, window_id, for_update=True)
        if not row:
            raise ApiError(
                404, "window_not_found", "Collaboration window does not exist"
            )
        _assert_visible(actor, row)
        if not actor.is_admin and actor.agent_id not in row["assignees"]:
            raise ApiError(
                403, "assignee_required", "Only a window participant may revoke"
            )
        if row["lifecycle_state"] == "revoked":
            raise ApiError(409, "window_revoked", "Window is already revoked")
        if row["lifecycle_state"] == "closed":
            raise ApiError(409, "window_closed", "Window is already closed")
        current, _ = await _window_representation(connection, row)
        if current["effective_state"] == "expired":
            raise ApiError(409, "window_expired", "Window is already expired")
        if current["effective_state"] == "closed":
            raise ApiError(
                409,
                "window_closed",
                "Task state, version, or scope already closed this window",
            )
        await connection.execute(
            """
            UPDATE agent_coordination.collaboration_windows
            SET lifecycle_state = 'revoked', revoked_at = clock_timestamp(),
                revoked_by_agent_id = $2, revoked_by_session_id = $3,
                revoke_reason = $4
            WHERE window_id = $1
            """,
            window_id,
            actor.agent_id,
            session_id,
            reason,
        )
        event = await emit_event(
            connection,
            EventSpec(
                event_type="COLLAB_WINDOW_REVOKED",
                actor_agent_id=actor.agent_id,
                actor_session_id=session_id,
                idempotency_key=key,
                thread_id=row["thread_id"],
                task_id=row["task_id"],
                recipients=list(row["assignees"]),
                payload={
                    "window_id": str(window_id),
                    "revoked_by_agent_id": actor.agent_id,
                    "revoked_by_session_id": str(session_id) if session_id else None,
                    "reason_sha256": content_hash(reason),
                },
            ),
        )
        refreshed = await _window_row(connection, window_id)
        representation, _ = await _window_representation(connection, refreshed)
        return mutation_success({"window": representation}, event["event_id"])

    return await execute_mutation(request, logical, operation)
