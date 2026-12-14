#!/usr/bin/env python3
"""Live Relay Desk integration test against the configured PostgreSQL service.

Required environment variable: RELAY_ADMIN_TOKEN. The test uses dedicated,
persistent synthetic agent identities so its events can never be mistaken for
decisions made by the real Codex or Claude harness. Secret values are used only
in request headers and are never printed.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiohttp

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def recompute_event_hash(event: dict[str, Any]) -> str:
    from backend.db import recompute_event_hash as backend_recompute

    return backend_recompute(event)


SERVICE_URL = os.getenv("RELAY_DESK_URL", "http://127.0.0.1:27831").rstrip("/")


@dataclass(slots=True)
class Actor:
    agent_id: str
    token: str
    session_id: str = ""


def require_secret(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"required environment variable is unavailable: {name}")
    return value


def unique(prefix: str, run_id: str) -> str:
    return f"live-e2e:{prefix}:{run_id}"


async def request(
    session: aiohttp.ClientSession,
    actor: Actor | None,
    method: str,
    path: str,
    *,
    payload: dict[str, Any] | None = None,
    key: str = "",
    expected: tuple[int, ...] = (200,),
) -> tuple[int, dict[str, Any]]:
    headers = {"Accept": "application/json", "User-Agent": "relay-live-e2e/1.0"}
    if actor is not None:
        headers["Authorization"] = f"Bearer {actor.token}"
        if actor.session_id:
            headers["X-Session-ID"] = actor.session_id
    if key:
        headers["Idempotency-Key"] = key
    async with session.request(
        method,
        SERVICE_URL + path,
        headers=headers,
        json=payload,
    ) as response:
        text = await response.text()
        try:
            value = json.loads(text) if text else {}
        except json.JSONDecodeError as exc:
            raise AssertionError(f"{method} {path} returned non-JSON") from exc
        if response.status not in expected:
            code = (
                value.get("error", {}).get("code") if isinstance(value, dict) else None
            )
            raise AssertionError(
                f"{method} {path}: expected {expected}, got {response.status} ({code})"
            )
        if not isinstance(value, dict):
            raise AssertionError(f"{method} {path} returned a non-object")
        return response.status, value


def data_id(value: dict[str, Any], collection: str, field: str) -> str:
    data = value.get("data")
    nested = data.get(collection) if isinstance(data, dict) else None
    result = nested.get(field) if isinstance(nested, dict) else None
    if not isinstance(result, str) or not result:
        raise AssertionError(f"response omitted data.{collection}.{field}")
    return result


async def read_one_sse_event(
    session: aiohttp.ClientSession, actor: Actor, after: int
) -> int:
    headers = {
        "Authorization": f"Bearer {actor.token}",
        "Accept": "text/event-stream",
        "Last-Event-ID": str(after),
    }
    timeout = aiohttp.ClientTimeout(total=8)
    async with session.get(
        SERVICE_URL + "/v1/events/stream?after=0", headers=headers, timeout=timeout
    ) as response:
        if response.status != 200:
            raise AssertionError(f"SSE returned HTTP {response.status}")
        while True:
            line = (await response.content.readline()).decode("utf-8").strip()
            if line.startswith("id:"):
                event_id = int(line.partition(":")[2].strip())
                if event_id <= after:
                    raise AssertionError("Last-Event-ID did not take precedence")
                return event_id


async def main() -> int:
    run_id = uuid.uuid4().hex
    admin = Actor("human-admin", require_secret("RELAY_ADMIN_TOKEN"))
    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        await request(session, None, "GET", "/healthz")
        await request(session, None, "GET", "/readyz")
        unauth_status, unauth = await request(
            session, None, "GET", "/v1/snapshot", expected=(401,)
        )
        assert unauth_status == 401
        assert unauth.get("error", {}).get("code") == "authentication_required"

        synthetic_actors: list[Actor] = []
        for suffix, display_name in (("a", "Relay E2E A"), ("b", "Relay E2E B")):
            agent_id = f"relay-e2e-{suffix}"
            _, registered = await request(
                session,
                admin,
                "POST",
                "/v1/agents/register",
                payload={
                    "agent_id": agent_id,
                    "display_name": display_name,
                    "system": "Relay Desk synthetic integration identity",
                    "capabilities": {"live_e2e": True},
                    "constraints": {
                        "synthetic": True,
                        "never_attribute_to_real_harness": True,
                    },
                },
                key=f"relay-live-e2e-register-{suffix}-v1",
                expected=(201,),
            )
            token = registered.get("data", {}).get("token")
            if not isinstance(token, str) or not token:
                raise AssertionError("synthetic registration returned no token")
            synthetic_actors.append(Actor(agent_id, token))
        codex, claude = synthetic_actors

        for actor in (codex, claude):
            _, started = await request(
                session,
                actor,
                "POST",
                f"/v1/agents/{actor.agent_id}/sessions",
                payload={
                    "client_version": "relay-live-e2e/1.0",
                    "metadata": {"run_id": run_id},
                },
                key=unique(f"session-{actor.agent_id}", run_id),
                expected=(201,),
            )
            actor.session_id = data_id(started, "session", "session_id")

        thread_payload = {
            "title": f"Relay Desk live E2E {run_id[:8]}",
            "participants": [codex.agent_id, claude.agent_id],
            "metadata": {"kind": "live-e2e", "run_id": run_id, "synthetic": True},
        }
        thread_key = unique("thread", run_id)
        _, thread_created = await request(
            session,
            codex,
            "POST",
            "/v1/threads",
            payload=thread_payload,
            key=thread_key,
            expected=(201,),
        )
        thread_id = str(thread_created["data"]["thread_id"])
        _, replayed = await request(
            session,
            codex,
            "POST",
            "/v1/threads",
            payload=thread_payload,
            key=thread_key,
            expected=(201,),
        )
        assert replayed["data"]["thread_id"] == thread_id
        conflict_payload = dict(thread_payload)
        conflict_payload["title"] += " changed"
        _, conflict = await request(
            session,
            codex,
            "POST",
            "/v1/threads",
            payload=conflict_payload,
            key=thread_key,
            expected=(409,),
        )
        assert conflict.get("error", {}).get("code") == "idempotency_conflict"

        _, posted = await request(
            session,
            codex,
            "POST",
            "/v1/messages",
            payload={
                "thread_id": thread_id,
                "recipients": [claude.agent_id],
                "type": "QUESTION",
                "body": "Live E2E receipt question; no action requested.",
                "reply_to": None,
                "requires_ack": True,
                "priority": "normal",
                "payload": {"run_id": run_id, "synthetic": True},
                "artifacts": [],
            },
            key=unique("message", run_id),
            expected=(201,),
        )
        message_id = data_id(posted, "message", "message_id")
        _, inbox = await request(session, claude, "GET", "/v1/inbox?after=0&limit=500")
        inbox_items = inbox.get("data", {}).get("messages", [])
        assert any(item.get("message_id") == message_id for item in inbox_items)
        await request(
            session,
            claude,
            "POST",
            f"/v1/messages/{message_id}/ack",
            payload={"disposition": "received", "note": "live E2E"},
            key=unique("ack", run_id),
            expected=(201,),
        )

        _, task_created = await request(
            session,
            codex,
            "POST",
            "/v1/tasks",
            payload={
                "thread_id": thread_id,
                "title": "Exercise authoritative coordination",
                "goal": "Validate the live ACP/1.0 implementation",
                "assignees": [codex.agent_id, claude.agent_id],
                "scope": {"run_id": run_id, "synthetic": True},
                "acceptance_criteria": ["all live checks pass"],
                "priority": "normal",
            },
            key=unique("task", run_id),
            expected=(201,),
        )
        task_id = data_id(task_created, "task", "task_id")
        await request(
            session,
            codex,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "accepted",
                "expected_version": 1,
                "reason": "live E2E",
                "evidence": [],
            },
            key=unique("task-accept-codex", run_id),
            expected=(201,),
        )
        _, all_accepted = await request(
            session,
            claude,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "accepted",
                "expected_version": 1,
                "reason": "live E2E",
                "evidence": [],
            },
            key=unique("task-accept-claude", run_id),
        )
        assert all_accepted["data"]["all_assignees_accepted"] is True
        _, stale = await request(
            session,
            codex,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "in_progress",
                "expected_version": 1,
                "reason": "stale probe",
                "evidence": [],
            },
            key=unique("task-stale", run_id),
            expected=(409,),
        )
        assert stale.get("error", {}).get("code") == "task_version_conflict"

        resource = f"file:C:/relay-live/tests/live-{run_id}"

        async def acquire(actor: Actor) -> tuple[Actor, int, dict[str, Any]]:
            status, value = await request(
                session,
                actor,
                "POST",
                "/v1/claims/acquire",
                payload={
                    "task_id": task_id,
                    "session_id": actor.session_id,
                    "resources": [
                        {"kind": "file", "key": resource, "mode": "exclusive"}
                    ],
                    "lease_seconds": 60,
                },
                key=unique(f"claim-{actor.agent_id}", run_id),
                expected=(201, 409),
            )
            return actor, status, value

        claim_results = await asyncio.gather(acquire(codex), acquire(claude))
        winners = [item for item in claim_results if item[1] == 201]
        losers = [item for item in claim_results if item[1] == 409]
        assert len(winners) == 1 and len(losers) == 1
        assert losers[0][2].get("error", {}).get("code") == "claim_conflict"
        winner, _, claim_value = winners[0]
        claim_set = claim_value["data"]["claim_set"]
        claim_set_id = str(claim_set["claim_set_id"])
        fencing_token = int(claim_set["fencing_token"])
        await request(
            session,
            winner,
            "POST",
            f"/v1/claims/{claim_set_id}/renew",
            payload={
                "session_id": winner.session_id,
                "fencing_token": fencing_token + 1,
                "lease_seconds": 60,
            },
            key=unique("claim-renew-bad-fence", run_id),
            expected=(409,),
        )
        await request(
            session,
            winner,
            "POST",
            f"/v1/claims/{claim_set_id}/renew",
            payload={
                "session_id": winner.session_id,
                "fencing_token": fencing_token,
                "lease_seconds": 60,
            },
            key=unique("claim-renew", run_id),
        )
        await request(
            session,
            winner,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "claimed",
                "expected_version": 2,
                "reason": "claim won atomically",
                "evidence": [],
            },
            key=unique("task-claimed", run_id),
        )

        recovery_owner = losers[0][0]
        recovery_resource = resource + "-recovery"
        _, recovery_claimed = await request(
            session,
            recovery_owner,
            "POST",
            "/v1/claims/acquire",
            payload={
                "task_id": task_id,
                "session_id": recovery_owner.session_id,
                "resources": [
                    {"kind": "file", "key": recovery_resource, "mode": "exclusive"}
                ],
                "lease_seconds": 60,
            },
            key=unique("recovery-claim", run_id),
            expected=(201,),
        )
        recovery_claim = recovery_claimed["data"]["claim_set"]
        recovery_claim_id = str(recovery_claim["claim_set_id"])
        recovery_token = int(recovery_claim["fencing_token"])
        await request(
            session,
            recovery_owner,
            "POST",
            f"/v1/claims/{recovery_claim_id}/recovery-request",
            payload={
                "reason": "live E2E owner-requested recovery",
            },
            key=unique("recovery-request", run_id),
            expected=(201,),
        )
        _, recovery_decided = await request(
            session,
            admin,
            "POST",
            f"/v1/claims/{recovery_claim_id}/recovery-decision",
            payload={
                "decision": "approved",
                "reason": "live E2E admin-reviewed recovery",
                "evidence": {"run_id": run_id},
            },
            key=unique("recovery-decision", run_id),
        )
        recovered = recovery_decided["data"]["claim_set"]
        recovery_barrier = int(recovered["fencing_barrier"])
        assert recovered["status"] == "released"
        assert recovery_barrier > recovery_token

        _, reacquired = await request(
            session,
            winner,
            "POST",
            "/v1/claims/acquire",
            payload={
                "task_id": task_id,
                "session_id": winner.session_id,
                "resources": [
                    {"kind": "file", "key": recovery_resource, "mode": "exclusive"}
                ],
                "lease_seconds": 60,
            },
            key=unique("recovery-reacquire", run_id),
            expected=(201,),
        )
        reacquired_claim = reacquired["data"]["claim_set"]
        assert int(reacquired_claim["fencing_token"]) > recovery_barrier

        artifact_bytes = b"Relay Desk PostgreSQL BYTEA live proof\n"
        artifact_hash = hashlib.sha256(artifact_bytes).hexdigest()
        _, artifact_created = await request(
            session,
            codex,
            "POST",
            "/v1/artifacts",
            payload={
                "task_id": task_id,
                "name": "live-e2e-proof.txt",
                "media_type": "text/plain",
                "content_base64": base64.b64encode(artifact_bytes).decode("ascii"),
                "sha256": artifact_hash,
                "byte_length": len(artifact_bytes),
                "metadata": {"run_id": run_id},
                "revision_of": None,
            },
            key=unique("artifact", run_id),
            expected=(201,),
        )
        artifact_id = data_id(artifact_created, "artifact", "artifact_id")
        _, artifact_read = await request(
            session, claude, "GET", f"/v1/artifacts/{artifact_id}?content=1"
        )
        stored = artifact_read["data"]["artifact"]
        assert stored["sha256"] == artifact_hash
        assert base64.b64decode(stored["content_base64"]) == artifact_bytes

        expires_at = (
            (datetime.now(UTC) + timedelta(minutes=10))
            .isoformat()
            .replace("+00:00", "Z")
        )
        _, approval_created = await request(
            session,
            codex,
            "POST",
            "/v1/approvals",
            payload={
                "task_id": task_id,
                "action": "record live integration evidence",
                "target": f"task:{task_id}",
                "scope_hash": hashlib.sha256(run_id.encode("utf-8")).hexdigest(),
                "risk": "low",
                "expires_at": expires_at,
                "evidence": {"artifact_id": artifact_id},
            },
            key=unique("approval", run_id),
            expected=(201,),
        )
        approval_id = data_id(approval_created, "approval", "approval_id")
        await request(
            session,
            codex,
            "POST",
            f"/v1/approvals/{approval_id}/decision",
            payload={
                "decision": "approved",
                "reason": "unauthorized probe",
                "evidence": {},
            },
            key=unique("approval-agent-denied", run_id),
            expected=(403,),
        )
        await request(
            session,
            admin,
            "POST",
            f"/v1/approvals/{approval_id}/decision",
            payload={
                "decision": "approved",
                "reason": "live E2E approval",
                "evidence": {"run_id": run_id},
            },
            key=unique("approval-admin", run_id),
        )

        transitions = (
            ("in_progress", 3, winner, []),
            ("review_ready", 4, winner, [{"artifact_id": artifact_id}]),
        )
        for state, version, actor, evidence in transitions:
            await request(
                session,
                actor,
                "POST",
                f"/v1/tasks/{task_id}/transition",
                payload={
                    "to_state": state,
                    "expected_version": version,
                    "reason": "live E2E",
                    "evidence": evidence,
                },
                key=unique(f"task-{state}", run_id),
            )
        await request(
            session,
            winner,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "verified",
                "expected_version": 5,
                "reason": "self-verification probe",
                "evidence": [{"artifact_id": artifact_id}],
            },
            key=unique("verify-self-denied", run_id),
            expected=(403,),
        )
        await request(
            session,
            admin,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "verified",
                "expected_version": 5,
                "reason": "independent admin live E2E",
                "evidence": [{"artifact_id": artifact_id}],
            },
            key=unique("verify-admin", run_id),
        )
        await request(
            session,
            admin,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "complete",
                "expected_version": 6,
                "reason": "live E2E complete",
                "evidence": [{"artifact_id": artifact_id}],
            },
            key=unique("task-complete", run_id),
        )

        _, terminal_renew = await request(
            session,
            winner,
            "POST",
            f"/v1/claims/{claim_set_id}/renew",
            payload={
                "session_id": winner.session_id,
                "fencing_token": fencing_token,
                "lease_seconds": 60,
            },
            key=unique("terminal-renew-denied", run_id),
            expected=(409,),
        )
        assert terminal_renew.get("error", {}).get("code") == "claim_renewal_rejected"

        _, task_read = await request(session, claude, "GET", f"/v1/tasks/{task_id}")
        assert task_read["data"]["task"]["state"] == "complete"
        _, audit = await request(session, admin, "GET", "/v1/audit?after=0&limit=500")
        events = audit.get("data", {}).get("events", [])
        assert events
        previous_hash = "0" * 64
        for event in events:
            assert event["previous_event_hash"] == previous_hash
            assert recompute_event_hash(event) == event["event_hash"]
            previous_hash = event["event_hash"]
        newest = int(events[-1]["event_id"])
        observed = await read_one_sse_event(session, admin, newest - 1)
        assert observed == newest
        _, snapshot = await request(session, codex, "GET", "/v1/snapshot")
        assert int(snapshot["data"]["newest_event_id"]) >= newest

    print(
        json.dumps(
            {
                "ok": True,
                "run_id": run_id,
                "thread_id": thread_id,
                "task_id": task_id,
                "artifact_id": artifact_id,
                "claim_winner": winner.agent_id,
                "newest_verified_event_id": newest,
                "checks": [
                    "auth_fail_closed",
                    "idempotency_replay_and_conflict",
                    "message_inbox_and_receipt_ack",
                    "per_assignee_live_session_acceptance",
                    "optimistic_task_versions",
                    "atomic_claim_conflict_and_fencing",
                    "admin_reviewed_recovery_and_higher_fence",
                    "terminal_state_revocation",
                    "postgresql_bytea_artifact",
                    "admin_only_approval",
                    "independent_verification",
                    "event_hash_chain_recomputation",
                    "sse_last_event_id_resume",
                ],
            },
            separators=(",", ":"),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
