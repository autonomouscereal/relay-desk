#!/usr/bin/env python3
"""Live v5 collaboration-window E2E test for Relay Desk.

This script is intentionally standalone and must be invoked explicitly after the
v5 migration is deployed. It requires ``RELAY_ADMIN_TOKEN`` and accepts an
optional dispatcher-scoped ``RELAY_DISPATCHER_TOKEN``. Tokens are kept only in
memory and are never printed. Every agent identity created here is unique and
synthetic; no result may be attributed to a real Codex or Claude session.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import aiohttp


SERVICE_URL = os.getenv("RELAY_DESK_URL", "http://127.0.0.1:27831").rstrip("/")
MAX_STALE_WAIT_SECONDS = 60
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


@dataclass(slots=True)
class Actor:
    agent_id: str
    token: str = field(repr=False)
    session_id: str = ""


@dataclass(slots=True)
class Claim:
    claim_set_id: str
    fencing_token: int
    resource: dict[str, str]


@dataclass(slots=True)
class EventTracker:
    ids: list[int] = field(default_factory=list)

    def observe(self, body: dict[str, Any]) -> None:
        event_id = body.get("event_id")
        if isinstance(event_id, int) and event_id > 0:
            self.ids.append(event_id)
        error = body.get("error")
        details = error.get("details") if isinstance(error, dict) else None
        audit_id = details.get("audit_event_id") if isinstance(details, dict) else None
        if isinstance(audit_id, int) and audit_id > 0:
            self.ids.append(audit_id)


class LiveClient:
    def __init__(self, session: aiohttp.ClientSession, tracker: EventTracker) -> None:
        self.session = session
        self.tracker = tracker

    async def request(
        self,
        actor: Actor | None,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        key: str = "",
        expected: tuple[int, ...] = (200,),
    ) -> dict[str, Any]:
        headers = {
            "Accept": "application/json",
            "User-Agent": "relay-live-v5-windows/1.0",
        }
        if actor is not None:
            headers["Authorization"] = f"Bearer {actor.token}"
            if actor.session_id:
                headers["X-Session-ID"] = actor.session_id
        if key:
            headers["Idempotency-Key"] = key
        arguments: dict[str, Any] = {"headers": headers}
        if payload is not None:
            arguments["json"] = payload
        async with self.session.request(
            method, SERVICE_URL + path, **arguments
        ) as response:
            raw = await response.text()
            try:
                body = json.loads(raw) if raw else {}
            except json.JSONDecodeError as exc:
                raise AssertionError(f"{method} {path} returned non-JSON") from exc
            if not isinstance(body, dict):
                raise AssertionError(f"{method} {path} returned a non-object")
            self.tracker.observe(body)
            if response.status not in expected:
                error = body.get("error")
                code = error.get("code") if isinstance(error, dict) else None
                raise AssertionError(
                    f"{method} {path}: expected {expected}, got "
                    f"{response.status} ({code})"
                )
            return body


def required_secret(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"required environment variable is unavailable: {name}")
    return value


def unique(label: str, run_id: str) -> str:
    return f"relay-live-v5:{label}:{run_id}"


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def authorization_sha256(
    actor: Actor,
    task_id: str,
    tool_classes: list[str],
    prompt_sha256: str,
) -> str:
    logical = {
        "agent_id": actor.agent_id,
        "session_id": actor.session_id,
        "task_id": task_id,
        "tool_classes": sorted({item.strip().lower() for item in tool_classes}),
        "direct_user_prompt_sha256": prompt_sha256,
    }
    canonical = json.dumps(
        logical, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return sha256_text(canonical)


def error_code(body: dict[str, Any]) -> str | None:
    error = body.get("error")
    return error.get("code") if isinstance(error, dict) else None


def assert_denied(
    body: dict[str, Any], expected_code: str, *, audited: bool = False
) -> None:
    assert body.get("ok") is False
    assert error_code(body) == expected_code
    if audited:
        details = body["error"].get("details", {})
        assert isinstance(details.get("audit_event_id"), int)
        assert details["audit_event_id"] > 0


def window_from(body: dict[str, Any]) -> dict[str, Any]:
    window = body.get("data", {}).get("window")
    if not isinstance(window, dict):
        raise AssertionError("response omitted data.window")
    return window


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (
        parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    )


def recompute_event_hash(event: dict[str, Any]) -> str:
    payload = {field: event.get(field) for field in EVENT_HASH_FIELDS}
    payload["occurred_at"] = parse_utc(str(payload["occurred_at"])).isoformat(
        timespec="microseconds"
    )
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return sha256_text(canonical)


async def register_actor(
    client: LiveClient, admin: Actor, run_id: str, suffix: str
) -> Actor:
    agent_id = f"relay-v5-{run_id[:12]}-{suffix}"
    body = await client.request(
        admin,
        "POST",
        "/v1/agents/register",
        payload={
            "agent_id": agent_id,
            "display_name": f"Relay v5 synthetic {suffix.upper()}",
            "system": "Relay Desk synthetic v5 integration identity",
            "capabilities": {"live_v5_windows": True},
            "constraints": {
                "synthetic": True,
                "never_attribute_to_real_harness": True,
            },
        },
        key=unique(f"register-{suffix}", run_id),
        expected=(201,),
    )
    token = body.get("data", {}).get("token")
    if not isinstance(token, str) or not token:
        raise AssertionError("synthetic registration returned no token")
    return Actor(agent_id, token)


async def start_actor(
    client: LiveClient, actor: Actor, run_id: str, label: str
) -> Actor:
    unbound = Actor(actor.agent_id, actor.token)
    body = await client.request(
        unbound,
        "POST",
        f"/v1/agents/{actor.agent_id}/sessions",
        payload={
            "client_version": "relay-live-v5-windows/1.0",
            "metadata": {"run_id": run_id, "synthetic": True, "label": label},
        },
        key=unique(f"session-{label}", run_id),
        expected=(201,),
    )
    session_id = body.get("data", {}).get("session", {}).get("session_id")
    if not isinstance(session_id, str) or not session_id:
        raise AssertionError("session creation returned no session_id")
    unbound.session_id = session_id
    return unbound


async def heartbeat(client: LiveClient, actor: Actor, run_id: str, label: str) -> None:
    await client.request(
        actor,
        "POST",
        f"/v1/sessions/{actor.session_id}/heartbeat",
        payload={},
        key=unique(f"heartbeat-{label}", run_id),
    )


async def acquire_claim(
    client: LiveClient,
    actor: Actor,
    task_id: str,
    raw_path: str,
    run_id: str,
    label: str,
) -> Claim:
    body = await client.request(
        actor,
        "POST",
        "/v1/claims/acquire",
        payload={
            "task_id": task_id,
            "session_id": actor.session_id,
            "resources": [{"kind": "file", "key": raw_path, "mode": "exclusive"}],
            "lease_seconds": 300,
        },
        key=unique(f"claim-{label}", run_id),
        expected=(201,),
    )
    data = body.get("data", {})
    claim_set = data.get("claim_set", {})
    resources = data.get("resources", [])
    if not resources or not isinstance(resources[0], dict):
        raise AssertionError("claim response omitted its canonical resource")
    resource = {
        "kind": str(resources[0]["kind"]),
        "key": str(resources[0]["key"]),
        "mode": str(resources[0]["mode"]),
    }
    return Claim(
        str(claim_set["claim_set_id"]), int(claim_set["fencing_token"]), resource
    )


async def release_claim(
    client: LiveClient,
    actor: Actor,
    claim: Claim,
    run_id: str,
    label: str,
) -> None:
    await client.request(
        actor,
        "POST",
        f"/v1/claims/{claim.claim_set_id}/release",
        payload={
            "session_id": actor.session_id,
            "fencing_token": claim.fencing_token,
            "reason": "synthetic v5 live test cleanup",
        },
        key=unique(f"claim-release-{label}", run_id),
    )


async def get_window(
    client: LiveClient, actor: Actor, window_id: str
) -> dict[str, Any]:
    return window_from(
        await client.request(actor, "GET", f"/v1/collaboration-windows/{window_id}")
    )


async def preflight(
    client: LiveClient,
    actor: Actor,
    window_id: str,
    run_id: str,
    label: str,
    *,
    tool_class: str,
    operation_sha256: str,
    mutation: bool,
    claim: Claim | None = None,
    fence: int | None = None,
    resource_mode: str | None = None,
    expected: tuple[int, ...] = (200,),
) -> dict[str, Any]:
    resource: dict[str, str] | None = None
    if claim is not None:
        resource = dict(claim.resource)
        if resource_mode is not None:
            resource["mode"] = resource_mode
    return await client.request(
        actor,
        "POST",
        f"/v1/collaboration-windows/{window_id}/preflight",
        payload={
            "session_id": actor.session_id,
            "tool_class": tool_class,
            "operation_sha256": operation_sha256,
            "mutation": mutation,
            "claim_set_id": claim.claim_set_id if claim else None,
            "fencing_token": fence
            if fence is not None
            else (claim.fencing_token if claim else None),
            "resources": [resource] if resource else [],
        },
        key=unique(f"preflight-{label}", run_id),
        expected=expected,
    )


def assert_authorized(
    body: dict[str, Any], actor: Actor, window_id: str, task_id: str, operation: str
) -> None:
    authorization = body.get("data", {}).get("authorization", {})
    assert authorization.get("authorized") is True
    assert authorization.get("window_id") == window_id
    assert authorization.get("task_id") == task_id
    assert authorization.get("agent_id") == actor.agent_id
    assert authorization.get("session_id") == actor.session_id
    assert authorization.get("operation_sha256") == operation
    assert isinstance(authorization.get("audit_event_id"), int)
    assert authorization["audit_event_id"] > 0
    assert parse_utc(authorization["valid_until"]) > datetime.now(UTC)


async def wait_for_window_state(
    client: LiveClient,
    observer: Actor,
    window_id: str,
    desired: str,
    timeout_seconds: float,
    *,
    run_id: str,
    keep_fresh: Actor | None = None,
    heartbeat_interval: float = 10.0,
) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    next_heartbeat = loop.time() + heartbeat_interval
    heartbeat_number = 0
    last: dict[str, Any] | None = None
    while loop.time() < deadline:
        if keep_fresh is not None and loop.time() >= next_heartbeat:
            heartbeat_number += 1
            await heartbeat(
                client,
                keep_fresh,
                run_id,
                f"keep-fresh-{heartbeat_number}",
            )
            next_heartbeat = loop.time() + heartbeat_interval
        last = await get_window(client, observer, window_id)
        if last.get("effective_state") == desired:
            return last
        await asyncio.sleep(0.5)
    state = last.get("effective_state") if last else None
    raise AssertionError(
        f"window did not reach {desired!r} within {timeout_seconds}s; last={state!r}"
    )


async def verify_event_chain(
    client: LiveClient,
    admin: Actor,
    target_event_id: int,
    task_id: str,
    window_id: str,
) -> tuple[int, set[str], set[str]]:
    after = 0
    previous_hash = "0" * 64
    checked = 0
    relevant_types: set[str] = set()
    denial_reasons: set[str] = set()
    while after < target_event_id:
        body = await client.request(admin, "GET", f"/v1/audit?after={after}&limit=500")
        events = body.get("data", {}).get("events", [])
        if not isinstance(events, list) or not events:
            raise AssertionError("audit chain ended before the live test events")
        for event in events:
            event_id = int(event["event_id"])
            assert event_id > after
            assert event["previous_event_hash"] == previous_hash
            assert recompute_event_hash(event) == event["event_hash"]
            previous_hash = event["event_hash"]
            after = event_id
            checked += 1
            payload = event.get("payload")
            if (
                event.get("task_id") == task_id
                and isinstance(payload, dict)
                and payload.get("window_id") == window_id
            ):
                relevant_types.add(str(event["event_type"]))
                reason = payload.get("reason_code")
                if isinstance(reason, str):
                    denial_reasons.add(reason)
        if len(events) < 500 and after < target_event_id:
            raise AssertionError("audit pagination stopped before the target event")
    return checked, relevant_types, denial_reasons


async def main() -> int:
    run_id = uuid.uuid4().hex
    tracker = EventTracker()
    admin = Actor("human-admin", required_secret("RELAY_ADMIN_TOKEN"))
    dispatcher_token = os.getenv("RELAY_DISPATCHER_TOKEN", "").strip()
    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(timeout=timeout) as http:
        client = LiveClient(http, tracker)
        await client.request(None, "GET", "/healthz")
        await client.request(None, "GET", "/readyz")

        agent_a, agent_b = await asyncio.gather(
            register_actor(client, admin, run_id, "a"),
            register_actor(client, admin, run_id, "b"),
        )
        agent_a, agent_b = await asyncio.gather(
            start_actor(client, agent_a, run_id, "a-original"),
            start_actor(client, agent_b, run_id, "b-original"),
        )

        thread_body = await client.request(
            agent_a,
            "POST",
            "/v1/threads",
            payload={
                "title": f"Synthetic v5 collaboration window {run_id[:12]}",
                "participants": [agent_a.agent_id, agent_b.agent_id],
                "metadata": {"run_id": run_id, "synthetic": True, "version": 5},
            },
            key=unique("thread", run_id),
            expected=(201,),
        )
        thread_id = str(thread_body["data"]["thread_id"])

        task_body = await client.request(
            agent_a,
            "POST",
            "/v1/tasks",
            payload={
                "thread_id": thread_id,
                "title": "Exercise a bounded synthetic active-tool window",
                "goal": "Validate the additive v5 authority and liveness boundaries",
                "assignees": [agent_a.agent_id, agent_b.agent_id],
                "scope": {
                    "run_id": run_id,
                    "synthetic": True,
                    "paths": ["a", "b"],
                },
                "acceptance_criteria": [
                    "both exact sessions attest",
                    "preflight and fencing fail closed",
                    "replacement sessions cannot inherit",
                ],
                "priority": "normal",
            },
            key=unique("task", run_id),
            expected=(201,),
        )
        task_id = str(task_body["data"]["task"]["task_id"])

        accepted_a = await client.request(
            agent_a,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "accepted",
                "expected_version": 1,
                "reason": "synthetic agent A independently accepts",
                "evidence": [],
            },
            key=unique("accept-a", run_id),
            expected=(201,),
        )
        assert accepted_a["data"]["all_assignees_accepted"] is False
        accepted_b = await client.request(
            agent_b,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "accepted",
                "expected_version": 1,
                "reason": "synthetic agent B independently accepts",
                "evidence": [],
            },
            key=unique("accept-b", run_id),
            expected=(200,),
        )
        assert accepted_b["data"]["all_assignees_accepted"] is True
        assert accepted_b["data"]["task"]["state"] == "accepted"
        in_progress = await client.request(
            agent_a,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "in_progress",
                "expected_version": 2,
                "reason": "both synthetic assignees accepted",
                "evidence": [],
            },
            key=unique("in-progress", run_id),
            expected=(200,),
        )
        assert in_progress["data"]["task"]["state"] == "in_progress"
        assert int(in_progress["data"]["task"]["version"]) == 3

        base = f"C:/relay-live/runtime/live-v5/{run_id}"
        claim_a, claim_b = await asyncio.gather(
            acquire_claim(client, agent_a, task_id, f"{base}/a", run_id, "a"),
            acquire_claim(client, agent_b, task_id, f"{base}/b", run_id, "b"),
        )
        assert claim_a.claim_set_id != claim_b.claim_set_id
        assert claim_a.resource["key"] != claim_b.resource["key"]

        tool_classes = ["filesystem", "shell"]
        prompt_a = sha256_text(f"synthetic-direct-attestation:a:{run_id}")
        prompt_b = sha256_text(f"synthetic-direct-attestation:b:{run_id}")
        assert prompt_a != prompt_b
        authorization_a = authorization_sha256(agent_a, task_id, tool_classes, prompt_a)
        authorization_b = authorization_sha256(agent_b, task_id, tool_classes, prompt_b)
        assert authorization_a != authorization_b

        proposed = await client.request(
            agent_a,
            "POST",
            "/v1/collaboration-windows",
            payload={
                "task_id": task_id,
                "session_id": agent_a.session_id,
                "duration_seconds": 300,
                "tool_classes": tool_classes,
                "direct_user_prompt_sha256": prompt_a,
                "reason": "bounded synthetic v5 live validation only",
            },
            key=unique("window-propose", run_id),
            expected=(201,),
        )
        pending = window_from(proposed)
        window_id = str(pending["window_id"])
        assert pending["effective_state"] == "pending"
        assert pending["task_id"] == task_id
        assert pending["tool_classes"] == tool_classes
        assert (
            proposed["data"]["attestation"]["authorization_sha256"] == authorization_a
        )

        bad_attestation = await client.request(
            agent_b,
            "POST",
            f"/v1/collaboration-windows/{window_id}/attest",
            payload={
                "session_id": agent_b.session_id,
                "authorization_sha256": "0" * 64,
                "direct_user_prompt_sha256": prompt_b,
            },
            key=unique("window-attest-bad-hash", run_id),
            expected=(409,),
        )
        assert_denied(bad_attestation, "window_authorization_mismatch")

        attested = await client.request(
            agent_b,
            "POST",
            f"/v1/collaboration-windows/{window_id}/attest",
            payload={
                "session_id": agent_b.session_id,
                "authorization_sha256": authorization_b,
                "direct_user_prompt_sha256": prompt_b,
            },
            key=unique("window-attest-b", run_id),
        )
        active = window_from(attested)
        assert active["effective_state"] == "active"
        assert {item["session_id"] for item in active["participants"]} == {
            agent_a.session_id,
            agent_b.session_id,
        }
        participant_hashes = {
            item["agent_id"]: item["authorization_sha256"]
            for item in active["participants"]
        }
        assert participant_hashes == {
            agent_a.agent_id: authorization_a,
            agent_b.agent_id: authorization_b,
        }

        read_operation = sha256_text(f"read-only-shell-unit:{run_id}")
        read_grant = await preflight(
            client,
            agent_a,
            window_id,
            run_id,
            "read-shell-a",
            tool_class="shell",
            operation_sha256=read_operation,
            mutation=False,
        )
        assert_authorized(read_grant, agent_a, window_id, task_id, read_operation)

        for actor, claim, label in (
            (agent_a, claim_a, "mutation-a"),
            (agent_b, claim_b, "mutation-b"),
        ):
            operation = sha256_text(f"filesystem-{label}:{run_id}")
            grant = await preflight(
                client,
                actor,
                window_id,
                run_id,
                label,
                tool_class="filesystem",
                operation_sha256=operation,
                mutation=True,
                claim=claim,
                resource_mode="write",
            )
            assert_authorized(grant, actor, window_id, task_id, operation)

        read_mode_denial = await preflight(
            client,
            agent_a,
            window_id,
            run_id,
            "mutation-read-mode-denied",
            tool_class="filesystem",
            operation_sha256=sha256_text(f"read-mode-mutation:{run_id}"),
            mutation=True,
            claim=claim_a,
            resource_mode="read",
            expected=(409,),
        )
        assert_denied(read_mode_denial, "claim_write_mode_required", audited=True)

        bad_fence = await preflight(
            client,
            agent_a,
            window_id,
            run_id,
            "wrong-fence-denied",
            tool_class="filesystem",
            operation_sha256=sha256_text(f"wrong-fence:{run_id}"),
            mutation=True,
            claim=claim_a,
            fence=claim_a.fencing_token + 1,
            resource_mode="write",
            expected=(409,),
        )
        assert_denied(bad_fence, "claim_fencing_mismatch", audited=True)

        await asyncio.gather(
            heartbeat(client, agent_a, run_id, "a-before-stale"),
            heartbeat(client, agent_b, run_id, "b-before-stale"),
        )
        active = await get_window(client, agent_a, window_id)
        liveness_seconds = int(active["liveness_seconds"])
        stale_exercised = (
            liveness_seconds <= MAX_STALE_WAIT_SECONDS
            and int(active["remaining_seconds"]) > liveness_seconds + 10
        )
        if stale_exercised:
            suspended = await wait_for_window_state(
                client,
                agent_a,
                window_id,
                "suspended",
                liveness_seconds + 8,
                run_id=run_id,
                keep_fresh=agent_a,
                heartbeat_interval=max(1.0, min(10.0, liveness_seconds / 3)),
            )
            assert (
                f"heartbeat_stale:{agent_b.agent_id}" in suspended["suspension_reasons"]
            )
            stale_denial = await preflight(
                client,
                agent_a,
                window_id,
                run_id,
                "stale-session-denied",
                tool_class="filesystem",
                operation_sha256=sha256_text(f"stale-session:{run_id}"),
                mutation=True,
                claim=claim_a,
                resource_mode="write",
                expected=(409,),
            )
            assert_denied(stale_denial, "window_suspended", audited=True)
            await heartbeat(client, agent_b, run_id, "b-resume-same-session")
            resumed = await wait_for_window_state(
                client,
                agent_a,
                window_id,
                "active",
                5,
                run_id=run_id,
            )
            assert resumed["effective_state"] == "active"
            resumed_operation = sha256_text(f"same-session-same-fence:{run_id}")
            resumed_grant = await preflight(
                client,
                agent_a,
                window_id,
                run_id,
                "same-session-same-fence",
                tool_class="filesystem",
                operation_sha256=resumed_operation,
                mutation=True,
                claim=claim_a,
                resource_mode="write",
            )
            assert_authorized(
                resumed_grant, agent_a, window_id, task_id, resumed_operation
            )

        await release_claim(client, agent_b, claim_b, run_id, "b")
        original_b_session = agent_b.session_id
        await client.request(
            agent_b,
            "POST",
            f"/v1/sessions/{original_b_session}/end",
            payload={"reason": "exercise exact-session suspension"},
            key=unique("end-b-original", run_id),
        )
        ended_window = await get_window(client, agent_a, window_id)
        assert ended_window["effective_state"] == "suspended"
        assert f"session_ended:{agent_b.agent_id}" in ended_window["suspension_reasons"]
        ended_denial = await preflight(
            client,
            agent_a,
            window_id,
            run_id,
            "ended-session-denied",
            tool_class="shell",
            operation_sha256=sha256_text(f"ended-session:{run_id}"),
            mutation=False,
            expected=(409,),
        )
        assert_denied(ended_denial, "window_suspended", audited=True)

        replacement_b = await start_actor(client, agent_b, run_id, "b-replacement")
        assert replacement_b.session_id != original_b_session
        replacement_view = await get_window(client, replacement_b, window_id)
        assert replacement_view["effective_state"] == "suspended"
        replacement_denial = await preflight(
            client,
            replacement_b,
            window_id,
            run_id,
            "replacement-noninheritance",
            tool_class="shell",
            operation_sha256=sha256_text(f"replacement-session:{run_id}"),
            mutation=False,
            expected=(403,),
        )
        assert_denied(replacement_denial, "window_session_mismatch", audited=True)

        revoked = await client.request(
            agent_a,
            "POST",
            f"/v1/collaboration-windows/{window_id}/revoke",
            payload={
                "session_id": agent_a.session_id,
                "reason": "synthetic active collaboration ended",
            },
            key=unique("window-revoke", run_id),
        )
        assert window_from(revoked)["effective_state"] == "revoked"
        revoked_denial = await preflight(
            client,
            agent_a,
            window_id,
            run_id,
            "revoked-window-denied",
            tool_class="shell",
            operation_sha256=sha256_text(f"revoked-window:{run_id}"),
            mutation=False,
            expected=(409,),
        )
        assert_denied(revoked_denial, "window_revoked", audited=True)

        dispatcher_check = "skipped"
        if dispatcher_token:
            dispatcher = Actor("dispatcher-probe", dispatcher_token)
            denied = await client.request(
                dispatcher,
                "GET",
                f"/v1/collaboration-windows/{window_id}",
                expected=(403,),
            )
            assert_denied(denied, "dispatcher_forbidden")
            dispatcher_check = "passed"

        await release_claim(client, agent_a, claim_a, run_id, "a")
        cancelled = await client.request(
            admin,
            "POST",
            f"/v1/tasks/{task_id}/transition",
            payload={
                "to_state": "cancelled",
                "expected_version": 3,
                "reason": "synthetic live v5 test cleanup",
                "evidence": [],
            },
            key=unique("task-cancel", run_id),
            expected=(200,),
        )
        assert cancelled["data"]["task"]["state"] == "cancelled"
        await client.request(
            replacement_b,
            "POST",
            f"/v1/sessions/{replacement_b.session_id}/end",
            payload={"reason": "synthetic live v5 test cleanup"},
            key=unique("end-b-replacement", run_id),
        )
        await client.request(
            agent_a,
            "POST",
            f"/v1/sessions/{agent_a.session_id}/end",
            payload={"reason": "synthetic live v5 test cleanup"},
            key=unique("end-a", run_id),
        )

        if not tracker.ids:
            raise AssertionError("no mutation event IDs were observed")
        target_event_id = max(tracker.ids)
        checked, relevant_types, denial_reasons = await verify_event_chain(
            client, admin, target_event_id, task_id, window_id
        )
        required_types = {
            "COLLAB_WINDOW_PROPOSED",
            "COLLAB_WINDOW_ATTESTED",
            "COLLAB_WINDOW_ACTIVATED",
            "COLLAB_TOOL_AUTHORIZED",
            "COLLAB_TOOL_DENIED",
            "COLLAB_WINDOW_REVOKED",
        }
        assert required_types <= relevant_types
        required_denials = {
            "claim_write_mode_required",
            "claim_fencing_mismatch",
            "window_suspended",
            "window_session_mismatch",
            "window_revoked",
        }
        assert required_denials <= denial_reasons

    print(
        json.dumps(
            {
                "ok": True,
                "run_id": run_id,
                "thread_id": thread_id,
                "task_id": task_id,
                "window_id": window_id,
                "stale_session_probe": "passed" if stale_exercised else "skipped",
                "dispatcher_scope_probe": dispatcher_check,
                "event_chain_events_checked": checked,
                "newest_required_event_id": target_event_id,
                "checks": [
                    "unique_synthetic_interactive_agents",
                    "both_acceptances_before_in_progress",
                    "disjoint_claims_and_fences",
                    "independent_prompt_and_authorization_hashes",
                    "read_and_mutating_preflight_success",
                    "read_mode_mutation_denial",
                    "wrong_fence_denial",
                    "same_session_resume_without_claim_transfer",
                    "ended_session_suspension",
                    "replacement_session_noninheritance",
                    "window_revocation",
                    "dispatcher_window_denial_when_token_supplied",
                    "global_event_chain_recomputation",
                ],
            },
            separators=(",", ":"),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
