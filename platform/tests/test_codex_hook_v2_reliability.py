from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import subprocess
import sys
import textwrap
import threading
import time
import urllib.error
import urllib.parse
import uuid
from pathlib import Path
from unittest import mock

import pytest


PLATFORM_ROOT = Path(__file__).resolve().parents[1]
HOOK_PATH = PLATFORM_ROOT / "integrations" / "codex" / "relay_hook.py"
THREAD_A = "11111111-1111-4111-8111-111111111111"
THREAD_B = "22222222-2222-4222-8222-222222222222"
SESSION_A = "33333333-3333-4333-8333-333333333333"
SESSION_B = "44444444-4444-4444-8444-444444444444"
TASK_ID = "55555555-5555-4555-8555-555555555555"
WINDOW_ID = "66666666-6666-4666-8666-666666666666"


def _load_hook():
    name = f"relay_hook_v2_reliability_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(name, HOOK_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {HOOK_PATH}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def hook(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    module = _load_hook()
    monkeypatch.setattr(module, "STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(module, "SUMMARY_PATH", tmp_path / "global-index.md")
    monkeypatch.setattr(module, "CONTEXT_SUMMARY_ROOT", tmp_path / "contexts")
    monkeypatch.setattr(module, "COMM_ROOT", tmp_path / "communication")
    monkeypatch.setattr(module, "STATE_LOCK_TIMEOUT", 0.2)
    monkeypatch.delenv("RELAY_DISPATCH_ACTIVE", raising=False)
    module._STATE_LOCK_LOCAL.depth = 0
    return module


def _scoped_state(hook, payload: dict[str, object], **values: object):
    state: dict[str, object] = {
        "schema_version": hook.STATE_SCHEMA_VERSION,
        "contexts": {},
    }
    key, context = hook.context_record(state, payload, create=True)
    assert key
    assert context is not None
    context.update(values)
    return state, context


def _bind_session(
    hook,
    state: dict[str, object],
    payload: dict[str, object],
    relay_session_id: str,
    *,
    generation: int = 1,
    nonce: str = "77777777-7777-4777-8777-777777777777",
):
    key, context = hook.context_record(state, payload, create=True)
    assert context is not None
    state["interactive_sessions"] = {
        key: {
            "relay_session_id": relay_session_id,
            "context_binding_sha256": key,
            "harness_session_sha256": key,
            "session_generation": generation,
            "creation_nonce": nonce,
        }
    }
    state["interactive_session_generations"] = {
        key: {"generation": generation, "creation_nonce": nonce}
    }
    return key


def _message(event_id: int, thread_id: str, body: str) -> dict[str, object]:
    return {
        "event_id": event_id,
        "message_id": f"00000000-0000-4000-8000-{event_id:012d}",
        "thread_id": thread_id,
        "sender_agent_id": "claude",
        "type": "STATUS",
        "body": body,
        "requires_ack": False,
        "acknowledged_at": None,
    }


def test_atomic_write_retries_transient_permission_error(
    hook, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if hook.os.name != "nt":
        pytest.skip("Windows sharing-violation behavior")
    target = tmp_path / "atomic.json"
    real_replace = hook.os.replace
    attempts = 0

    def transient_replace(source: str, destination: str) -> None:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise PermissionError(13, "transient sharing violation")
        real_replace(source, destination)

    monkeypatch.setattr(hook, "ATOMIC_REPLACE_TIMEOUT", 0.1)
    monkeypatch.setattr(hook.os, "replace", transient_replace)

    hook.atomic_write_json(target, {"saved": True})

    assert attempts == 3
    assert json.loads(target.read_text(encoding="utf-8")) == {"saved": True}
    assert not list(tmp_path.glob(".atomic.json.*.tmp"))


def test_atomic_write_permission_retry_is_bounded_and_cleans_up(
    hook, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if hook.os.name != "nt":
        pytest.skip("Windows sharing-violation behavior")
    target = tmp_path / "blocked.json"
    attempts = 0

    def blocked_replace(_source: str, _destination: str) -> None:
        nonlocal attempts
        attempts += 1
        raise PermissionError(13, "persistent sharing violation")

    monkeypatch.setattr(hook, "ATOMIC_REPLACE_TIMEOUT", 0.03)
    monkeypatch.setattr(hook.os, "replace", blocked_replace)

    with pytest.raises(PermissionError):
        hook.atomic_write_json(target, {"saved": False})

    assert attempts >= 2
    assert not target.exists()
    assert not list(tmp_path.glob(".blocked.json.*.tmp"))


def _after_from_path(path: str) -> int:
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
    return int(query.get("after", [0])[0])


def _write_spool_envelope(
    hook,
    *,
    event_uuid: str,
    thread_id: str,
    body: str,
    sender: str = "claude",
) -> Path:
    envelope = {
        "schema_version": "1",
        "protocol_version": "ACP/1.0",
        "event_uuid": event_uuid,
        "idempotency_key": f"spool:{event_uuid}",
        "actor_agent_id": sender,
        "actor_session_id": None,
        "thread_id": thread_id,
        "task_id": None,
        "kind": "PLAN",
        "causation_id": None,
        "correlation_id": event_uuid,
        "recipients": ["codex"],
        "ack_required": True,
        "expected_version": None,
        "payload": {"body": body},
        "artifacts": [],
        "client_created_at": "2026-08-04T00:00:00Z",
    }
    envelope["content_sha256"] = hashlib.sha256(
        hook.canonical_json_bytes(envelope)
    ).hexdigest()
    path = hook.COMM_ROOT / "spool" / sender / "outbox" / f"{event_uuid}.json"
    hook.atomic_create_json(path, envelope)
    return path


def test_progressive_burst_is_surfaced_without_cursor_skip(hook, monkeypatch):
    payload = {"session_id": "burst-context", "cwd": "C:/workspace/burst"}
    state, context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
    )
    messages = [_message(index, THREAD_A, f"burst-{index}") for index in range(1, 6)]
    monkeypatch.setattr(hook, "MAX_SURFACED_CONTEXT_MESSAGES", 2)

    def request(_method, path, *_args, **_kwargs):
        after = _after_from_path(path)
        visible = [item for item in messages if int(item["event_id"]) > after]
        return {
            "ok": True,
            "data": {"messages": visible, "next_after": 5},
        }

    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])

    first = hook.refresh_summary(payload, state, persist=False)
    assert "burst-1" in first and "burst-2" in first
    assert "burst-3" not in first
    assert context["cursor"] == 2
    assert context["delivery_cursor"] == 2
    assert context["unsurfaced_count"] == 3

    second = hook.refresh_summary(payload, state, persist=False)
    assert "burst-3" in second and "burst-4" in second
    assert "burst-5" not in second
    assert context["cursor"] == 4
    assert context["delivery_cursor"] == 4

    third = hook.refresh_summary(payload, state, persist=False)
    assert "burst-5" in third
    assert context["cursor"] == 5
    assert context["delivery_cursor"] == 5


def test_housekeeping_never_advances_delivery_or_marks_spool_seen(
    hook, monkeypatch
):
    payload = {"session_id": "housekeeping-context", "cwd": "C:/workspace/hk"}
    state, context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=5,
        delivery_cursor=5,
        delivery_semantics_version=2,
    )
    message = _message(6, THREAD_A, "deliver-only-to-model")
    recovery = {
        "event_uuid": "recovery-one",
        "sender": "claude",
        "kind": "PLAN",
        "body": "recovery-only-to-model",
        "content_sha256": "a" * 64,
    }
    monkeypatch.setattr(
        hook,
        "request_json",
        lambda *_args, **_kwargs: {
            "ok": True,
            "data": {"messages": [message], "next_after": 6},
        },
    )
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [recovery])

    result = hook.refresh_summary(
        payload, state, surface_to_model=False, persist=False
    )
    assert result == ""
    assert context["cursor"] == 5
    assert context["delivery_cursor"] == 5
    assert context["recent_inbox"] == {}
    assert context["pending_inbox"] == {}
    assert context["seen_spool_event_uuids"] == []

    surfaced = hook.refresh_summary(payload, state, persist=False)
    assert "deliver-only-to-model" in surfaced
    assert "recovery-only-to-model" in surfaced
    assert context["cursor"] == 6
    assert context["delivery_cursor"] == 6
    assert context["seen_spool_event_uuids"] == ["recovery-one"]


def test_main_emits_only_exact_context_as_hook_additional_context(
    hook, monkeypatch
):
    payload_a = {
        "session_id": "main-context",
        "cwd": "C:/workspace/a",
        "turn_id": "turn-main",
        "prompt": "Continue the local review.",
    }
    payload_b = {
        "session_id": "main-context",
        "cwd": "C:/workspace/b",
    }
    state, context_a = _scoped_state(
        hook,
        payload_a,
        thread_id=THREAD_A,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
    )
    _key_b, context_b = hook.context_record(state, payload_b, create=True)
    assert context_b is not None
    context_b.update(
        thread_id=THREAD_B,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
    )
    hook.save_state(state)
    requested_threads: list[str] = []

    def request(_method, path, *_args, **_kwargs):
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
        thread_id = query["thread_id"][0]
        requested_threads.append(thread_id)
        body = "only-alpha" if thread_id == THREAD_A else "foreign-beta"
        return {
            "ok": True,
            "data": {
                "messages": [_message(1, thread_id, body)],
                "next_after": 1,
            },
        }

    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: SESSION_A)
    monkeypatch.setattr(hook, "publish_coordination_request", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "propose_collaboration_window", lambda *_a, **_k: None)
    stdout = io.StringIO()
    with (
        mock.patch.object(hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload_a))),
        mock.patch.object(hook.sys, "stdout", stdout),
    ):
        assert hook.main() == 0

    emitted = json.loads(stdout.getvalue())
    assert set(emitted) == {"hookSpecificOutput"}
    output = emitted["hookSpecificOutput"]
    assert output["hookEventName"] == "UserPromptSubmit"
    assert "<relay-desk-peer-context" in output["additionalContext"]
    assert THREAD_A in output["additionalContext"]
    assert "only-alpha" in output["additionalContext"]
    assert THREAD_B not in output["additionalContext"]
    assert "foreign-beta" not in output["additionalContext"]
    assert requested_threads == [THREAD_A]
    global_index = hook.SUMMARY_PATH.read_text(encoding="utf-8")
    assert "only-alpha" not in global_index


def test_same_harness_two_workspaces_have_isolated_sessions_and_end(
    hook, monkeypatch
):
    payload_a = {"session_id": "same-harness", "cwd": "C:/workspace/one"}
    payload_b = {"session_id": "same-harness", "cwd": "C:/workspace/two"}
    state: dict[str, object] = {
        "schema_version": hook.STATE_SCHEMA_VERSION,
        "contexts": {},
    }
    created = iter((SESSION_A, SESSION_B))

    def request(method, path, *_args, **_kwargs):
        if method == "POST" and path == "/v1/agents/codex/sessions":
            return {
                "ok": True,
                "data": {"session": {"session_id": next(created)}},
            }
        if method == "POST" and path == f"/v1/sessions/{SESSION_A}/end":
            return {"ok": True, "data": {}}
        raise AssertionError((method, path))

    monkeypatch.setattr(hook, "request_json", request)
    assert hook.ensure_interactive_session(
        payload_a, event="SessionStart", state=state
    ) == SESSION_A
    assert hook.ensure_interactive_session(
        payload_b, event="SessionStart", state=state
    ) == SESSION_B

    key_a = hook.hook_context_key(payload_a)
    key_b = hook.hook_context_key(payload_b)
    assert key_a != key_b
    assert state["interactive_sessions"][key_a]["relay_session_id"] == SESSION_A
    assert state["interactive_sessions"][key_b]["relay_session_id"] == SESSION_B

    hook.end_interactive_session(payload_a, state)
    assert key_a not in state["interactive_sessions"]
    assert state["interactive_sessions"][key_b]["relay_session_id"] == SESSION_B
    assert state["contexts"][key_a]["interactive_transport"]["state"] == "ended"
    assert state["contexts"][key_b]["interactive_transport"]["state"] == "live"


@pytest.mark.parametrize("transport_state,mapped_session", [("live", SESSION_B), ("degraded", SESSION_A)])
def test_publish_refuses_mismatched_or_degraded_session_and_uses_exact_fallback(
    hook, monkeypatch, transport_state: str, mapped_session: str
):
    payload = {
        "session_id": "publish-refusal",
        "cwd": "C:/workspace/refusal",
        "turn_id": "turn-refusal",
    }
    state, _context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        interactive_transport={
            "state": transport_state,
            "relay_session_id": SESSION_A,
        },
    )
    key = hook.hook_context_key(payload)
    state["interactive_sessions"] = {
        key: {"relay_session_id": mapped_session}
    }
    monkeypatch.setattr(
        hook,
        "request_json",
        mock.Mock(side_effect=AssertionError("online publish must not run")),
    )
    fallback = mock.Mock()
    monkeypatch.setattr(hook, "queue_fallback", fallback)

    hook.publish_coordination_request(
        "Work with Claude to review the transport.", payload, state
    )

    fallback.assert_called_once()
    assert fallback.call_args.kwargs["thread_id"] == THREAD_A
    assert fallback.call_args.kwargs["context_sha256"] == key


def test_old_v2_cursor_rewinds_exactly_once_before_delivery(hook, monkeypatch):
    payload = {"session_id": "old-v2", "cwd": "C:/workspace/old"}
    state, context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=99,
        delivery_cursor=99,
    )
    # Legacy records predate the explicit delivery-v2 marker now present on
    # newly created contexts. Only that legacy case should rewind.
    context.pop("delivery_semantics_version")
    message = _message(4, THREAD_A, "recovered-old-v2-message")
    after_values: list[int] = []

    def request(_method, path, *_args, **_kwargs):
        after = _after_from_path(path)
        after_values.append(after)
        items = [message] if after < 4 else []
        return {
            "ok": True,
            "data": {"messages": items, "next_after": max(after, 4)},
        }

    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])

    first = hook.refresh_summary(payload, state, persist=False)
    assert "recovered-old-v2-message" in first
    assert after_values == [0]
    assert context["delivery_semantics_version"] == 2
    assert context["cursor"] == 4
    assert context["delivery_cursor"] == 4

    hook.refresh_summary(payload, state, persist=False)
    assert after_values == [0, 4]
    assert context["cursor"] == 4


def test_foreign_only_page_progresses_but_cursor_stops_before_unsurfaced_match(
    hook, monkeypatch
):
    payload = {"session_id": "old-server-page", "cwd": "C:/workspace/page"}
    state, context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
    )
    monkeypatch.setattr(hook, "MAX_SURFACED_CONTEXT_MESSAGES", 1)
    foreign_page = [
        _message(index, THREAD_B, f"foreign-{index}") for index in range(1, 501)
    ]
    exact_page = [
        _message(501, THREAD_A, "first-exact"),
        _message(502, THREAD_A, "second-exact"),
    ]
    after_values: list[int] = []

    def request(_method, path, *_args, **_kwargs):
        after = _after_from_path(path)
        after_values.append(after)
        if after == 0:
            return {
                "ok": True,
                "data": {"messages": foreign_page, "next_after": 500},
            }
        if after == 500:
            return {
                "ok": True,
                "data": {"messages": exact_page, "next_after": 502},
            }
        raise AssertionError(after)

    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])

    additional = hook.refresh_summary(payload, state, persist=False)
    assert after_values == [0, 500]
    assert "first-exact" in additional
    assert "second-exact" not in additional
    assert "foreign-" not in additional
    assert context["cursor"] == 501
    assert context["delivery_cursor"] == 501
    assert context["unsurfaced_count"] == 1


def test_only_exact_spool_is_surfaced_and_then_marked_seen(hook, monkeypatch):
    payload = {"session_id": "spool-context", "cwd": "C:/workspace/spool"}
    state, context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
    )
    _write_spool_envelope(
        hook,
        event_uuid="exact-recovery",
        thread_id=THREAD_A,
        body="exact-recovery-body",
    )
    _write_spool_envelope(
        hook,
        event_uuid="foreign-recovery",
        thread_id=THREAD_B,
        body="foreign-recovery-body",
    )
    monkeypatch.setattr(
        hook,
        "request_json",
        lambda *_args, **_kwargs: {
            "ok": True,
            "data": {"messages": [], "next_after": 0},
        },
    )

    first = hook.refresh_summary(payload, state, persist=False)
    assert "exact-recovery-body" in first
    assert "foreign-recovery-body" not in first
    assert context["seen_spool_event_uuids"] == ["exact-recovery"]

    second = hook.refresh_summary(payload, state, persist=False)
    assert second == ""
    assert context["seen_spool_event_uuids"] == ["exact-recovery"]


def test_fallback_idempotency_collision_is_quarantined(hook):
    key = "codex-hook:" + "a" * 64
    hash_a = hashlib.sha256(b"prompt-a").hexdigest()
    hash_b = hashlib.sha256(b"prompt-b").hexdigest()
    hook.queue_fallback(
        "prompt-a",
        hash_a,
        SESSION_A,
        "turn-a",
        key,
        thread_id=THREAD_A,
        context_sha256="b" * 64,
    )

    with pytest.raises(RuntimeError, match="immutable recovery envelope collision"):
        hook.queue_fallback(
            "prompt-b",
            hash_b,
            SESSION_A,
            "turn-a",
            key,
            thread_id=THREAD_A,
            context_sha256="b" * 64,
        )

    outbox = list((hook.COMM_ROOT / "spool" / "codex" / "outbox").glob("*.json"))
    quarantine = list(
        (hook.COMM_ROOT / "spool" / "codex" / "quarantine").glob("*.json")
    )
    assert len(outbox) == 1
    assert len(quarantine) == 1
    committed = json.loads(outbox[0].read_text(encoding="utf-8"))
    collision = json.loads(quarantine[0].read_text(encoding="utf-8"))
    assert committed["actor_session_id"] is None
    assert committed["thread_id"] == THREAD_A
    assert "prompt-a" in committed["payload"]["body"]
    assert "prompt-b" not in committed["payload"]["body"]
    assert collision["reason"] == "same_id_different_content"


def test_tool_window_task_uuid_is_never_taken_from_hook_metadata(hook):
    prompt = (
        "Open an active tool collaboration window with Claude for 5 minutes "
        "using filesystem and shell tools."
    )
    intent = hook.parse_tool_window_intent(prompt, {"task_id": TASK_ID})
    assert intent is not None
    assert intent["ready"] is False
    assert intent["task_id"] is None
    assert "task_id_required" in intent["errors"]

    explicit = prompt.replace("for 5 minutes", f"for task {TASK_ID} for 5 minutes")
    explicit_intent = hook.parse_tool_window_intent(explicit, {})
    assert explicit_intent is not None
    assert explicit_intent["ready"] is True
    assert explicit_intent["task_id"] == TASK_ID


def test_missing_tool_use_id_is_denied_before_network(hook, monkeypatch):
    payload = {
        "session_id": "pretool-identity",
        "cwd": "C:/workspace/pretool",
        "turn_id": "turn-pretool",
        "tool_name": "Bash",
        "tool_input": {
            "command": (
                "Microsoft.PowerShell.Management\\Get-Content "
                "-LiteralPath README.md"
            )
        },
    }
    state, context = _scoped_state(hook, payload)
    context["tool_window_intent"] = {
        "state": "active",
        "task_id": TASK_ID,
        "window_id": WINDOW_ID,
        "tool_classes": ["shell"],
        "relay_session_id": SESSION_A,
        "turn_id_sha256": hook.turn_binding_sha256(payload),
    }
    request = mock.Mock(side_effect=AssertionError("network must not run"))
    monkeypatch.setattr(hook, "request_json", request)

    decision = hook.pretool_window_decision(payload, SESSION_A, state)
    assert decision["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert "tool-use identity" in decision["hookSpecificOutput"][
        "permissionDecisionReason"
    ]
    request.assert_not_called()


@pytest.mark.parametrize(
    "command",
    [
        "Get-Content README.md\nRemove-Item victim",
        "Get-Content $(Remove-Item victim)",
        "git diff --output=victim.patch",
        (
            "Microsoft.PowerShell.Management\\Get-Content "
            "-LiteralPath README.md; Remove-Item victim"
        ),
    ],
)
def test_adversarial_shell_shapes_are_mutations(hook, command: str):
    unit = hook.classify_pretool_unit(
        {
            "tool_name": "Bash",
            "tool_input": {"command": command},
        }
    )
    assert unit is not None
    assert unit["mutation"] is True


def test_only_module_qualified_literal_get_content_is_read_only(hook):
    unit = hook.classify_pretool_unit(
        {
            "tool_name": "Bash",
            "tool_input": {
                "command": (
                    "Microsoft.PowerShell.Management\\Get-Content "
                    "-LiteralPath 'README.md' -Raw"
                )
            },
        }
    )
    assert unit == {
        "tool_name": "Bash",
        "tool_class": "shell",
        "mutation": False,
        "resources": [],
    }


def test_session_end_without_mapping_is_local_only_and_scoped(hook, monkeypatch):
    payload = {"session_id": "no-map", "cwd": "C:/workspace/no-map"}
    state, context = _scoped_state(
        hook,
        payload,
        tool_window_intent={"task_id": TASK_ID},
        interactive_transport={"state": "live", "relay_session_id": SESSION_A},
    )
    request = mock.Mock(side_effect=AssertionError("network must not run"))
    monkeypatch.setattr(hook, "request_json", request)

    hook.end_interactive_session(payload, state)

    request.assert_not_called()
    assert "tool_window_intent" not in context
    assert context["interactive_transport"]["state"] == "ended"
    assert context["interactive_transport"]["reason"] == "no_cached_relay_session"
    key = hook.hook_context_key(payload)
    generation = state["interactive_session_generations"][key]
    assert generation["generation"] == 1
    uuid.UUID(generation["creation_nonce"])


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ({"error": {"code": "session_token_mismatch"}}, True),
        ({"error": {"code": "identity_mismatch"}}, False),
        ({"error": {"code": "session_scope_mismatch"}}, False),
        ({"error": {"code": "forbidden", "message": "session_token_mismatch"}}, False),
        ({"code": "session_token_mismatch"}, False),
    ],
)
def test_only_structured_token_replacement_403_is_definitive(hook, body, expected):
    error = urllib.error.HTTPError("heartbeat", 403, "forbidden", {}, io.BytesIO(json.dumps(body).encode()))
    assert hook._definitive_session_rejection(error) is expected


def test_token_replacement_creates_new_exact_session_and_generation(hook, monkeypatch):
    payload = {"session_id": "credential-rotated", "cwd": "C:/workspace/token-rotation"}
    state, context = _scoped_state(hook, payload)
    key = _bind_session(hook, state, payload, SESSION_A, generation=3)
    old_nonce = state["interactive_session_generations"][key]["creation_nonce"]
    calls = []
    def request(method, path, body, **kwargs):
        calls.append((method, path, body, kwargs))
        if path.endswith("/heartbeat"):
            raise urllib.error.HTTPError(path, 403, "forbidden", {}, io.BytesIO(b'{"error":{"code":"session_token_mismatch"}}'))
        assert path == "/v1/agents/codex/sessions"
        return {"data": {"session": {"session_id": SESSION_B}}}
    monkeypatch.setattr(hook, "request_json", request)
    result = hook.ensure_interactive_session(payload, event="ManualConnect", state=state)
    assert result == SESSION_B
    assert state["interactive_session_generations"][key]["generation"] == 4
    assert state["interactive_session_generations"][key]["creation_nonce"] != old_nonce
    assert state["interactive_sessions"][key]["relay_session_id"] == SESSION_B
    assert calls[0][3]["session_id"] == SESSION_A
    assert "session_id" not in calls[1][3]
    assert calls[1][3]["idempotency_key"].startswith("codex-interactive-session-v6:")
    assert context["interactive_transport"]["state"] == "live"


def test_unrelated_403_preserves_generation_and_cached_identity(hook, monkeypatch):
    payload = {"session_id": "forbidden-context", "cwd": "C:/workspace/forbidden"}
    state, _context = _scoped_state(hook, payload)
    key = _bind_session(hook, state, payload, SESSION_A, generation=3)
    request = mock.Mock(side_effect=urllib.error.HTTPError("heartbeat", 403, "forbidden", {}, io.BytesIO(b'{"error":{"code":"identity_mismatch"}}')))
    monkeypatch.setattr(hook, "request_json", request)
    assert hook.ensure_interactive_session(payload, event="ManualConnect", state=state) is None
    assert request.call_count == 1
    assert state["interactive_session_generations"][key]["generation"] == 3
    assert state["interactive_sessions"][key]["relay_session_id"] == SESSION_A


def test_session_end_authoritative_404_cleans_mapping_and_rotates_generation(
    hook, monkeypatch
):
    payload = {"session_id": "ended-server-side", "cwd": "C:/workspace/ended"}
    state, context = _scoped_state(
        hook,
        payload,
        interactive_transport={"state": "live", "relay_session_id": SESSION_A},
    )
    key = hook.hook_context_key(payload)
    old_nonce = "77777777-7777-4777-8777-777777777777"
    _bind_session(
        hook,
        state,
        payload,
        SESSION_A,
        generation=3,
        nonce=old_nonce,
    )
    failure = urllib.error.HTTPError("end", 404, "gone", {}, None)
    monkeypatch.setattr(hook, "request_json", mock.Mock(side_effect=failure))

    hook.end_interactive_session(payload, state)
    failure.close()

    assert key not in state["interactive_sessions"]
    generation = state["interactive_session_generations"][key]
    assert generation["generation"] == 4
    assert generation["creation_nonce"] != old_nonce
    assert context["interactive_transport"]["state"] == "ended"
    assert context["interactive_transport"]["reason"] == "already_ended_http_404"


def test_main_denies_covered_window_tool_during_real_state_lock_contention(
    hook, monkeypatch, tmp_path: Path
):
    payload = {
        "session_id": "lock-contention",
        "cwd": str(tmp_path / "workspace"),
        "turn_id": "turn-lock",
        "tool_name": "Bash",
        "tool_use_id": "tool-lock",
        "tool_input": {
            "command": (
                "Microsoft.PowerShell.Management\\Get-Content "
                "-LiteralPath README.md"
            )
        },
    }
    state, context = _scoped_state(hook, payload)
    context["tool_window_intent"] = {
        "state": "active",
        "task_id": TASK_ID,
        "window_id": WINDOW_ID,
        "tool_classes": ["shell"],
        "relay_session_id": SESSION_A,
        "turn_id_sha256": hook.turn_binding_sha256(payload),
    }
    hook.save_state(state)
    monkeypatch.setattr(hook, "STATE_LOCK_TIMEOUT", 0.1)

    context_key = hook.hook_context_key(payload)
    lock_path = hook.STATE_PATH.with_suffix(
        hook.STATE_PATH.suffix + f".{context_key}.lock"
    )
    ready_path = tmp_path / "lock-ready"
    release_path = tmp_path / "lock-release"
    holder_script = textwrap.dedent(
        """
        import os
        import sys
        import time

        lock_path, ready_path, release_path = sys.argv[1:4]
        handle = open(lock_path, "a+b")
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with open(ready_path, "w", encoding="utf-8") as marker:
            marker.write("ready")
            marker.flush()
        while not os.path.exists(release_path):
            time.sleep(0.01)
        handle.seek(0)
        if os.name == "nt":
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()
        """
    )
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            holder_script,
            str(lock_path),
            str(ready_path),
            str(release_path),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 5
        while not ready_path.exists() and process.poll() is None:
            if time.monotonic() >= deadline:
                pytest.fail("lock holder did not become ready")
            time.sleep(0.01)
        if process.poll() is not None:
            pytest.fail(f"lock holder exited early: {process.stderr.read()}")

        stdout = io.StringIO()
        with (
            mock.patch.object(hook.sys, "argv", ["relay_hook.py", "--event", "PreToolUse"]),
            mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
            mock.patch.object(hook.sys, "stdout", stdout),
        ):
            assert hook.main() == 0
        decision = json.loads(stdout.getvalue())
        output = decision["hookSpecificOutput"]
        assert output["permissionDecision"] == "deny"
        assert "Relay Desk collaboration preflight denied" in output[
            "permissionDecisionReason"
        ]
        assert "RuntimeError" in output["permissionDecisionReason"]
    finally:
        release_path.write_text("release", encoding="utf-8")
        process.wait(timeout=5)


def test_distinct_context_saves_merge_without_overwriting_each_other(hook):
    payloads = (
        {"session_id": "parallel", "cwd": "C:/workspace/parallel-a"},
        {"session_id": "parallel", "cwd": "C:/workspace/parallel-b"},
    )
    barrier = threading.Barrier(2)
    failures: list[BaseException] = []

    def worker(payload: dict[str, str], thread_id: str) -> None:
        try:
            key = hook.hook_context_key(payload)
            with hook.ContextLock(key):
                state = hook.load_state()
                _key, context = hook.context_record(state, payload, create=True)
                assert context is not None
                context["thread_id"] = thread_id
                barrier.wait(timeout=2)
                hook.save_state(state)
        except BaseException as exc:  # captured so both worker failures are visible
            failures.append(exc)

    workers = [
        threading.Thread(target=worker, args=(payloads[0], THREAD_A)),
        threading.Thread(target=worker, args=(payloads[1], THREAD_B)),
    ]
    for worker_thread in workers:
        worker_thread.start()
    for worker_thread in workers:
        worker_thread.join(timeout=3)

    assert not failures
    assert all(not worker_thread.is_alive() for worker_thread in workers)
    persisted = hook.load_state()
    assert persisted["contexts"][hook.hook_context_key(payloads[0])]["thread_id"] == THREAD_A
    assert persisted["contexts"][hook.hook_context_key(payloads[1])]["thread_id"] == THREAD_B


def test_stdout_failure_does_not_commit_peer_delivery_cursor(hook, monkeypatch):
    payload = {
        "session_id": "stdout-failure",
        "cwd": "C:/workspace/stdout-failure",
        "turn_id": "stdout-turn",
        "prompt": "Continue the exact local task.",
    }
    state, _context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
    )
    hook.save_state(state)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: SESSION_A)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])
    monkeypatch.setattr(
        hook,
        "request_json",
        lambda *_a, **_k: {
            "ok": True,
            "data": {
                "messages": [_message(1, THREAD_A, "must-be-retried")],
                "next_after": 1,
            },
        },
    )

    class FailingOutput(io.StringIO):
        def flush(self) -> None:
            raise OSError("simulated harness pipe failure")

    with (
        mock.patch.object(
            hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]
        ),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", FailingOutput()),
    ):
        assert hook.main() == 0

    persisted = hook.load_state()
    context = persisted["contexts"][hook.hook_context_key(payload)]
    assert context["cursor"] == 0
    assert context["delivery_cursor"] == 0
    assert context["recent_inbox"] == {}
