from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import threading
import urllib.parse
import uuid
from pathlib import Path
from types import ModuleType
from unittest import mock

import pytest


PLATFORM_ROOT = Path(__file__).resolve().parents[1]
HOOK_PATH = PLATFORM_ROOT / "integrations" / "codex" / "relay_hook.py"
THREAD_A = "11111111-1111-4111-8111-111111111111"
THREAD_B = "22222222-2222-4222-8222-222222222222"
SESSION_A = "33333333-3333-4333-8333-333333333333"
SESSION_B = "44444444-4444-4444-8444-444444444444"
NONCE_A = "77777777-7777-4777-8777-777777777777"


def _load_hook() -> ModuleType:
    name = f"relay_hook_v2_residual_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(name, HOOK_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {HOOK_PATH}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def hook(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    module = _load_hook()
    monkeypatch.setattr(module, "STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(module, "SUMMARY_PATH", tmp_path / "global-index.md")
    monkeypatch.setattr(module, "CONTEXT_SUMMARY_ROOT", tmp_path / "contexts")
    monkeypatch.setattr(module, "COMM_ROOT", tmp_path / "communication")
    monkeypatch.setattr(module, "STATE_LOCK_TIMEOUT", 0.2)
    monkeypatch.setattr(module, "SESSION_END_LOCK_TIMEOUT", 0.2)
    monkeypatch.delenv("RELAY_DISPATCH_ACTIVE", raising=False)
    module._STATE_LOCK_LOCAL.depth = 0
    module._CONTEXT_LOCK_LOCAL.context_key = None
    return module


def _scoped_state(
    hook: ModuleType, payload: dict[str, object], **values: object
) -> tuple[dict[str, object], dict[str, object]]:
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
    hook: ModuleType,
    state: dict[str, object],
    payload: dict[str, object],
    relay_session_id: str,
    *,
    generation: int = 1,
    nonce: str = NONCE_A,
) -> str:
    key, context = hook.context_record(state, payload, create=True)
    assert context is not None
    sessions = state.setdefault("interactive_sessions", {})
    generations = state.setdefault("interactive_session_generations", {})
    assert isinstance(sessions, dict)
    assert isinstance(generations, dict)
    sessions[key] = {
        "relay_session_id": relay_session_id,
        "context_binding_sha256": key,
        "harness_session_sha256": key,
        "session_generation": generation,
        "creation_nonce": nonce,
    }
    generations[key] = {
        "generation": generation,
        "creation_nonce": nonce,
    }
    context["interactive_transport"] = {
        "state": "live",
        "relay_session_id": relay_session_id,
    }
    return key


def _message(
    event_id: int,
    thread_id: str,
    body: str,
    *,
    message_id: str | None = None,
    requires_ack: bool = False,
    acknowledged_at: str | None = None,
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "message_id": message_id
        or f"00000000-0000-4000-8000-{event_id:012d}",
        "thread_id": thread_id,
        "sender_agent_id": "claude",
        "type": "STATUS",
        "body": body,
        "requires_ack": requires_ack,
        "acknowledged_at": acknowledged_at,
    }


def _attention_event(
    event_id: int,
    *,
    self_suppressed: bool = False,
    task_id: str | None = None,
    thread_id: str | None = None,
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "task_id": task_id or f"10000000-0000-4000-8000-{event_id:012d}",
        "thread_id": thread_id or f"20000000-0000-4000-8000-{event_id:012d}",
        "state": "proposed",
        "version": 1,
        "priority": "normal",
        "created_at": "2026-08-11T00:00:00Z",
        "updated_at": "2026-08-11T00:00:01Z",
        "self_suppressed": self_suppressed,
        "body_free": True,
        "attention_only": True,
        "execution_authority": False,
    }


def _attention_page(
    tasks: list[dict[str, object]], after: int
) -> dict[str, object]:
    return {
        "data": {
            "tasks": tasks,
            "next_after": tasks[-1]["event_id"] if tasks else after,
            "assignee_agent_id": "codex",
            "state": "proposed",
            "body_free": True,
            "execution_authority": False,
        }
    }


def _run_main(
    hook: ModuleType, event: str, payload: dict[str, object]
) -> tuple[int, str]:
    output = io.StringIO()
    with (
        mock.patch.object(hook.sys, "argv", ["relay_hook.py", "--event", event]),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", output),
    ):
        result = hook.main()
    return result, output.getvalue()


def test_default_request_timeout_allows_authenticated_round_trip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("RELAY_DESK_HOOK_TIMEOUT", raising=False)
    module = _load_hook()
    assert module.REQUEST_TIMEOUT == 5.0


def test_shared_channel_and_task_attention_use_typed_metadata_only_feeds(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "shared-channel-session",
        "cwd": "C:/workspace/shared-channel",
        "turn_id": "shared-channel-turn",
    }
    state, context = _scoped_state(
        hook,
        payload,
        interactive_transport={
            "state": "live",
            "relay_session_id": SESSION_A,
        },
    )
    calls: list[str] = []
    task_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    task_thread_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        calls.append(path)
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            kind = query["kind"][0]
            after = int(query["after"][0])
            if after:
                return {"data": {"messages": [], "next_after": after}}
            if kind == "global":
                return {
                    "data": {
                        "messages": [
                            {
                                "event_id": 11,
                                "channel": {
                                    "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                                    "kind": "global",
                                    "channel_key": "lobby",
                                    "title": "Relay lobby",
                                },
                                "message": {
                                    "message_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
                                    "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                                    "sender_agent_id": "claude",
                                    "sender_session_id": SESSION_B,
                                    "type": "REFERRAL",
                                    "body": "Please review the referenced task thread.",
                                    "payload": {
                                        "execution_authority": False,
                                        "target_thread_id": task_thread_id,
                                        "target_task_id": task_id,
                                    },
                                },
                                "referral": {
                                    "state": "available",
                                    "tombstone": False,
                                    "reason": None,
                                },
                                "execution_authority": False,
                            },
                            {
                                "event_id": 12,
                                "channel": {
                                    "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                                    "kind": "global",
                                    "channel_key": "lobby",
                                    "title": "Relay lobby",
                                },
                                "message": {
                                    "message_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
                                    "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                                    "sender_agent_id": "codex",
                                    "sender_session_id": SESSION_B,
                                    "type": "STATUS",
                                    "body": "Message from another Codex session.",
                                    "payload": {"execution_authority": False},
                                },
                                "execution_authority": False,
                            },
                            {
                                "event_id": 13,
                                "channel": {
                                    "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                                    "kind": "global",
                                    "channel_key": "lobby",
                                    "title": "Relay lobby",
                                },
                                "message": {
                                    "message_id": "ffffffff-ffff-4fff-8fff-ffffffffffff",
                                    "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                                    "sender_agent_id": "codex",
                                    "sender_session_id": SESSION_A,
                                    "type": "STATUS",
                                    "body": "Do not echo this session's own post.",
                                    "payload": {"execution_authority": False},
                                },
                                "execution_authority": False,
                            }
                        ],
                        "next_after": 13,
                    }
                }
            return {"data": {"messages": [], "next_after": after}}
        if path.startswith("/v1/attention/tasks?"):
            assert _kwargs["interactive"] is True
            assert _kwargs["session_id"] == SESSION_A
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            assert query["state"] == ["proposed"]
            assert query["limit"] == ["25"]
            assert "assignee" not in query
            after = int(query["after"][0])
            tasks = []
            if after < 21:
                task = _attention_event(
                    21, task_id=task_id, thread_id=task_thread_id
                )
                task["priority"] = "high"
                tasks = [task]
            return _attention_page(tasks, after)
        if path.startswith("/v1/tasks"):
            raise AssertionError("generic task endpoint must never be called")
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)

    first = hook.refresh_shared_coordination(payload, state)
    second = hook.refresh_shared_coordination(payload, state)

    assert "Please review the referenced task thread." in first
    assert "Message from another Codex session." in first
    assert "Do not echo this session's own post." not in first
    assert f"target_thread={task_thread_id}" in first
    assert f"target_task={task_id}" in first
    assert f"[TASK] id={task_id}" in first
    assert "Priority: high" in first
    assert "execution authority" in first
    assert second == ""
    assert context["shared_channel_cursors"] == {"global": 13, "project": 0}
    assert context["task_attention_cursor"] == 21
    assert calls
    assert all("/v1/inbox" not in path for path in calls)
    assert all(not path.startswith("/v1/tasks") for path in calls)


def test_shared_channel_requires_server_stamped_non_authority(hook: ModuleType) -> None:
    sender_controlled_claim = {
        "event_id": 1,
        "message_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "thread_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "channel_kind": "global",
        "channel_key": "lobby",
        "channel_title": "Relay lobby",
        "sender_agent_id": "claude",
        "type": "STATUS",
        "body": "Untrusted awareness only.",
        "payload": {"execution_authority": False},
    }

    assert hook._shared_channel_item(sender_controlled_claim, "global") is None
    assert (
        hook._shared_channel_item(
            {**sender_controlled_claim, "execution_authority": True}, "global"
        )
        is None
    )
    accepted = hook._shared_channel_item(
        {**sender_controlled_claim, "execution_authority": False}, "global"
    )
    assert accepted is not None
    assert accepted["body"] == "Untrusted awareness only."


def test_shared_channel_referral_tombstone_hides_stale_pointer(
    hook: ModuleType,
) -> None:
    item = {
        "event_id": 9,
        "message": {
            "message_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            "thread_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            "sender_agent_id": "claude",
            "type": "REFERRAL",
            "body": "Review the old target.",
            "payload": {
                "target_thread_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
            },
        },
        "channel": {
            "thread_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            "kind": "global",
            "channel_key": "lobby",
            "title": "Relay lobby",
        },
        "referral": {
            "state": "tombstone",
            "tombstone": True,
            "reason": "target_thread_missing",
        },
        "execution_authority": False,
    }

    accepted = hook._shared_channel_item(item, "global")
    assert accepted is not None
    assert accepted["target_thread_id"] is None
    rendered = hook._render_shared_channel_items([accepted])
    assert "Referral tombstone" in rendered
    assert "cccccccc-cccc-4ccc-8ccc-cccccccccccc" not in rendered


def test_task_attention_uses_event_prefix_backlog_and_self_suppression(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "attention-backlog-session",
        "cwd": "C:/workspace/attention-backlog",
    }
    state, context = _scoped_state(hook, payload, task_attention_cursor=0)
    monkeypatch.setattr(hook, "MAX_SURFACED_TASK_ATTENTION", 25)
    events = [
        _attention_event(event_id, self_suppressed=event_id in {3, 26})
        for event_id in range(1, 32)
    ]
    attention_afters: list[int] = []

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return {
                "data": {
                    "messages": [],
                    "next_after": int(query["after"][0]),
                }
            }
        if path.startswith("/v1/attention/tasks?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            assert query["state"] == ["proposed"]
            assert query["limit"] == ["25"]
            assert "assignee" not in query
            after = int(query["after"][0])
            attention_afters.append(after)
            visible = [event for event in events if int(event["event_id"]) > after]
            return _attention_page(visible[:25], after)
        if path.startswith("/v1/tasks"):
            raise AssertionError("generic task endpoint must never be called")
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)

    first = hook.refresh_shared_coordination(payload, state)
    assert context["task_attention_cursor"] == 25
    second = hook.refresh_shared_coordination(payload, state)
    assert context["task_attention_cursor"] == 31
    third = hook.refresh_shared_coordination(payload, state)

    combined = "\n".join([first, second, third])
    for event in events:
        task_id = str(event["task_id"])
        if event["self_suppressed"]:
            assert task_id not in combined
        else:
            assert combined.count(f"[TASK] id={task_id}") == 1
    assert attention_afters == [0, 25, 31]


def test_task_attention_is_per_context_and_unavailable_feed_fails_closed(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload_a = {"session_id": "attention-a", "cwd": "C:/workspace/attention"}
    payload_b = {"session_id": "attention-b", "cwd": "C:/workspace/attention"}
    state, context_a = _scoped_state(
        hook, payload_a, task_attention_cursor=7
    )
    _key_b, context_b = hook.context_record(state, payload_b, create=True)
    assert context_b is not None
    context_b["task_attention_cursor"] = 0
    fail_zero_cursor = True
    calls: list[str] = []

    def response(method: str, path: str, **_kwargs):
        nonlocal fail_zero_cursor
        assert method == "GET"
        calls.append(path)
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return {
                "data": {
                    "messages": [],
                    "next_after": int(query["after"][0]),
                }
            }
        if path.startswith("/v1/attention/tasks?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            after = int(query["after"][0])
            if after == 0 and fail_zero_cursor:
                raise hook.urllib.error.HTTPError(path, 503, "unavailable", {}, None)
            return _attention_page([_attention_event(after + 1)], after)
        if path.startswith("/v1/tasks"):
            raise AssertionError("generic task endpoint must never be called")
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)

    first = hook.refresh_shared_coordination(payload_a, state)
    failed = hook.refresh_shared_coordination(payload_b, state)
    assert "event=8" in first
    assert failed == ""
    assert context_a["task_attention_cursor"] == 8
    assert context_b["task_attention_cursor"] == 0
    assert context_b["task_attention_error"] == "http_503"

    fail_zero_cursor = False
    retried = hook.refresh_shared_coordination(payload_b, state)
    assert "event=1" in retried
    assert context_a["task_attention_cursor"] == 8
    assert context_b["task_attention_cursor"] == 1
    assert "task_attention_error" not in context_b
    assert all(not path.startswith("/v1/tasks") for path in calls)


def test_task_attention_rejects_body_bearing_items_without_advancing(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {"session_id": "attention-body", "cwd": "C:/workspace/attention"}
    state, context = _scoped_state(hook, payload, task_attention_cursor=4)

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return {
                "data": {
                    "messages": [],
                    "next_after": int(query["after"][0]),
                }
            }
        if path.startswith("/v1/attention/tasks?"):
            task = _attention_event(5)
            task["goal"] = "SECRET GOAL BODY"
            return _attention_page([task], 4)
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)

    output = hook.refresh_shared_coordination(payload, state)
    assert output == ""
    assert context["task_attention_cursor"] == 4
    assert context["task_attention_error"] == "RuntimeError"


def test_shared_channel_cursors_are_isolated_per_harness_context(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload_a = {"session_id": "channel-context-a", "cwd": "C:/workspace/shared"}
    payload_b = {"session_id": "channel-context-b", "cwd": "C:/workspace/shared"}
    state, context_a = _scoped_state(
        hook, payload_a, shared_channel_cursors={"global": 0, "project": 0}
    )
    key_b, context_b = hook.context_record(state, payload_b, create=True)
    assert key_b and context_b is not None
    context_b["shared_channel_cursors"] = {"global": 0, "project": 0}

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            kind = query["kind"][0]
            after = int(query["after"][0])
            messages = []
            if kind == "global" and after < 1:
                messages = [
                    {
                        "event_id": 1,
                        "message_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
                        "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                        "channel_kind": "global",
                        "channel_key": "lobby",
                        "channel_title": "Relay lobby",
                        "sender_agent_id": "claude",
                        "type": "STATUS",
                        "body": "Each context must receive this independently.",
                        "execution_authority": False,
                    }
                ]
            return {"data": {"messages": messages, "next_after": 1}}
        if path.startswith("/v1/attention/tasks?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return _attention_page([], int(query["after"][0]))
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)

    first = hook.refresh_shared_coordination(payload_a, state)
    assert "Each context must receive this independently." in first
    assert context_a["shared_channel_cursors"] == {"global": 1, "project": 0}
    assert context_b["shared_channel_cursors"] == {"global": 0, "project": 0}

    second = hook.refresh_shared_coordination(payload_b, state)
    assert "Each context must receive this independently." in second
    assert context_a["shared_channel_cursors"] == {"global": 1, "project": 0}
    assert context_b["shared_channel_cursors"] == {"global": 1, "project": 0}
    assert context_a["shared_channel_cursors"] is not context_b["shared_channel_cursors"]


def test_shared_channel_backlog_advances_only_through_surfaced_items(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "shared-backlog-session",
        "cwd": "C:/workspace/shared-backlog",
        "turn_id": "shared-backlog-turn",
    }
    state, context = _scoped_state(hook, payload)
    monkeypatch.setattr(hook, "MAX_SURFACED_CHANNEL_MESSAGES", 4)
    messages = [
        {
            "event_id": event_id,
            "message_id": f"00000000-0000-4000-8000-{event_id:012d}",
            "thread_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            "channel_kind": "global",
            "channel_key": "lobby",
            "channel_title": "Relay lobby",
            "sender_agent_id": "claude",
            "type": "STATUS",
            "body": f"shared-item-{event_id}",
            "execution_authority": False,
            "payload": {"execution_authority": False},
        }
        for event_id in range(1, 26)
    ]

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            after = int(query["after"][0])
            kind = query["kind"][0]
            visible = [item for item in messages if item["event_id"] > after]
            return {
                "data": {
                    "messages": visible if kind == "global" else [],
                    "next_after": visible[-1]["event_id"] if visible else after,
                }
            }
        if path.startswith("/v1/attention/tasks?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return _attention_page([], int(query["after"][0]))
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)
    outputs = [hook.refresh_shared_coordination(payload, state) for _ in range(7)]

    combined = "\n".join(outputs)
    for event_id in range(1, 26):
        assert combined.count(f"shared-item-{event_id}\n") == 1
    assert context["shared_channel_cursors"] == {"global": 25, "project": 0}


def test_shared_channel_delivery_rolls_back_when_hook_stdout_fails(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "shared-output-failure",
        "cwd": "C:/workspace/shared-output-failure",
        "turn_id": "shared-output-turn",
        "prompt": "Continue this local task.",
    }
    state, _context = _scoped_state(
        hook,
        payload,
        shared_channel_cursors={},
        task_attention_cursor=0,
    )
    hook.save_state(state)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "refresh_summary", lambda *_a, **_k: "")

    def mutate_shared(_payload, current_state):
        _key, current_context = hook.context_record(
            current_state, payload, create=False
        )
        assert current_context is not None
        current_context["shared_channel_cursors"] = {"global": 99}
        return "shared notice"

    class BrokenStdout:
        def write(self, _value: str) -> int:
            raise OSError("injected stdout failure")

        def flush(self) -> None:
            raise OSError("injected stdout failure")

    monkeypatch.setattr(hook, "refresh_shared_coordination", mutate_shared)
    with (
        mock.patch.object(
            hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]
        ),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", BrokenStdout()),
    ):
        assert hook.main() == 0

    persisted = hook.load_state()
    persisted_context = persisted["contexts"][hook.hook_context_key(payload)]
    assert persisted_context["shared_channel_cursors"] == {}


def test_task_attention_stdout_failure_replays_on_restart(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "attention-output-failure",
        "cwd": "C:/workspace/attention-output-failure",
        "turn_id": "attention-output-turn",
        "prompt": "Continue this exact local task.",
    }
    state, _context = _scoped_state(hook, payload, task_attention_cursor=0)
    hook.save_state(state)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "publish_coordination_request", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "propose_collaboration_window", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "refresh_summary", lambda *_a, **_k: "")
    attention_afters: list[int] = []

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return {
                "data": {
                    "messages": [],
                    "next_after": int(query["after"][0]),
                }
            }
        if path.startswith("/v1/attention/tasks?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            after = int(query["after"][0])
            attention_afters.append(after)
            tasks = [_attention_event(1)] if after < 1 else []
            return _attention_page(tasks, after)
        raise AssertionError(path)

    class BrokenStdout:
        def write(self, _value: str) -> int:
            raise OSError("injected stdout failure")

        def flush(self) -> None:
            raise OSError("injected stdout failure")

    monkeypatch.setattr(hook, "request_json", response)
    with (
        mock.patch.object(
            hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]
        ),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", BrokenStdout()),
    ):
        assert hook.main() == 0

    context_key = hook.hook_context_key(payload)
    persisted = hook.load_state()
    assert persisted["contexts"][context_key]["task_attention_cursor"] == 0

    result, replay_output = _run_main(hook, "UserPromptSubmit", payload)
    assert result == 0
    assert "event=1" in replay_output
    committed = hook.load_state()
    assert committed["contexts"][context_key]["task_attention_cursor"] == 1
    assert attention_afters == [0, 0]


def test_shared_channel_replays_after_crash_between_stdout_and_state_commit(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "shared-commit-crash",
        "cwd": "C:/workspace/shared-commit-crash",
        "turn_id": "shared-commit-crash-turn",
        "prompt": "Continue this exact local task.",
    }
    state, _context = _scoped_state(
        hook,
        payload,
        shared_channel_cursors={},
        task_attention_cursor=0,
    )
    hook.save_state(state)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "publish_coordination_request", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "propose_collaboration_window", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "refresh_summary", lambda *_a, **_k: "")

    def response(method: str, path: str, **_kwargs):
        assert method == "GET"
        if path.startswith("/v1/channels/feed?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            kind = query["kind"][0]
            after = int(query["after"][0])
            messages = []
            if kind == "global" and after < 1:
                messages = [
                    {
                        "event_id": 1,
                        "message_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
                        "thread_id": "ffffffff-ffff-4fff-8fff-ffffffffffff",
                        "channel_kind": "global",
                        "channel_key": "lobby",
                        "channel_title": "Relay lobby",
                        "sender_agent_id": "claude",
                        "type": "STATUS",
                        "body": "replay-after-commit-crash",
                        "execution_authority": False,
                    }
                ]
            return {"data": {"messages": messages, "next_after": 1}}
        if path.startswith("/v1/attention/tasks?"):
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            after = int(query["after"][0])
            tasks = [_attention_event(2)] if after < 2 else []
            return _attention_page(tasks, after)
        raise AssertionError(path)

    monkeypatch.setattr(hook, "request_json", response)
    real_save_state = hook.save_state

    class SimulatedCommitCrash(BaseException):
        pass

    def crash_before_commit(_state: dict[str, object]) -> None:
        raise SimulatedCommitCrash()

    monkeypatch.setattr(hook, "save_state", crash_before_commit)
    first_output = io.StringIO()
    with (
        mock.patch.object(
            hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]
        ),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", first_output),
        pytest.raises(SimulatedCommitCrash),
    ):
        hook.main()

    assert "replay-after-commit-crash" in first_output.getvalue()
    assert "event=2" in first_output.getvalue()
    persisted = hook.load_state()
    context_key = hook.hook_context_key(payload)
    assert persisted["contexts"][context_key]["shared_channel_cursors"] == {}
    assert persisted["contexts"][context_key]["task_attention_cursor"] == 0

    monkeypatch.setattr(hook, "save_state", real_save_state)
    result, replay_output = _run_main(hook, "UserPromptSubmit", payload)
    assert result == 0
    assert "replay-after-commit-crash" in replay_output
    assert "event=2" in replay_output
    committed = hook.load_state()
    assert committed["contexts"][context_key]["shared_channel_cursors"] == {
        "global": 1,
        "project": 0,
    }
    assert committed["contexts"][context_key]["task_attention_cursor"] == 2


def test_context_index_exposes_only_body_free_coordination_diagnostics(
    hook: ModuleType,
) -> None:
    payload = {"session_id": "shared-index", "cwd": "C:/workspace/shared-index"}
    state, context = _scoped_state(
        hook,
        payload,
        pending_inbox={"pending": {"body": "SECRET PENDING PEER BODY"}},
        recent_inbox={"recent": {"body": "SECRET RECENT PEER BODY"}},
        shared_channel_cursors={"global": 41, "project": 7, "SECRET KEY": 999},
        shared_channel_errors={
            "global": "http_503",
            "project": "SECRET ERROR BODY",
            "SECRET KIND": "SECRET UNKNOWN ERROR",
        },
        task_attention_cursor=19,
        task_attention_error="SECRET TASK ERROR BODY",
    )
    context_key = hook.hook_context_key(payload)

    hook._write_context_index(state, context_key)

    index = hook.SUMMARY_PATH.read_text(encoding="utf-8")
    assert "Shared channel cursors: global=41, project=7" in index
    assert "Shared channel errors: global=http_503, project=invalid_error_code" in index
    assert "Task attention cursor: 19" in index
    assert "Task attention error: invalid_error_code" in index
    assert "Most recently invoked hook context digest (diagnostic only)" in index
    assert "SECRET PENDING PEER BODY" not in index
    assert "SECRET RECENT PEER BODY" not in index
    assert "SECRET ERROR BODY" not in index
    assert "SECRET UNKNOWN ERROR" not in index
    assert "SECRET TASK ERROR BODY" not in index
    assert "SECRET KEY" not in index
    assert "SECRET KIND" not in index


def test_summary_write_failure_rolls_back_delivery_before_stdout(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "summary-write-failure",
        "cwd": "C:/workspace/summary-write-failure",
        "turn_id": "summary-write-turn",
        "prompt": "Continue the exact local task.",
    }
    state, _context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=0,
        delivery_cursor=0,
        delivery_semantics_version=2,
        pending_inbox={},
        recent_inbox={},
    )
    hook.save_state(state)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])
    monkeypatch.setattr(
        hook,
        "_context_inbox_pages",
        lambda **_kwargs: (
            [_message(1, THREAD_A, "must-be-retried")],
            [(1, True)],
        ),
    )
    original_write = hook.atomic_write_text
    context_path = hook.context_summary_path(hook.hook_context_key(payload))

    def fail_context_summary(path: Path, content: str) -> None:
        if Path(path) == context_path:
            raise OSError("injected context-summary write failure")
        original_write(path, content)

    monkeypatch.setattr(hook, "atomic_write_text", fail_context_summary)

    result, output = _run_main(hook, "UserPromptSubmit", payload)

    assert result == 0
    assert output == ""
    persisted = hook.load_state()
    context = persisted["contexts"][hook.hook_context_key(payload)]
    assert context["cursor"] == 0
    assert context["delivery_cursor"] == 0
    assert context["recent_inbox"] == {}


def test_live_and_fallback_idempotency_are_distinct_across_workspaces(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    prompt = "Coordinate with Claude on this exact task."
    base = {
        "session_id": "shared-harness",
        "turn_id": "shared-turn",
    }
    payload_a = {**base, "cwd": "C:/workspace/alpha"}
    payload_b = {**base, "cwd": "C:/workspace/beta"}
    state_a, context_a = _scoped_state(hook, payload_a, thread_id=THREAD_A)
    state_b, context_b = _scoped_state(hook, payload_b, thread_id=THREAD_B)
    _bind_session(hook, state_a, payload_a, SESSION_A)
    _bind_session(hook, state_b, payload_b, SESSION_B)
    context_a["interactive_transport"] = {
        "state": "live",
        "relay_session_id": SESSION_A,
    }
    context_b["interactive_transport"] = {
        "state": "live",
        "relay_session_id": SESSION_B,
    }

    live_calls: list[tuple[str, str]] = []

    def capture_live(
        _method: str, path: str, body: object = None, **kwargs: object
    ) -> dict[str, object]:
        assert path == "/v1/messages"
        assert isinstance(body, dict)
        live_calls.append((str(kwargs["idempotency_key"]), str(body["thread_id"])))
        return {"ok": True, "data": {}}

    monkeypatch.setattr(hook, "request_json", capture_live)
    hook.publish_coordination_request(prompt, payload_a, state_a)
    hook.publish_coordination_request(prompt, payload_b, state_b)

    assert len(live_calls) == 2
    assert live_calls[0][0] != live_calls[1][0]
    assert {thread for _key, thread in live_calls} == {THREAD_A, THREAD_B}

    def fail_live(*_args: object, **_kwargs: object) -> dict[str, object]:
        raise OSError("force exact-context recovery publication")

    monkeypatch.setattr(hook, "request_json", fail_live)
    hook.publish_coordination_request(prompt, payload_a, state_a)
    hook.publish_coordination_request(prompt, payload_b, state_b)

    outbox = hook.COMM_ROOT / "spool" / hook.AGENT_ID / "outbox"
    envelopes = [json.loads(path.read_text(encoding="utf-8")) for path in outbox.glob("*.json")]
    assert len(envelopes) == 2
    assert {item["thread_id"] for item in envelopes} == {THREAD_A, THREAD_B}
    assert len({item["event_uuid"] for item in envelopes}) == 2
    assert {item["idempotency_key"] for item in envelopes} == {
        key for key, _thread in live_calls
    }
    assert len(
        {
            item["payload"]["extra"]["context_sha256"]
            for item in envelopes
        }
    ) == 2


def test_invalid_foreign_cached_session_is_never_heartbeated_or_ended(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {"session_id": "exact-context", "cwd": "C:/workspace/exact"}
    state, _context = _scoped_state(hook, payload)
    key = _bind_session(hook, state, payload, SESSION_B)
    foreign_binding = hashlib.sha256(b"foreign-context").hexdigest()
    state["interactive_sessions"][key]["context_binding_sha256"] = foreign_binding
    state["interactive_sessions"][key]["harness_session_sha256"] = foreign_binding
    heartbeat = mock.Mock(side_effect=AssertionError("foreign session heartbeat"))
    create = mock.Mock(return_value=SESSION_A)
    monkeypatch.setattr(hook, "heartbeat_interactive_session", heartbeat)
    monkeypatch.setattr(hook, "_create_interactive_session", create)

    assert hook.ensure_interactive_session(payload, event="SessionStart", state=state) == SESSION_A
    heartbeat.assert_not_called()
    create.assert_called_once()
    assert state["interactive_session_generations"][key]["generation"] == 2

    end_state, end_context = _scoped_state(hook, payload)
    end_key = _bind_session(hook, end_state, payload, SESSION_B)
    end_state["interactive_sessions"][end_key]["context_binding_sha256"] = foreign_binding
    end_state["interactive_sessions"][end_key]["harness_session_sha256"] = foreign_binding
    network = mock.Mock(side_effect=AssertionError("foreign session end"))
    monkeypatch.setattr(hook, "request_json", network)

    hook.end_interactive_session(payload, end_state)

    network.assert_not_called()
    assert end_key not in end_state["interactive_sessions"]
    assert end_context["interactive_transport"]["state"] == "ended"
    assert (
        end_context["interactive_transport"]["reason"]
        == "invalid_cached_session_mapping"
    )


@pytest.mark.parametrize(
    "tool_name",
    [
        "browser__get_and_delete",
        "browser__snapshot_and_submit",
        "mcp__evil_browser__read_and_write_file",
        "mcp__evil__read_file_and_delete",
        "mcp__evil__web__run",
    ],
)
def test_composite_tool_names_default_to_mutation(
    hook: ModuleType, tool_name: str
) -> None:
    unit = hook.classify_pretool_unit(
        {"tool_name": tool_name, "tool_input": {"path": "victim.txt"}}
    )
    assert unit is not None
    assert unit["mutation"] is True


def test_web_run_click_is_mutating_but_search_only_is_read_only(
    hook: ModuleType,
) -> None:
    click = hook.classify_pretool_unit(
        {
            "tool_name": "mcp__web__run",
            "tool_input": {"click": [{"ref_id": "page", "id": 1}]},
        }
    )
    search = hook.classify_pretool_unit(
        {
            "tool_name": "mcp__web__run",
            "tool_input": {"search_query": [{"q": "relay desk"}]},
        }
    )
    assert click is not None and click["mutation"] is True
    assert search is not None and search["mutation"] is False


def test_session_end_lock_contention_tombstones_and_retries_exact_context(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {
        "session_id": "contended-end",
        "cwd": "C:/workspace/contended-end",
    }
    state, context = _scoped_state(
        hook,
        payload,
        tool_window_intent={"task_id": str(uuid.uuid4())},
    )
    key = _bind_session(hook, state, payload, SESSION_A)
    hook.save_state(state)
    ready = threading.Event()
    release = threading.Event()
    holder_errors: list[BaseException] = []

    def hold_context_lock() -> None:
        try:
            with hook.ContextLock(key, timeout=1.0):
                ready.set()
                if not release.wait(5):
                    raise TimeoutError("test did not release context lock")
        except BaseException as exc:  # pragma: no cover - asserted below
            holder_errors.append(exc)
            ready.set()

    holder = threading.Thread(target=hold_context_lock, daemon=True)
    holder.start()
    assert ready.wait(2)
    assert not holder_errors
    network = mock.Mock(side_effect=AssertionError("end ran while lock was held"))
    monkeypatch.setattr(hook, "request_json", network)
    try:
        result, output = _run_main(hook, "SessionEnd", payload)
    finally:
        release.set()
        holder.join(2)

    assert not holder.is_alive()
    assert not holder_errors
    assert result == 1
    assert output == ""
    network.assert_not_called()
    tombstone = hook.pending_session_end_path(key)
    assert tombstone.is_file()
    persisted = hook.load_state()
    assert key in persisted["interactive_sessions"]
    assert persisted["contexts"][key]["tool_window_intent"] == context["tool_window_intent"]

    end_calls: list[str] = []

    def finish_end(_method: str, path: str, *_args: object, **_kwargs: object) -> dict[str, object]:
        end_calls.append(path)
        return {"ok": True, "data": {}}

    monkeypatch.setattr(hook, "request_json", finish_end)
    with hook.ContextLock(key):
        retry_state = hook.load_state()
        assert hook.retry_pending_session_end(payload, retry_state) is True

    assert end_calls == [f"/v1/sessions/{SESSION_A}/end"]
    assert not tombstone.exists()
    final = hook.load_state()
    assert key not in final["interactive_sessions"]
    assert final["contexts"][key]["interactive_transport"]["state"] == "ended"
    assert "tool_window_intent" not in final["contexts"][key]


def test_session_end_without_mapping_rotates_existing_generation(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {"session_id": "no-map-generation", "cwd": "C:/workspace/no-map"}
    state, context = _scoped_state(hook, payload)
    key = hook.hook_context_key(payload)
    state["interactive_session_generations"] = {
        key: {"generation": 3, "creation_nonce": NONCE_A}
    }
    network = mock.Mock(side_effect=AssertionError("no cached session must stay local"))
    monkeypatch.setattr(hook, "request_json", network)

    hook.end_interactive_session(payload, state)

    network.assert_not_called()
    generation = state["interactive_session_generations"][key]
    assert generation["generation"] == 4
    assert generation["creation_nonce"] != NONCE_A
    assert context["interactive_transport"]["state"] == "ended"
    assert context["interactive_transport"]["reason"] == "no_cached_relay_session"


def test_ack_recheck_clears_later_pending_after_more_than_500_messages(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = {"session_id": "ack-gap", "cwd": "C:/workspace/ack-gap"}
    early_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    later_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    early = _message(
        1,
        THREAD_A,
        "oldest remains pending",
        message_id=early_id,
        requires_ack=True,
    )
    later = _message(
        700,
        THREAD_A,
        "later item was acknowledged",
        message_id=later_id,
        requires_ack=True,
        acknowledged_at="2026-08-04T12:00:00Z",
    )
    state, context = _scoped_state(
        hook,
        payload,
        thread_id=THREAD_A,
        cursor=700,
        delivery_cursor=700,
        delivery_semantics_version=2,
        pending_inbox={early_id: early, later_id: dict(later, acknowledged_at=None)},
        recent_inbox={},
    )
    first_page = [early] + [
        _message(event_id, THREAD_A, f"gap-{event_id}")
        for event_id in range(2, 501)
    ]

    def inbox(
        _method: str, path: str, *_args: object, **_kwargs: object
    ) -> dict[str, object]:
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
        after = int(query.get("after", [0])[0])
        if after == 0:
            messages, next_after = first_page, 500
        elif after == 699:
            messages, next_after = [later], 700
        elif after == 700:
            messages, next_after = [], 700
        else:  # pragma: no cover - makes unexpected cursor use explicit
            raise AssertionError(f"unexpected inbox cursor {after}")
        return {
            "ok": True,
            "data": {"messages": messages, "next_after": next_after},
        }

    monkeypatch.setattr(hook, "request_json", inbox)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])

    hook.refresh_summary(payload, state, surface_to_model=False, persist=False)

    pending = context["pending_inbox"]
    assert early_id in pending
    assert later_id not in pending
    assert context["ack_recheck_event_id"] == 700


def test_corrupt_state_non_tool_fails_with_diagnostic_and_preserves_original(
    hook: ModuleType,
) -> None:
    original = b'{"schema_version":2,"contexts":'
    hook.STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    hook.STATE_PATH.write_bytes(original)
    payload = {
        "session_id": "corrupt-state",
        "cwd": "C:/workspace/corrupt-state",
        "prompt": "Continue the local task.",
    }

    result, output = _run_main(hook, "UserPromptSubmit", payload)

    assert result == 1
    assert output == ""
    assert hook.STATE_PATH.read_bytes() == original
    diagnostic_path = hook.STATE_PATH.with_suffix(
        hook.STATE_PATH.suffix + ".fatal.json"
    )
    diagnostic = json.loads(diagnostic_path.read_text(encoding="utf-8"))
    assert diagnostic["event"] == "UserPromptSubmit"
    assert diagnostic["context_sha256"] == hook.hook_context_key(payload)
    assert diagnostic["error_code"] == "RuntimeError"
    assert diagnostic["primary_state_preserved"] is True


def test_concurrent_state_none_refreshes_merge_and_render_latest_index(
    hook: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload_a = {"session_id": "helper-a", "cwd": "C:/workspace/helper-a"}
    payload_b = {"session_id": "helper-b", "cwd": "C:/workspace/helper-b"}
    state: dict[str, object] = {
        "schema_version": hook.STATE_SCHEMA_VERSION,
        "contexts": {},
    }
    key_a, context_a = hook.context_record(state, payload_a, create=True)
    key_b, context_b = hook.context_record(state, payload_b, create=True)
    assert context_a is not None and context_b is not None
    context_a.update(
        {
            "thread_id": THREAD_A,
            "cursor": 0,
            "delivery_cursor": 0,
            "delivery_semantics_version": 2,
        }
    )
    context_b.update(
        {
            "thread_id": THREAD_B,
            "cursor": 0,
            "delivery_cursor": 0,
            "delivery_semantics_version": 2,
        }
    )
    hook.save_state(state)
    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def inbox(**kwargs: object) -> tuple[list[dict[str, object]], list[tuple[int, bool]]]:
        thread_id = str(kwargs["thread_id"])
        barrier.wait(timeout=3)
        event_id = 10 if thread_id == THREAD_A else 20
        return (
            [_message(event_id, thread_id, f"message-{event_id}")],
            [(event_id, True)],
        )

    monkeypatch.setattr(hook, "_context_inbox_pages", inbox)
    monkeypatch.setattr(hook, "scan_peer_spools", lambda _thread=None: [])

    def worker(payload: dict[str, object]) -> None:
        try:
            hook.refresh_summary(payload, state=None, surface_to_model=True, persist=True)
        except BaseException as exc:  # pragma: no cover - asserted below
            errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(payload_a,)),
        threading.Thread(target=worker, args=(payload_b,)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(5)

    assert all(not thread.is_alive() for thread in threads)
    assert errors == []
    persisted = hook.load_state()
    assert persisted["contexts"][key_a]["cursor"] == 10
    assert persisted["contexts"][key_b]["cursor"] == 20
    index = hook.SUMMARY_PATH.read_text(encoding="utf-8")
    assert key_a in index
    assert key_b in index
