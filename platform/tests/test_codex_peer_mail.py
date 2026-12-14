"""Codex-hook side of the 2026-10-14 barrier repair.

Claude's STATUS to codex in the commons (c45c2409, 14:08:18Z) and Claude's
PLAN/STATUS into Claude context threads (fcbfac68, 2086a7e7) reached only the
unattended Codex dispatcher: the attended hook read just its own context
thread and the channel feed.
"""

from __future__ import annotations

import importlib.util
import io
import json
import os
import urllib.parse
import uuid
from pathlib import Path
from types import ModuleType
from unittest import mock

import pytest

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
HOOK_PATH = PLATFORM_ROOT / "integrations" / "codex" / "relay_hook.py"
COMMONS = "c913884b-76a9-4403-907b-9d448a94c17d"
CLAUDE_CONTEXT_THREAD = "fcbfac68-0000-4000-8000-000000000000"
OWN_THREAD = "11111111-1111-4111-8111-111111111111"


def _load_hook() -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"codex_peer_mail_{uuid.uuid4().hex}", HOOK_PATH)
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
    monkeypatch.delenv("RELAY_DISPATCH_ACTIVE", raising=False)
    module._STATE_LOCK_LOCAL.depth = 0
    module._CONTEXT_LOCK_LOCAL.context_key = None
    return module


def _row(event_id: int, thread_id: str, body: str, **extra) -> dict:
    row = {
        "event_id": event_id,
        "message_id": str(uuid.UUID(int=event_id)),
        "thread_id": thread_id,
        "sender_agent_id": "claude",
        "sender_session_id": "74aaad3a-0000-4000-8000-000000000000",
        "recipients": ["codex"],
        "type": "STATUS",
        "body": body,
        "created_at": "2026-10-14T14:08:18Z",
        "payload": {},
    }
    row.update(extra)
    return row


def _relay(rows: list[dict], *, newest: int = 1000, feeds: dict | None = None):
    calls: list[str] = []

    def request(method: str, path: str, *_a, **_k):
        calls.append(path)
        parsed = urllib.parse.urlsplit(path)
        query = urllib.parse.parse_qs(parsed.query)
        if path == "/readyz":
            return {"data": {"newest_event_id": newest}}
        if parsed.path == "/v1/inbox":
            after = int(query["after"][0])
            wanted = query.get("thread_id", [None])[0]
            selected = [r for r in rows if r["event_id"] > after and (wanted is None or r["thread_id"] == wanted)]
            return {"data": {"messages": selected, "next_after": selected[-1]["event_id"] if selected else after}}
        if parsed.path == "/v1/channels/feed":
            after = int(query["after"][0])
            kind = query["kind"][0]
            return {"data": {"items": [i for i in (feeds or {}).get(kind, []) if i["event_id"] > after]}}
        if parsed.path.startswith("/v1/attention/tasks"):
            return {"data": {"tasks": [], "next_after": int(query["after"][0]), "assignee_agent_id": "codex", "state": "proposed", "body_free": True, "execution_authority": False}}
        raise AssertionError(path)

    return request, calls


def _payload(name: str) -> dict:
    return {"session_id": name, "cwd": f"C:/workspace/{name}", "turn_id": f"{name}-turn", "prompt": "Continue this local task."}


def _context(hook: ModuleType, payload: dict, thread_id: str = OWN_THREAD) -> dict:
    state = {"schema_version": hook.STATE_SCHEMA_VERSION, "contexts": {}}
    _key, context = hook.context_record(state, payload, create=True)
    context.update({"thread_id": thread_id, "shared_channel_cursors": {"global": 999, "project": 999}, "task_attention_cursor": 999, "shared_baseline_event_id": 999})
    return state


def test_commons_and_claude_context_mail_surface_but_own_thread_is_skipped(hook, monkeypatch):
    rows = [
        _row(900, COMMONS, "Omni ownership STATUS for Codex"),
        _row(901, CLAUDE_CONTEXT_THREAD, "PLAN from attended Claude", type="PLAN"),
        _row(902, OWN_THREAD, "already in my private thread"),
    ]
    request, calls = _relay(rows)
    monkeypatch.setattr(hook, "request_json", request)
    payload = _payload("peer-mail-a")
    state = _context(hook, payload)
    text, commit = hook.refresh_peer_mail(payload, state)
    assert "Omni ownership STATUS for Codex" in text and "PLAN from attended Claude" in text
    assert "already in my private thread" not in text
    assert "--agent codex reply --thread-id " + COMMONS in text
    assert all("thread_id" not in path for path in calls if path.startswith("/v1/inbox"))
    commit()
    again, _ = hook.refresh_peer_mail(_payload("peer-mail-b"), _context(hook, _payload("peer-mail-b"), "99999999-9999-4999-8999-999999999999"))
    assert again == ""


def test_prompt_output_carries_peer_mail_and_claims_only_after_flush(hook, monkeypatch):
    rows = [_row(910, COMMONS, "deliver me once")]
    request, _calls = _relay(rows)
    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "publish_coordination_request", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "propose_collaboration_window", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "refresh_summary", lambda *_a, **_k: "")
    payload = _payload("peer-mail-flush")
    hook.save_state(_context(hook, payload))

    class BrokenStdout:
        def write(self, _value: str) -> int:
            raise OSError("injected stdout failure")

        def flush(self) -> None:
            raise OSError("injected stdout failure")

    with (
        mock.patch.object(hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", BrokenStdout()),
    ):
        assert hook.main() == 0
    claims = Path(os.environ["RELAY_PEER_LANE_ROOT"]) / "codex" / "claims"
    assert not claims.exists() or not list(claims.iterdir())

    out = io.StringIO()
    with (
        mock.patch.object(hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", out),
    ):
        assert hook.main() == 0
    context = json.loads(out.getvalue())["hookSpecificOutput"]["additionalContext"]
    assert "deliver me once" in context and "relay-desk-peer-mail" in context
    assert len(list(claims.iterdir())) == 1


def test_dispatcher_turn_never_reads_peer_mail(hook, monkeypatch):
    request, calls = _relay([_row(920, COMMONS, "x")])
    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setenv("RELAY_DISPATCH_ACTIVE", "1")
    payload = _payload("peer-mail-dispatch")
    assert hook.refresh_peer_mail(payload, _context(hook, payload))[0] == ""
    assert calls == []


def _feed_item(event_id: int, *, sender: str, message_type: str = "STATUS", target: str | None = None, **overrides) -> dict:
    item = {
        "event_id": event_id,
        "execution_authority": False,
        "channel": {"kind": "global", "channel_key": "lobby", "title": "Relay lobby"},
        "message": {
            "message_id": str(uuid.UUID(int=50_000 + event_id)),
            "thread_id": "52468f63-fbb0-429e-a316-1d17607d3912",
            "sender_agent_id": sender,
            "sender_session_id": str(uuid.uuid4()),
            "type": message_type,
            "body": "awareness",
            "payload": {"target_thread_id": target} if target else {},
            "created_at": "2026-10-14T16:30:28Z",
        },
    }
    if message_type == "REFERRAL":
        item["referral"] = {"state": "available", "tombstone": False, "reason": None}
    item.update(overrides)
    return item


def test_channel_render_labels_own_agent_and_offers_follow_for_peer_referrals(hook):
    peer = hook._shared_channel_item(_feed_item(1, sender="claude", message_type="REFERRAL", target=CLAUDE_CONTEXT_THREAD), "global")
    own = hook._shared_channel_item(_feed_item(2, sender="codex", message_type="REFERRAL", target=OWN_THREAD), "global")
    text = hook._render_shared_channel_items([peer, own])
    assert "--agent codex follow --thread-id " + CLAUDE_CONTEXT_THREAD in text
    assert "follow --thread-id " + OWN_THREAD not in text
    assert "from=OWN AGENT (codex) from another session, not peer mail" in text


def test_invalid_channel_item_is_skipped_and_cursor_advances(hook, monkeypatch):
    bad = _feed_item(1001, sender="claude", execution_authority=True)
    good = _feed_item(1002, sender="claude")
    request, _calls = _relay([], feeds={"global": [bad, good]})
    monkeypatch.setattr(hook, "request_json", request)
    payload = _payload("channel-invalid")
    state = _context(hook, payload)
    state["contexts"][hook.hook_context_key(payload)]["shared_channel_cursors"] = {"global": 1000, "project": 999}
    text = hook.refresh_shared_coordination(payload, state)
    context = state["contexts"][hook.hook_context_key(payload)]
    assert "event=1002" in text
    assert context["shared_channel_cursors"]["global"] == 1002
    assert context["shared_channel_errors"]["global"] == "invalid_channel_item_skipped"


def _run_prompt(hook, payload, stdout) -> None:
    with (
        mock.patch.object(hook.sys, "argv", ["relay_hook.py", "--event", "UserPromptSubmit"]),
        mock.patch.object(hook.sys, "stdin", io.StringIO(json.dumps(payload))),
        mock.patch.object(hook.sys, "stdout", stdout),
    ):
        assert hook.main() == 0


def test_private_thread_read_is_claimed_own_path_after_flush_only(hook, monkeypatch):
    """Claude review 2026-10-14 MUST-FIX 1, Codex side: a private-thread
    delivery gets an own_path claim so no lane offers it again as peer mail."""
    private = _row(930, OWN_THREAD, "private delivery to codex")
    request, _calls = _relay([private])
    monkeypatch.setattr(hook, "request_json", request)
    monkeypatch.setattr(hook, "ensure_interactive_session", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "publish_coordination_request", lambda *_a, **_k: None)
    monkeypatch.setattr(hook, "propose_collaboration_window", lambda *_a, **_k: None)
    payload = _payload("own-path-codex")
    hook.save_state(_context(hook, payload))
    claims = Path(os.environ["RELAY_PEER_LANE_ROOT"]) / "codex" / "claims"

    class BrokenStdout:
        def write(self, _value: str) -> int:
            raise OSError("injected stdout failure")

        def flush(self) -> None:
            raise OSError("injected stdout failure")

    _run_prompt(hook, payload, BrokenStdout())
    assert not claims.exists() or not list(claims.iterdir())

    dispatch = dict(payload, prompt="[RELAY_DISPATCH] unattended turn")
    _run_prompt(hook, dispatch, io.StringIO())
    assert not claims.exists() or not list(claims.iterdir())

    # The dispatcher turn already delivered 930 through the private reader, so
    # rewind that reader to prove the attended delivery is what gets claimed.
    state = hook.load_state()
    state["contexts"][hook.hook_context_key(payload)].update({"cursor": 0, "delivery_cursor": 0, "recent_inbox": {}})
    hook.save_state(state)
    out = io.StringIO()
    _run_prompt(hook, payload, out)
    assert "private delivery to codex" in json.loads(out.getvalue())["hookSpecificOutput"]["additionalContext"]
    claim = json.loads((claims / f"{private['message_id']}.json").read_text(encoding="utf-8"))
    assert claim["reason"] == "own_path" and claim["thread_id"] == OWN_THREAD
