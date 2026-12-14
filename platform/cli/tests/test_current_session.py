from __future__ import annotations

import importlib.util
import io
import json
from pathlib import Path
from types import SimpleNamespace
import urllib.error
from unittest import mock

import pytest

from cli import current_session as current

HARNESS = "11111111-1111-4111-8111-111111111111"
THREAD = "22222222-2222-4222-8222-222222222222"
SESSION = "33333333-3333-4333-8333-333333333333"


@pytest.fixture
def transcript(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_THREAD_ID", HARNESS)
    root = tmp_path / "sessions"
    root.mkdir()
    workspace = tmp_path / "project"
    workspace.mkdir()
    path = root / f"rollout-{HARNESS}.jsonl"
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": HARNESS, "cwd": str(workspace), "source": "vscode"}}) + "\nNOT A MESSAGE TO READ", encoding="utf-8")
    return root, workspace, path


def test_resolves_original_workspace_after_cwd_changes(transcript, monkeypatch, tmp_path):
    root, workspace, _ = transcript
    monkeypatch.chdir(tmp_path)
    assert current.resolve_payload(session_root=root) == {"session_id": HARNESS, "cwd": str(workspace)}


def test_missing_harness_never_uses_latest_transcript(transcript, monkeypatch):
    monkeypatch.delenv("CODEX_THREAD_ID")
    with pytest.raises(current.ContextError, match="CODEX_THREAD_ID"):
        current.resolve_payload(session_root=transcript[0])


def test_filename_match_without_metadata_identity_is_rejected(transcript):
    root, _, path = transcript
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": THREAD, "cwd": "elsewhere"}}))
    with pytest.raises(current.ContextError, match="Exactly one"):
        current.resolve_payload(session_root=root)


def test_duplicate_conflicting_workspaces_fail_closed(transcript):
    root, _, _ = transcript
    (root / f"other-{HARNESS}.jsonl").write_text(json.dumps({"type": "session_meta", "payload": {"id": HARNESS, "cwd": "different"}}))
    with pytest.raises(current.ContextError, match="Exactly one"):
        current.resolve_payload(session_root=root)


def test_subagent_cannot_register_as_root(transcript):
    root, workspace, path = transcript
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": HARNESS, "cwd": str(workspace), "source": {"subagent": {"thread_spawn": {}}}}}))
    with pytest.raises(current.ContextError, match="subagents"):
        current.resolve_payload(session_root=root)


def test_workspace_override_requires_same_repository(transcript, tmp_path):
    root, _, _ = transcript
    with mock.patch.object(current, "git_identity", side_effect=["repo-A", "repo-B"]):
        with pytest.raises(current.ContextError, match="neither"):
            current.resolve_payload(str(tmp_path / "foreign"), session_root=root)


def test_worktree_override_keeps_original_binding(transcript, tmp_path):
    root, workspace, _ = transcript
    with mock.patch.object(current, "git_identity", return_value="one-repo"):
        payload = current.resolve_payload(str(tmp_path / "worktree"), session_root=root)
    assert payload["cwd"] == str(workspace)


@pytest.fixture
def relocated(transcript, tmp_path, monkeypatch):
    root, workspace, path = transcript
    target = tmp_path / "native-data" / "relocated.jsonl"
    target.parent.mkdir()
    path.replace(target)
    metadata = {"id": HARNESS, "cwd": str(workspace), "path": str(target), "source": "vscode", "parentThreadId": None}
    lookup = mock.Mock(return_value=metadata)
    monkeypatch.setattr(current, "native_thread_metadata", lookup)
    return root, workspace, target, metadata, lookup


def test_relocated_transcript_uses_exact_native_path_after_cwd_change(relocated, monkeypatch, tmp_path):
    root, workspace, _, _, lookup = relocated
    monkeypatch.chdir(tmp_path)
    assert current.resolve_payload(session_root=root) == {"session_id": HARNESS, "cwd": str(workspace)}
    lookup.assert_called_once_with(HARNESS)


def test_existing_invalid_transcript_does_not_fall_back_to_another_path(transcript, monkeypatch):
    root, _, path = transcript
    path.write_text("invalid metadata")
    lookup = mock.Mock()
    monkeypatch.setattr(current, "native_thread_metadata", lookup)
    with pytest.raises(current.ContextError, match="Exactly one"):
        current.resolve_payload(session_root=root)
    lookup.assert_not_called()


@pytest.mark.parametrize("source", [None, "unknown", {"subagent": {"thread_spawn": {}}}])
def test_relocated_native_source_must_prove_root(relocated, source):
    root, _, _, metadata, _ = relocated
    metadata["source"] = source
    with pytest.raises(current.ContextError, match="verified interactive Codex root"):
        current.resolve_payload(session_root=root)


def test_relocated_native_child_cannot_use_root_metadata(relocated):
    root, _, _, metadata, _ = relocated
    metadata["parentThreadId"] = THREAD
    with pytest.raises(current.ContextError, match="subagents"):
        current.resolve_payload(session_root=root)


def test_relocated_native_id_must_equal_current_harness(relocated):
    root, _, _, metadata, _ = relocated
    metadata["id"] = THREAD
    with pytest.raises(current.ContextError, match="exact task"):
        current.resolve_payload(session_root=root)


def test_relocated_transcript_cannot_substitute_a_root_for_child(relocated):
    root, workspace, path, _, _ = relocated
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": THREAD, "cwd": str(workspace), "source": "vscode"}}))
    with pytest.raises(current.ContextError, match="Exactly one"):
        current.resolve_payload(session_root=root)


def test_relocated_transcript_child_source_is_rejected(relocated):
    root, workspace, path, _, _ = relocated
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": HARNESS, "cwd": str(workspace), "source": {"subagent": {}}}}))
    with pytest.raises(current.ContextError, match="subagents"):
        current.resolve_payload(session_root=root)


@pytest.mark.parametrize("field,value", [("cwd", "relative-workspace"), ("path", "relative-transcript")])
def test_relocated_metadata_paths_cannot_depend_on_shell_cwd(relocated, field, value):
    root, _, _, metadata, _ = relocated
    metadata[field] = value
    with pytest.raises(current.ContextError, match="exact transcript"):
        current.resolve_payload(session_root=root)


def test_relocated_native_and_transcript_cwd_must_agree(relocated, tmp_path):
    root, _, _, metadata, _ = relocated
    metadata["cwd"] = str(tmp_path / "unrelated")
    with pytest.raises(current.ContextError, match="disagree"):
        current.resolve_payload(session_root=root)


def test_relocated_unknown_transcript_source_cannot_borrow_native_root_source(relocated):
    root, workspace, path, _, _ = relocated
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": HARNESS, "cwd": str(workspace)}}))
    with pytest.raises(current.ContextError, match="disagree"):
        current.resolve_payload(session_root=root)


def test_relocated_workspace_override_does_not_choose_context(relocated, tmp_path):
    with mock.patch.object(current, "git_identity", side_effect=["repo-A", "repo-B"]):
        with pytest.raises(current.ContextError, match="neither"):
            current.resolve_payload(str(tmp_path / "unrelated"), session_root=relocated[0])


def test_native_lookup_reads_only_exact_thread_metadata(monkeypatch, tmp_path):
    writes = []
    class Input(io.StringIO):
        def write(self, value):
            writes.append(json.loads(value))
            return super().write(value)
    process = SimpleNamespace(
        stdin=Input(), stdout=io.StringIO(json.dumps({"id": 1, "result": {}}) + "\n" + json.dumps({"id": 2, "result": {"thread": {"id": HARNESS, "cwd": str(tmp_path), "path": str(tmp_path / "rollout.jsonl"), "source": "vscode", "preview": "must not retain", "turns": []}}}) + "\n"),
        wait=mock.Mock(return_value=0), terminate=mock.Mock(), kill=mock.Mock(),
    )
    monkeypatch.setattr(current.shutil, "which", lambda _: "codex-test")
    spawn = mock.Mock(return_value=process)
    monkeypatch.setattr(current.subprocess, "Popen", spawn)
    result = current.native_thread_metadata(HARNESS)
    assert "preview" not in result and "turns" not in result
    assert [item["method"] for item in writes] == ["initialize", "initialized", "thread/read"]
    assert writes[-1]["params"] == {"threadId": HARNESS, "includeTurns": False}
    assert spawn.call_args.args[0] == ["codex-test", "app-server"]
    process.terminate.assert_not_called()


def test_native_lookup_does_not_expose_provider_or_server_errors(monkeypatch):
    process = SimpleNamespace(stdin=io.StringIO(), stdout=io.StringIO(json.dumps({"id": 1, "error": {"message": "secret-like error body"}}) + "\n"), wait=mock.Mock(return_value=0))
    monkeypatch.setattr(current.shutil, "which", lambda _: "codex-test")
    monkeypatch.setattr(current.subprocess, "Popen", lambda *a, **kw: process)
    with pytest.raises(current.ContextError) as error:
        current.native_thread_metadata(HARNESS)
    assert error.value.code == "native_context_unavailable"
    assert "secret-like" not in str(error.value)


def test_native_metadata_timeout_stops_only_owned_subprocess(monkeypatch):
    process = SimpleNamespace(
        stdin=io.StringIO(), stdout=io.StringIO(""),
        wait=mock.Mock(side_effect=[current.subprocess.TimeoutExpired("codex-test", 2), 0]),
        terminate=mock.Mock(), kill=mock.Mock(),
    )
    monkeypatch.setattr(current.shutil, "which", lambda _: "codex-test")
    monkeypatch.setattr(current.subprocess, "Popen", lambda *a, **kw: process)
    monkeypatch.setattr(current.time, "monotonic", mock.Mock(side_effect=[0, 20]))
    with pytest.raises(current.ContextError) as error:
        current.native_thread_metadata(HARNESS)
    assert error.value.code == "native_context_unavailable"
    process.terminate.assert_called_once_with()
    process.kill.assert_not_called()


def test_send_retries_byte_identical_request_and_key():
    calls = []
    def request(*args, **kwargs):
        calls.append((args, kwargs))
        if len(calls) == 1:
            raise TimeoutError()
        return {"ok": True}
    hook = SimpleNamespace(request_json=request, redact=lambda value: value, canonical_json_bytes=lambda value: json.dumps(value, sort_keys=True).encode())
    args = SimpleNamespace(body="bounded plan", body_file=None, recipient="claude", type="PLAN", requires_ack=False, key=None)
    binding = {"thread_id": THREAD, "session_id": SESSION}
    result = current.send(hook, binding, args)
    assert result["receipt"]["ok"]
    assert calls[0] == calls[1]
    assert calls[0][1]["session_id"] == SESSION


def test_send_does_not_retry_forbidden():
    hook = SimpleNamespace(request_json=mock.Mock(side_effect=urllib.error.HTTPError("", 403, "", {}, None)), redact=lambda value: value, canonical_json_bytes=lambda value: b"body")
    args = SimpleNamespace(body="plan", body_file=None, recipient="claude", type="PLAN", requires_ack=False, key=None)
    with pytest.raises(urllib.error.HTTPError):
        current.send(hook, {"thread_id": THREAD, "session_id": SESSION}, args)
    assert hook.request_json.call_count == 1


def test_peer_discovery_does_not_expose_tasks_or_bodies():
    hook = SimpleNamespace(request_json=lambda *a, **kw: {"data": {"agents": [{"agent_id": "claude", "session_id": SESSION, "active_tasks": [{"title": "private"}], "body": "private"}]}}, data_object=lambda response: response["data"])
    rows = current.peers(hook, SESSION)
    assert rows[0]["agent_id"] == "claude"
    assert "active_tasks" not in rows[0] and "body" not in rows[0]


def test_sync_broken_output_does_not_commit_cursors(monkeypatch):
    state = {"cursor": 1}
    hook = SimpleNamespace(AGENT_ID="codex", ContextLock=lambda key: mock.MagicMock(), hook_context_key=lambda p: "key", load_state=lambda: state,
                           context_record=lambda *a: ("key", {}),
                           refresh_summary=lambda *a, **kw: state.update(cursor=8) or "message", refresh_shared_coordination=lambda *a: "",
                           save_state=mock.Mock(), _write_latest_context_index=mock.Mock())
    monkeypatch.setattr(current, "load_hook", lambda: hook)
    monkeypatch.setattr(current, "resolve_payload", lambda workspace: {})
    monkeypatch.setattr(current, "connect", lambda *a: {})
    monkeypatch.setattr(current, "binding_data", lambda *a: {})
    with mock.patch("builtins.print", side_effect=[BrokenPipeError(), None]):
        assert current.main(["sync"]) == 2
    hook.save_state.assert_not_called()


def test_connect_refuses_remote_thread_context_mismatch():
    hook = SimpleNamespace(read_interactive_vault_secret=lambda: "in-memory-test-token", retry_pending_session_end=lambda *a: True,
                           ensure_interactive_session=lambda *a, **kw: SESSION, ensure_hook_thread=lambda *a: THREAD,
                           request_json=lambda *a, **kw: {"data": {"thread": {"thread_id": THREAD, "participants": ["codex"], "metadata": {"purpose": "harness_hook_coordination_v2", "origin_context_sha256": "foreign"}}}},
                           data_object=lambda r: r["data"], AGENT_ID="codex", hook_context_key=lambda p: "mine")
    with pytest.raises(current.ContextError, match="does not match"):
        current.connect(hook, {}, {})


def test_claude_resolves_only_verified_ancestor(tmp_path, monkeypatch):
    root = tmp_path / "claude"
    (root / "sessions").mkdir(parents=True)
    (root / "sessions/50.json").write_text(json.dumps({"pid": 50, "procStart": "12345", "kind": "interactive", "sessionId": HARNESS, "cwd": str(tmp_path)}))
    # A newer unrelated session is deliberately present and must be ignored.
    (root / "sessions/60.json").write_text(json.dumps({"pid": 60, "procStart": "99999", "kind": "interactive", "sessionId": THREAD, "cwd": "unrelated"}))
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID", raising=False)
    monkeypatch.delenv("CLAUDE_SESSION_ID", raising=False)
    monkeypatch.setattr(current, "windows_ancestor_births", lambda: {50: "12345"})
    assert current.resolve_claude_payload(root=root) == {"session_id": HARNESS, "cwd": str(tmp_path)}


def test_claude_recycled_ancestor_pid_does_not_bind(tmp_path, monkeypatch):
    (tmp_path / "sessions").mkdir()
    (tmp_path / "sessions/50.json").write_text(json.dumps({"pid": 50, "procStart": "OLD", "kind": "interactive", "sessionId": HARNESS, "cwd": str(tmp_path)}))
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID", raising=False)
    monkeypatch.delenv("CLAUDE_SESSION_ID", raising=False)
    monkeypatch.setattr(current, "windows_ancestor_births", lambda: {50: "NEW"})
    with pytest.raises(current.ContextError, match="no exact"):
        current.resolve_claude_payload(root=tmp_path)


def test_claude_environment_must_match_live_ancestor(tmp_path, monkeypatch):
    (tmp_path / "sessions").mkdir()
    (tmp_path / "sessions/50.json").write_text(json.dumps({"pid": 50, "procStart": "123", "kind": "interactive", "sessionId": HARNESS, "cwd": str(tmp_path)}))
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", THREAD)
    monkeypatch.setattr(current, "windows_ancestor_births", lambda: {50: "123"})
    with pytest.raises(current.ContextError, match="disagree"):
        current.resolve_claude_payload(root=tmp_path)


def test_claude_explicit_environment_reads_exact_transcript(tmp_path, monkeypatch):
    root = tmp_path / "projects/project"
    root.mkdir(parents=True)
    (root / f"{HARNESS}.jsonl").write_text(json.dumps({"type": "ai-title", "sessionId": HARNESS}) + "\n" + json.dumps({"sessionId": HARNESS, "cwd": str(tmp_path), "isSidechain": False}) + "\n")
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", HARNESS)
    monkeypatch.setattr(current, "windows_ancestor_births", lambda: {})
    assert current.resolve_claude_payload(root=tmp_path)["session_id"] == HARNESS


def test_shared_baseline_skips_history_without_touching_private_cursor(monkeypatch):
    context = {"cursor": 12, "shared_channel_cursors": {"global": 4}}
    thread_data = {"thread": {"thread_id": THREAD, "participants": ["codex", "claude"], "metadata": {"purpose": "harness_hook_coordination_v2", "origin_context_sha256": "mine"}}, "messages": [{"message_id": HARNESS, "sender_agent_id": "codex", "type": "QUESTION"}]}
    hook = SimpleNamespace(read_interactive_vault_secret=lambda: "test-only", retry_pending_session_end=lambda *a: True,
                           ensure_interactive_session=lambda *a, **kw: SESSION, ensure_hook_thread=lambda *a: THREAD,
                           request_json=lambda method, path, **kw: {"data": {"newest_event_id": 900}} if path == "/readyz" else {"data": thread_data},
                           data_object=lambda r: r["data"], AGENT_ID="codex", hook_context_key=lambda p: "mine",
                           context_record=lambda *a: ("mine", context), save_state=mock.Mock())
    monkeypatch.setattr(current, "binding_data", lambda *a: {})
    result = current.connect(hook, {}, {})
    assert context["cursor"] == 12
    assert context["shared_channel_cursors"] == {"global": 900, "project": 900}
    assert result["outgoing_requests"][0]["reply_state"] == "awaiting_reply"
    current.connect(hook, {}, {})
    assert hook.save_state.call_count == 1


def test_reply_requires_recipient_message_in_exact_thread():
    hook = SimpleNamespace(AGENT_ID="codex", data_object=lambda r: r["data"], request_json=lambda *a, **kw: {"data": {"thread": {"thread_id": THREAD, "participants": ["codex", "claude"]}, "messages": [{"message_id": HARNESS, "sender_agent_id": "codex"}]}})
    args = SimpleNamespace(thread_id=THREAD, reply_to=HARNESS, recipient="claude")
    with pytest.raises(current.ContextError, match="not from this recipient"):
        current.reply_binding(hook, {"session_id": SESSION}, args)


def test_announce_contains_pointer_and_no_private_message_body():
    calls = []
    def request(method, path, body, **kwargs):
        calls.append((path, body, kwargs))
        return {"data": {"channel": {"thread_id": THREAD}}}
    hook = SimpleNamespace(AGENT_ID="codex", request_json=request, data_object=lambda response: response["data"])
    current.announce(hook, {"session_id": SESSION, "context_sha256": "scope", "session_generation": 1, "thread_id": HARNESS})
    assert calls[1][1]["payload"] == {"target_thread_id": HARNESS}
    assert calls[1][1]["type"] == "REFERRAL"


def test_offline_peer_can_be_rediscovered_without_rebinding_or_copying_body():
    calls = []
    def request(method, path, body, **kwargs):
        calls.append((path, body, kwargs))
        return {"data": {"channel": {"thread_id": THREAD}}}
    hook = SimpleNamespace(AGENT_ID="codex", request_json=request, data_object=lambda r: r["data"])
    binding = {"session_id": SESSION, "context_sha256": "same-exact-context", "session_generation": 2, "thread_id": HARNESS}
    for key in (None, "oct13-offline-update", "oct13-offline-update", "oct14-peer-resume"):
        current.announce(hook, binding, key)
    posts = [call for call in calls if call[0].endswith("/messages")]
    assert posts[0][2]["idempotency_key"] != posts[1][2]["idempotency_key"]
    assert posts[1][2]["idempotency_key"] == posts[2][2]["idempotency_key"]
    assert posts[2][2]["idempotency_key"] != posts[3][2]["idempotency_key"]
    assert all(call[1]["payload"] == {"target_thread_id": HARNESS} for call in posts)
    assert all(call[2]["session_id"] == SESSION for call in posts)
    assert binding["session_generation"] == 2 and binding["thread_id"] == HARNESS
    args = current.build_parser().parse_args(["announce", "--key", "oct14-peer-resume"])
    assert args.key == "oct14-peer-resume"
    with pytest.raises(current.ContextError, match="Referral key"):
        current.announce(hook, binding, " " * 3)


def test_announce_keys_obey_actual_server_contract_and_pin_complete_identity():
    from aiohttp.test_utils import make_mocked_request
    from backend.errors import ApiError
    from backend.validation import idempotency_key

    calls = []
    def request(method, path, body, **kwargs):
        validated = idempotency_key(make_mocked_request(method, path, headers={"Idempotency-Key": kwargs["idempotency_key"]}))
        calls.append((path, body, validated))
        return {"data": {"channel": {"thread_id": THREAD}}}

    hook = SimpleNamespace(AGENT_ID="codex", request_json=request, data_object=lambda r: r["data"])
    binding = {"session_id": SESSION, "context_sha256": "a" * 64, "session_generation": 2, "thread_id": HARNESS}
    original = dict(binding)
    logical_key = "\u2603" * 200
    current.announce(hook, binding)
    current.announce(hook, binding, logical_key)
    current.announce(hook, binding, logical_key)
    for field, value in (("session_id", THREAD), ("context_sha256", "b" * 64), ("session_generation", 3), ("thread_id", THREAD)):
        current.announce(hook, {**binding, field: value}, logical_key)
    current.announce(hook, binding, "new-logical-key")
    hook.AGENT_ID = "claude"
    current.announce(hook, binding, logical_key)
    posts = [call for call in calls if call[0].endswith("/messages")]
    assert posts[0][2] == "current-context-referral:" + "a" * 64 + ":2"
    assert posts[1][2] == posts[2][2]
    assert len(set(call[2] for call in posts[2:])) == len(posts[2:])
    assert all(len(call[2]) <= 128 and call[2].isascii() for call in posts)
    assert all(call[1]["payload"] == {"target_thread_id": HARNESS if i != 6 else THREAD} for i, call in enumerate(posts))
    assert binding == original
    # This is the deployed failure, with a realistic context digest, checked
    # against the server's actual header validator rather than a permissive mock.
    old_key = "current-context-referral:" + "a" * 64 + ":2:logical:" + "b" * 64
    with pytest.raises(ApiError) as raised:
        idempotency_key(make_mocked_request("POST", "/v1/channels/x/messages", headers={"Idempotency-Key": old_key}))
    assert raised.value.status == 422 and raised.value.code == "invalid_idempotency_key"


@pytest.mark.parametrize("payload", [
    {"dispatch_generated": True, "coordination_state": "NEEDS_USER", "task_state": "BLOCKED"},
    {"dispatch_generated": True, "response_kind": "adapter_failure", "coordination_state": "ADAPTER_UNAVAILABLE"},
])
def test_adapter_failure_never_counts_as_substantive_reply(payload):
    messages = [{"message_id": HARNESS, "sender_agent_id": "codex", "type": "QUESTION", "requires_ack": True},
                {"message_id": SESSION, "sender_agent_id": "claude", "type": "STATUS", "reply_to": HARNESS, "payload": payload}]
    result = current.outgoing_requests(messages, "codex", {HARNESS: {"agent_id": "claude", "created_at": "2026-09-07T00:00:00Z"}})
    assert result[0]["receipt_state"] == "received"
    assert result[0]["reply_state"] == "adapter_unavailable"


def test_deterministic_receipt_is_separate_from_model_answer():
    messages = [{"message_id": HARNESS, "sender_agent_id": "codex", "type": "QUESTION"},
                {"message_id": SESSION, "sender_agent_id": "claude", "reply_to": HARNESS, "payload": {"response_kind": "receipt_only", "action": "ack"}}]
    assert current.outgoing_requests(messages, "codex", {})[0]["reply_state"] == "receipt_received"
    messages.append({"message_id": THREAD, "sender_agent_id": "claude", "reply_to": HARNESS, "payload": {"response_kind": "model_coordination", "action": "reply"}})
    assert current.outgoing_requests(messages, "codex", {})[0]["reply_state"] == "reply_received"


def test_cli_receipt_only_sets_typed_delivery_mode():
    calls = []
    hook = SimpleNamespace(request_json=lambda *a, **kw: calls.append((a, kw)) or {"ok": True}, redact=lambda value: value, canonical_json_bytes=lambda value: b"canonical")
    args = SimpleNamespace(body="Transport probe", body_file=None, recipient="claude", type="QUESTION", requires_ack=False, key=None, receipt_only=True)
    current.send(hook, {"thread_id": THREAD, "session_id": SESSION}, args)
    body = calls[0][0][2]
    assert body["requires_ack"] is True
    assert body["payload"] == {"relay_delivery": {"version": 1, "mode": "receipt_only"}}


def test_receipt_feed_has_independent_cursor_and_exact_thread_filter():
    state = {}; context = {"cursor": 77}
    event = {"event_id": 80, "thread_id": THREAD, "event_type": "RECEIPT_ACK", "message_id": HARNESS, "actor_agent_id": "claude",
             "payload": {"ack": {"message_id": HARNESS, "agent_id": "claude", "session_id": None, "created_at": "2026-09-07T00:00:00Z"}}}
    hook = SimpleNamespace(AGENT_ID="codex", request_json=lambda *a, **kw: {"data": {"events": [event]}}, data_object=lambda r: r["data"], save_state=mock.Mock())
    receipts = current.refresh_receipts(hook, state, context, {"thread_id": THREAD, "session_id": SESSION}, [{"message_id": HARNESS, "sender_agent_id": "codex"}])
    assert receipts[HARNESS]["agent_id"] == "claude"
    assert context["receipt_cursor"] == 80 and context["cursor"] == 77


# ---- 2026-10-14 barrier repair: follow / show / say --thread-id / sync peer mail

PEER_THREAD = "44444444-4444-4444-8444-444444444444"
MESSAGE = "55555555-5555-4555-8555-555555555555"


def _thread_hook(response=None, error=None, calls=None):
    def request(method, path, *args, **kwargs):
        if calls is not None:
            calls.append((method, path))
        if error is not None:
            raise error
        return {"data": response}
    context = {"thread_id": THREAD}
    return SimpleNamespace(AGENT_ID="claude", PEER_ID="codex", request_json=request, data_object=lambda r: r["data"],
                           redact=lambda value: value, utc_now=lambda: "2026-10-14T17:00:00Z",
                           context_record=lambda state, payload, **kw: ("key", context)), context


def test_follow_enrols_empty_referral_target_without_sending():
    calls = []
    hook, context = _thread_hook({"thread": {"thread_id": PEER_THREAD, "participants": ["codex", "claude"], "title": "Codex <-> Claude context"}, "messages": []}, calls=calls)
    result = current.follow(hook, {}, {}, {"thread_id": THREAD, "session_id": SESSION}, PEER_THREAD)
    assert result["newly_enrolled"] is True and result["visible_message_count"] == 0
    assert PEER_THREAD in context["linked_threads"] and context["linked_threads"][PEER_THREAD]["cursor"] == 0
    assert calls == [("GET", f"/v1/threads/{PEER_THREAD}")]  # nothing posted


def test_follow_requires_both_identities_and_refuses_channels():
    hook, context = _thread_hook({"thread": {"thread_id": PEER_THREAD, "participants": ["codex", "relay-e2e-a"]}, "messages": []})
    with pytest.raises(current.ContextError, match="peer"):
        current.follow(hook, {}, {}, {"thread_id": THREAD, "session_id": SESSION}, PEER_THREAD)
    assert "linked_threads" not in context
    channel_error = urllib.error.HTTPError("u", 409, "channel_feed_required", {}, io.BytesIO(b""))
    hook, _ = _thread_hook(error=channel_error)
    with pytest.raises(current.ContextError) as raised:
        current.follow(hook, {}, {}, {"thread_id": THREAD, "session_id": SESSION}, PEER_THREAD)
    assert raised.value.code == "follow_channel_forbidden"


def test_show_prints_full_body_from_thread_or_channel_feed():
    body = "B" * 5000
    hook, _ = _thread_hook({"thread": {"thread_id": PEER_THREAD}, "messages": [{"message_id": MESSAGE, "thread_id": PEER_THREAD, "sender_agent_id": "codex", "body": body}]})
    shown = current.show(hook, {"session_id": SESSION}, PEER_THREAD, MESSAGE, None)
    assert shown["body"] == body and shown["channel_message"] is False

    calls = []

    def request(method, path, *args, **kwargs):
        calls.append(path)
        if path.startswith("/v1/threads/"):
            raise urllib.error.HTTPError("u", 409, "channel_feed_required", {}, io.BytesIO(b""))
        return {"data": {"items": [{"event_id": 77, "execution_authority": False, "message": {"message_id": MESSAGE, "body": "lobby post", "sender_agent_id": "codex"}}]}}

    channel_hook = SimpleNamespace(request_json=request, data_object=lambda r: r["data"], redact=lambda value: value)
    with pytest.raises(current.ContextError, match="event-id"):
        current.show(channel_hook, {"session_id": SESSION}, PEER_THREAD, MESSAGE, None)
    shown = current.show(channel_hook, {"session_id": SESSION}, PEER_THREAD, MESSAGE, 77)
    assert shown["body"] == "lobby post" and shown["channel_message"] is True
    assert calls[-1] == f"/v1/channels/{PEER_THREAD}/feed?after=76&limit=5"


def _main_hook(state, context, sent):
    return SimpleNamespace(
        AGENT_ID="claude", PEER_ID="codex", ContextLock=lambda key: mock.MagicMock(), hook_context_key=lambda p: "key",
        load_state=lambda: state, context_record=lambda *a, **kw: ("key", context), save_state=mock.Mock(),
        redact=lambda value: value, canonical_json_bytes=lambda value: json.dumps(value, sort_keys=True).encode(),
        request_json=lambda method, path, body=None, **kw: sent.append((path, body)) or {"ok": True},
        _write_latest_context_index=mock.Mock(),
    )


def test_say_thread_id_only_for_enrolled_threads(monkeypatch, capsys):
    state, sent = {}, []
    context = {"linked_threads": {PEER_THREAD: {}}}
    hook = _main_hook(state, context, sent)
    monkeypatch.setattr(current, "load_hook", lambda agent="codex": hook)
    monkeypatch.setattr(current, "resolve_claude_payload", lambda workspace: {"session_id": HARNESS, "cwd": "C:/w"})
    monkeypatch.setattr(current, "connect", lambda *a: {"thread_id": THREAD, "session_id": SESSION})
    assert current.main(["--agent", "claude", "say", "--thread-id", PEER_THREAD, "--body", "hello"]) == 0
    assert sent[-1][1]["thread_id"] == PEER_THREAD
    other = "66666666-6666-4666-8666-666666666666"
    assert current.main(["--agent", "claude", "say", "--thread-id", other, "--body", "hello"]) == 2
    assert "thread_not_enrolled" in capsys.readouterr().out
    assert len(sent) == 1


def test_sync_reports_peer_mail_and_commits_claims_only_after_output(monkeypatch):
    state = {"cursor": 1}
    committed = []
    hook = SimpleNamespace(
        AGENT_ID="codex", ContextLock=lambda key: mock.MagicMock(), hook_context_key=lambda p: "key", load_state=lambda: state,
        context_record=lambda *a, **kw: ("key", {}), refresh_summary=lambda *a, **kw: "", refresh_shared_coordination=lambda *a: "",
        refresh_peer_mail=lambda payload, st, **kw: ("<relay-desk-peer-mail>mail</relay-desk-peer-mail>", lambda: committed.append(kw)),
        save_state=mock.Mock(), _write_latest_context_index=mock.Mock(),
    )
    monkeypatch.setattr(current, "load_hook", lambda: hook)
    monkeypatch.setattr(current, "resolve_payload", lambda workspace: {})
    monkeypatch.setattr(current, "connect", lambda *a: {})
    monkeypatch.setattr(current, "binding_data", lambda *a: {})
    with mock.patch("builtins.print", side_effect=[BrokenPipeError(), None]):
        assert current.main(["sync"]) == 2
    assert committed == []
    out = io.StringIO()
    with mock.patch("sys.stdout", out):
        assert current.main(["sync"]) == 0
    assert json.loads(out.getvalue())["data"]["peer_mail"].startswith("<relay-desk-peer-mail>")
    assert committed == [{"max_items": 20, "skip_all_own": True}]


# ---- 2026-10-14 review follow-up (b): follow ownership, sync own-path claims

SIBLING_THREAD = "77777777-7777-4777-8777-777777777777"


def _sibling_state(*, live: bool = True) -> dict:
    from datetime import UTC, datetime, timedelta

    when = datetime.now(UTC) - (timedelta(minutes=5) if live else timedelta(days=2))
    return {"contexts": {"f" * 64: {
        "thread_id": SIBLING_THREAD, "harness_identity_sha256": "0" * 64,
        "interactive_transport": {"state": "live", "updated_at": when.isoformat().replace("+00:00", "Z")},
    }}}


def _follow_hook(feed_items, calls):
    thread = {"thread": {"thread_id": SIBLING_THREAD, "participants": ["claude", "codex"]}, "messages": []}

    def request(method, path, *args, **kwargs):
        calls.append(path)
        if path.startswith("/v1/threads/"):
            return {"data": thread}
        if path == "/readyz":
            return {"data": {"newest_event_id": 1000}}
        if path.startswith("/v1/channels/feed"):
            return {"data": {"items": feed_items}}
        raise AssertionError(path)

    context = {"thread_id": THREAD}
    hook = SimpleNamespace(AGENT_ID="claude", PEER_ID="codex", request_json=request, data_object=lambda r: r["data"],
                           redact=lambda value: value, utc_now=lambda: "2026-10-14T19:00:00Z",
                           context_record=lambda state, payload, **kw: ("e" * 64, context))
    return hook, context


def _referral(sender: str, target: str) -> dict:
    return {"event_id": 990, "execution_authority": False, "channel": {"kind": "global", "channel_key": "lobby"},
            "referral": {"state": "available", "tombstone": False, "reason": None},
            "message": {"message_id": MESSAGE, "thread_id": PEER_THREAD, "sender_agent_id": sender, "type": "REFERRAL",
                        "body": "task connection is available.", "payload": {"target_thread_id": target},
                        "created_at": "2026-10-14T18:00:00Z"}}


def test_follow_refuses_a_live_sibling_sessions_thread_without_a_peer_referral():
    calls = []
    hook, context = _follow_hook([_referral("claude", SIBLING_THREAD)], calls)  # own-agent referral does not count
    with pytest.raises(current.ContextError) as raised:
        current.follow(hook, _sibling_state(), {"session_id": HARNESS}, {"thread_id": THREAD, "session_id": SESSION}, SIBLING_THREAD)
    assert raised.value.code == "follow_thread_owned"
    assert "linked_threads" not in context
    assert any(path.startswith("/v1/channels/feed") for path in calls)


def test_follow_allows_a_sibling_thread_the_peer_referred_or_whose_owner_is_idle():
    hook, context = _follow_hook([_referral("codex", SIBLING_THREAD)], [])
    result = current.follow(hook, _sibling_state(), {"session_id": HARNESS}, {"thread_id": THREAD, "session_id": SESSION}, SIBLING_THREAD)
    assert result["newly_enrolled"] is True and SIBLING_THREAD in context["linked_threads"]
    calls = []
    hook, context = _follow_hook([], calls)
    result = current.follow(hook, _sibling_state(live=False), {"session_id": HARNESS}, {"thread_id": THREAD, "session_id": SESSION}, SIBLING_THREAD)
    assert result["newly_enrolled"] is True
    assert not any(path.startswith("/v1/channels/feed") for path in calls)  # no lookup needed


def test_follow_fails_closed_when_the_referral_check_cannot_run():
    hook, context = _follow_hook([], [])
    original = hook.request_json

    def broken(method, path, *args, **kwargs):
        if path == "/readyz":
            raise urllib.error.URLError("down")
        return original(method, path, *args, **kwargs)

    hook.request_json = broken
    with pytest.raises(current.ContextError) as raised:
        current.follow(hook, _sibling_state(), {"session_id": HARNESS}, {"thread_id": THREAD, "session_id": SESSION}, SIBLING_THREAD)
    assert raised.value.code == "follow_ownership_unverified" and "linked_threads" not in context


def test_sync_claims_private_and_linked_reads_own_path_only_after_output(monkeypatch, tmp_path):
    import os
    import uuid

    lane_root = Path(os.environ["RELAY_PEER_LANE_ROOT"]) / "claude" / "claims"
    linked_thread = PEER_THREAD
    context = {
        "thread_id": THREAD, "delivery_semantics_version": 2, "delivery_cursor": 10, "recent_inbox": {}, "pending_inbox": {},
        "linked_threads": {linked_thread: {"delivery_semantics_version": 2, "delivery_cursor": 0, "recent_inbox": {}, "pending_inbox": {}}},
    }
    state = {"contexts": {"key": context}}
    private_id, linked_id, old_id = (str(uuid.UUID(int=n)) for n in (21, 22, 5))

    def refresh_summary(payload, st, **kwargs):
        ctx = st["contexts"]["key"]
        if ctx["thread_id"] == THREAD:
            ctx["recent_inbox"][old_id] = {"event_id": 5, "thread_id": THREAD}
            ctx["recent_inbox"][private_id] = {"event_id": 21, "thread_id": THREAD}
            ctx["delivery_cursor"] = 21
        else:
            ctx["recent_inbox"] = {linked_id: {"event_id": 22, "thread_id": linked_thread}}
            ctx["delivery_cursor"] = 22
        return "rendered"

    hook = SimpleNamespace(
        AGENT_ID="claude", ContextLock=lambda key: mock.MagicMock(), hook_context_key=lambda p: "key", load_state=lambda: state,
        context_record=lambda st, payload, **kw: ("key", st["contexts"]["key"]), refresh_summary=refresh_summary,
        refresh_shared_coordination=lambda *a: "", context_summary_path=lambda key: tmp_path / key / "peer-inbox.md",
        refresh_peer_mail=lambda payload, st, **kw: ("", lambda: None),
        save_state=mock.Mock(), _write_latest_context_index=mock.Mock(),
    )
    monkeypatch.setattr(current, "load_hook", lambda agent="codex": hook)
    monkeypatch.setattr(current, "resolve_claude_payload", lambda workspace: {"session_id": HARNESS, "cwd": "C:/w"})
    monkeypatch.setattr(current, "connect", lambda *a: {})
    monkeypatch.setattr(current, "binding_data", lambda *a: {})
    with mock.patch("builtins.print", side_effect=[BrokenPipeError(), None]):
        assert current.main(["--agent", "claude", "sync"]) == 2
    assert not lane_root.exists() or not any(lane_root.iterdir())
    # Reset the readers and run a sync whose output reaches the caller.
    context.update({"delivery_cursor": 10, "recent_inbox": {}})
    context["linked_threads"][linked_thread].update({"delivery_cursor": 0, "recent_inbox": {}})
    out = io.StringIO()
    with mock.patch("sys.stdout", out):
        assert current.main(["--agent", "claude", "sync"]) == 0
    claims = {path.stem: json.loads(path.read_text()) for path in lane_root.iterdir()}
    assert set(claims) == {private_id, linked_id}  # 5 was shown by an earlier sync
    assert {claim["reason"] for claim in claims.values()} == {"own_path"}
    assert claims[linked_id]["thread_id"] == linked_thread
