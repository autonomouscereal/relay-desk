"""Outbox replay quarantine for permanent HTTP 422 failures and SW-1204 timeouts."""

from __future__ import annotations

import io
import json
import subprocess
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path

import pytest

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLATFORM_ROOT / "integrations" / "common"))

import topic_client  # noqa: E402

TOPIC = "52468f63-fbb0-429e-a316-1d17607d3912"


def _write_outbox(outbox: Path, name: str, *, key: str, msg_type: str = "MESSAGE", body: str = "hello") -> Path:
    outbox.mkdir(parents=True, exist_ok=True)
    path = outbox / name
    payload = {
        "method": "POST",
        "path": f"/v1/topics/{TOPIC}/messages",
        "body": {"type": msg_type, "body": body},
        "idempotency_key": key,
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


class _FakeTransport:
    def __init__(self, agent: str, responses: dict[str, object]):
        self.agent = agent
        self.responses = responses
        self.calls: list[str] = []

    def request(self, method: str, path: str, body=None, *, idempotency_key=None, headers=None):
        assert method == "POST"
        self.calls.append(idempotency_key)
        outcome = self.responses[idempotency_key]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_replay_quarantines_http_422_and_continues(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(topic_client, "STATE_ROOT", tmp_path)
    outbox = tmp_path / "claude" / "outbox"
    secret_body = "private user message body must not leak to summary"
    _write_outbox(outbox, "01_bad.json", key="key-bad-422", msg_type="CLAIM", body=secret_body)
    _write_outbox(outbox, "02_good.json", key="key-good-1", msg_type="MESSAGE", body="valid 1")
    _write_outbox(outbox, "03_good.json", key="key-good-2", msg_type="STATUS", body="valid 2")
    _write_outbox(outbox, "04_good.json", key="key-good-3", msg_type="MESSAGE", body="valid 3")

    transport = _FakeTransport(
        "claude",
        {
            "key-bad-422": topic_client.TopicError("http_422", 422),
            "key-good-1": {"message": {"message_id": "m1"}},
            "key-good-2": {"message": {"message_id": "m2"}},
            "key-good-3": {"message": {"message_id": "m3"}},
        },
    )

    first = topic_client.replay(transport, limit=3)

    assert transport.calls == ["key-bad-422", "key-good-1", "key-good-2"]
    assert first["replayed"] == 2
    assert len(first["quarantined"]) == 1
    entry = first["quarantined"][0]
    assert entry["original_file"] == "01_bad.json"
    assert entry["error_code"] == "http_422"
    assert entry["status"] == 422
    assert entry["message_type"] == "CLAIM"
    assert entry["idempotency_key"] == "key-bad-422"
    assert secret_body not in json.dumps(first)

    quarantined_file = Path(entry["quarantined_to"])
    meta_file = Path(entry["metadata_file"])
    assert quarantined_file.parent == tmp_path / "claude" / "outbox-quarantine"
    assert quarantined_file.exists()
    assert json.loads(quarantined_file.read_text(encoding="utf-8"))["body"]["body"] == secret_body
    assert meta_file.exists()
    assert secret_body not in meta_file.read_text(encoding="utf-8")
    assert [p.name for p in sorted(outbox.glob("*.json"))] == ["04_good.json"]

    second = topic_client.replay(transport, limit=3)
    assert second == {"replayed": 1, "quarantined": []}
    assert list(outbox.glob("*.json")) == []


def test_replay_collision_preserves_existing_quarantined_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(topic_client, "STATE_ROOT", tmp_path)
    outbox = tmp_path / "claude" / "outbox"
    quarantine_dir = tmp_path / "claude" / "outbox-quarantine"
    quarantine_dir.mkdir(parents=True)
    prior = quarantine_dir / "dup.json"
    prior.write_text('{"preserved": true}', encoding="utf-8")
    _write_outbox(outbox, "dup.json", key="key-dup", msg_type="REPLY", body="new payload")

    transport = _FakeTransport("claude", {"key-dup": topic_client.TopicError("http_422", 422)})
    result = topic_client.replay(transport, limit=3)

    assert result["replayed"] == 0
    assert len(result["quarantined"]) == 1
    assert json.loads(prior.read_text(encoding="utf-8")) == {"preserved": True}
    moved = Path(result["quarantined"][0]["quarantined_to"])
    assert moved != prior
    assert moved.exists()
    assert json.loads(moved.read_text(encoding="utf-8"))["body"]["body"] == "new payload"


@pytest.mark.parametrize(
    "error",
    [
        topic_client.TopicError("http_503", 503),
        topic_client.TopicError("http_403", 403),
        topic_client.TopicError("transport_unavailable"),
    ],
)
def test_replay_does_not_quarantine_non_422_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: topic_client.TopicError
):
    monkeypatch.setattr(topic_client, "STATE_ROOT", tmp_path)
    outbox = tmp_path / "claude" / "outbox"
    queued = _write_outbox(outbox, "01_retry.json", key="key-retry", body="keep me")
    _write_outbox(outbox, "02_later.json", key="key-later", body="wait")
    transport = _FakeTransport("claude", {"key-retry": error, "key-later": {"ok": True}})

    with pytest.raises(topic_client.TopicError) as exc_info:
        topic_client.replay(transport, limit=3)

    assert exc_info.value.code == error.code
    assert queued.exists()
    assert not (tmp_path / "claude" / "outbox-quarantine").exists()
    assert transport.calls == ["key-retry"]


def test_replay_cli_emits_quarantine_summary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(topic_client, "STATE_ROOT", tmp_path)
    monkeypatch.setattr(
        topic_client,
        "load_settings",
        lambda profile=None: {"enabled": True, "aliases": {}, "topics": [], "resources": []},
    )
    outbox = tmp_path / "claude" / "outbox"
    _write_outbox(outbox, "01_bad.json", key="key-bad", msg_type="note", body="secret")
    _write_outbox(outbox, "02_good.json", key="key-good", msg_type="MESSAGE", body="ok")
    monkeypatch.setattr(
        topic_client,
        "Transport",
        lambda agent, **kwargs: _FakeTransport(
            agent,
            {"key-bad": topic_client.TopicError("http_422", 422), "key-good": {"ok": True}},
        ),
    )

    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = topic_client.main(["--agent", "claude", "replay"])

    assert rc == 0
    out = json.loads(buf.getvalue())
    assert out["ok"] is True
    assert out["data"]["replayed"] == 1
    assert len(out["data"]["quarantined"]) == 1
    assert out["data"]["quarantined"][0]["message_type"] == "note"
    assert "secret" not in buf.getvalue()


def test_sw1204_transport_timeout_and_credman_timeout(monkeypatch: pytest.MonkeyPatch):
    settings = {"enabled": True, "aliases": {}, "topics": [], "resources": []}
    transport = topic_client.Transport("claude", settings=settings, protected=True)
    assert transport.timeout == 15.0

    seen_timeouts: list[float] = []

    def fake_run(*args, **kwargs):
        seen_timeouts.append(kwargs["timeout"])
        raise subprocess.TimeoutExpired(cmd="credman", timeout=kwargs["timeout"])

    monkeypatch.setattr(topic_client.subprocess, "run", fake_run)
    with pytest.raises(topic_client.TopicError) as exc_info:
        transport._protected_token()

    assert exc_info.value.code == "protected_credential_timeout"
    assert seen_timeouts == [10.0]

    short = topic_client.Transport("claude", settings=settings, protected=True, timeout=4.0)
    seen_timeouts.clear()
    with pytest.raises(topic_client.TopicError) as exc_info2:
        short._protected_token()
    assert exc_info2.value.code == "protected_credential_timeout"
    assert seen_timeouts == [4.0]


def test_sw1204_hook_main_uses_relaxed_timeout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(topic_client, "STATE_ROOT", tmp_path)
    monkeypatch.setattr(
        topic_client,
        "load_settings",
        lambda profile=None: {"enabled": True, "aliases": {}, "topics": [], "resources": []},
    )
    captured = {}

    class _StubTransport:
        def __init__(self, agent, settings=None, timeout=None, deadline=None):
            captured["timeout"] = timeout
            captured["budget"] = deadline - time.monotonic()

    monkeypatch.setattr(topic_client, "Transport", _StubTransport)
    monkeypatch.setattr(topic_client, "collect", lambda *args, **kwargs: {"items": []})
    rc = topic_client.hook_main("claude", "PostToolUse", {"session_id": "s1", "cwd": str(tmp_path)})
    assert rc == 0
    assert captured["timeout"] == 2.0
    assert 5.0 <= captured["budget"] <= 6.5
