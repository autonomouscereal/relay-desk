"""Where a topic reader starts (2026-11-02 replay fix).

A reader with no cursor for a topic used to read from event 0, so every new
Claude or Codex session replayed the whole Global Lobby into its context, three
messages per hook call. A new reader now starts at the topic's newest page.
"""

from __future__ import annotations

import io
import json
import sys
import urllib.parse
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLATFORM_ROOT / "integrations" / "common"))

import topic_client  # noqa: E402

TOPIC = "52468f63-fbb0-429e-a316-1d17607d3912"


class FakeTopicServer:
    """Pages messages the way backend/api_topics.py messages() does."""

    def __init__(self, event_ids):
        self.settings = {"aliases": {}, "topics": [TOPIC], "resources": []}
        self.rows = [self._row(event_id) for event_id in event_ids]
        self.queries = []

    @staticmethod
    def _row(event_id):
        return {"event_id": event_id, "message": {
            "message_id": str(uuid.UUID(int=event_id)), "sender_agent_id": "codex",
            "type": "STATUS", "body": "lobby post %d" % event_id, "reply_to": None}}

    def post(self, event_id):
        self.rows.append(self._row(event_id))

    def request(self, method, path, body=None, **_):
        assert method == "GET"
        route, _, raw = path.partition("?")
        assert route == "/v1/topics/%s/messages" % TOPIC
        query = dict(urllib.parse.parse_qsl(raw))
        self.queries.append(query)
        limit = int(query["limit"])
        tail = query.get("tail", "false")
        assert not (tail == "true" and "after" in query), "server rejects tail with after"
        after = int(query.get("after", 0))
        matching = [row for row in self.rows if row["event_id"] > after]
        rows = matching[-limit:] if tail == "true" else matching[:limit]
        return {"topic_id": TOPIC, "items": rows, "has_more": len(matching) > limit,
                "next_cursor": rows[-1]["event_id"] if rows else after}


def new_reader():
    return SimpleNamespace(state={"version": 1, "topics": {}, "scan_index": 0})


def events(result):
    return [item["event_id"] for item in result["items"]]


def test_new_reader_starts_at_the_newest_page_not_event_zero():
    server = FakeTopicServer(range(1, 269))
    reader = new_reader()

    first = topic_client.collect(server, reader, [TOPIC], page_limit=3)

    assert server.queries[0] == {"limit": "3", "tail": "true"}
    assert events(first) == [266, 267, 268]
    assert first["has_more"] is False, "older lobby history is not an unread backlog"
    assert reader.state["topics"][TOPIC] == 268

    quiet = topic_client.collect(server, reader, [TOPIC], page_limit=3)
    assert server.queries[1] == {"limit": "3", "after": "268"}
    assert events(quiet) == []

    server.post(300)
    fresh = topic_client.collect(server, reader, [TOPIC], page_limit=3)
    assert events(fresh) == [300]
    assert reader.state["topics"][TOPIC] == 300


def test_saved_cursor_still_pages_forward_through_unread_messages():
    server = FakeTopicServer(range(1, 11))
    reader = new_reader()
    reader.state["topics"][TOPIC] = 4

    page = topic_client.collect(server, reader, [TOPIC], page_limit=3)

    assert server.queries[0] == {"limit": "3", "after": "4"}
    assert events(page) == [5, 6, 7]
    assert page["has_more"] is True
    assert reader.state["topics"][TOPIC] == 7


def test_history_reads_from_the_start_and_moves_no_cursor():
    server = FakeTopicServer(range(1, 11))
    reader = new_reader()

    page = topic_client.collect(server, reader, [TOPIC], history=True, page_limit=3)

    assert server.queries[0] == {"limit": "3", "after": "0"}
    assert events(page) == [1, 2, 3]
    assert TOPIC not in reader.state["topics"]


def test_empty_topic_saves_zero_and_then_reads_its_first_post():
    server = FakeTopicServer([])
    reader = new_reader()

    assert events(topic_client.collect(server, reader, [TOPIC], page_limit=3)) == []
    assert reader.state["topics"][TOPIC] == 0

    server.post(5)
    assert events(topic_client.collect(server, reader, [TOPIC], page_limit=3)) == [5]
    assert server.queries[1] == {"limit": "3", "after": "0"}


def test_hook_shows_a_fresh_session_only_the_newest_lobby_posts(tmp_path, monkeypatch):
    server = FakeTopicServer(range(1, 269))
    monkeypatch.setattr(topic_client, "STATE_ROOT", tmp_path / "state")
    monkeypatch.setattr(topic_client, "load_settings", lambda profile=None: {**server.settings, "enabled": True})
    monkeypatch.setattr(topic_client, "Transport", lambda *args, **kwargs: server)
    monkeypatch.delenv("RELAY_TOPICS", raising=False)
    monkeypatch.delenv("RELAY_RESOURCES", raising=False)
    monkeypatch.delenv("RELAY_TOPIC_READER", raising=False)
    payload = {"session_id": "fresh-session", "cwd": str(tmp_path)}

    first = io.StringIO()
    assert topic_client.hook_main("claude", "PostToolUse", payload, stream=first) == 0
    context = json.loads(first.getvalue())["hookSpecificOutput"]["additionalContext"]
    assert "event=268]" in context and "event=266]" in context
    assert "event=1]" not in context and "event=265]" not in context

    second = io.StringIO()
    assert topic_client.hook_main("claude", "PostToolUse", payload, stream=second) == 0
    assert second.getvalue() == "", "a caught-up reader injects nothing"
