#!/usr/bin/env python3
"""v2 isolation tests for the Claude relay hook (incident 2026-08-04 repair).

Covers the four cases requested in the incident review (event 2147):
  1. two-session isolation (per-binding threads, foreign-thread rejection,
     independent cursors)
  2. state-lock timeout fails the mutation closed
  3. missing harness binding refuses automatic publish/consume
  4. repeated SessionEnd is lookup-only and never creates sessions/threads

Run:  python test_relay_hook_v2.py   (uses an isolated temp state dir)
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

_STATE_DIR = tempfile.mkdtemp(prefix="relay-hook-v2-test-")
os.environ["RELAY_DESK_CLAUDE_STATE_DIR"] = _STATE_DIR
os.environ["RELAY_DESK_HOOK_LOG"] = "1"
# The shared peer-mail lane and ownership scan must never touch live state.
os.environ["RELAY_PEER_LANE_ROOT"] = os.path.join(_STATE_DIR, "peer-lane")
os.environ["RELAY_CURRENT_STATE_ROOT"] = os.path.join(_STATE_DIR, "current")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import relay_client  # noqa: E402
import relay_hook  # noqa: E402


class FakeClient:
    """Deterministic stand-in for RelayClient. Records every request."""

    def __init__(self, inbox_rows: list[dict] | None = None, filter_server_side: bool = True):
        self.online = True
        self.degraded_reason = ""
        self.timeout = 1.0
        self.calls: list[tuple[str, str]] = []
        self.inbox_rows = inbox_rows or []
        self.filter_server_side = filter_server_side
        self._threads: dict[str, str] = {}
        self.thread_messages: dict[str, list[dict]] = {}
        # None = /readyz without a baseline, so lane/channel readers stay off
        # unless a test opts in (the pre-2026-10-14 tests never configured them).
        self.newest: int | None = None
        self.feeds: dict[str, list[dict]] = {}
        self.feed_error = False

    def request(self, method: str, path: str, payload=None, **_kwargs):
        self.calls.append((method, path))
        if method == "POST" and path == "/v1/threads":
            metadata = payload.get("metadata") or {}
            key = metadata.get("context_binding_sha256") or metadata.get("purpose") or "anon"
            thread_id = self._threads.setdefault(key, str(uuid.uuid4()))
            return {"ok": True, "data": {"thread": {"thread_id": thread_id}}}
        if method == "GET" and path.startswith("/v1/inbox"):
            rows = self.inbox_rows
            if "after=" in path:
                after = int(path.split("after=")[1].split("&")[0])
                rows = [r for r in rows if int(r.get("event_id", 0)) > after]
            if self.filter_server_side and "thread_id=" in path:
                wanted = path.split("thread_id=")[1].split("&")[0]
                rows = [r for r in rows if r.get("thread_id") == wanted]
            return {"ok": True, "data": {"messages": rows}}
        if method == "GET" and path == "/readyz":
            if self.newest is None:
                return {"ok": True, "data": {}}
            return {"ok": True, "data": {"newest_event_id": self.newest}}
        if method == "GET" and path.startswith("/v1/channels/feed"):
            if self.feed_error:
                raise relay_client.RelayError("feed down", code="unreachable")
            kind = path.split("kind=")[1].split("&")[0]
            after = int(path.split("after=")[1].split("&")[0])
            items = [i for i in self.feeds.get(kind, []) if i["event_id"] > after]
            return {"ok": True, "data": {"items": items}}
        if method == "GET" and path.startswith("/v1/threads/"):
            thread_id = path.split("/v1/threads/")[1].split("?")[0]
            return {"ok": True, "data": {"messages": self.thread_messages.get(thread_id, [])}}
        if method == "GET" and path.startswith("/v1/threads"):
            return {"ok": True, "data": {"threads": []}}
        if method == "POST" and path == "/v1/messages":
            return {"ok": True, "data": {}, "event_id": 1}
        return {"ok": True, "data": {}}


def _reset_state() -> None:
    try:
        relay_client.STATE_PATH.unlink()
    except OSError:
        pass


def _row(event_id: int, thread_id: str, body: str = "x") -> dict:
    return {
        "event_id": event_id,
        "message_id": str(uuid.uuid4()),
        "sender_agent_id": "codex",
        "thread_id": thread_id,
        "type": "MESSAGE",
        "body": body,
        "requires_ack": False,
        "payload": {},
        "created_at": "2026-08-04T00:00:00Z",
        "priority": "normal",
    }


class TwoSessionIsolation(unittest.TestCase):
    def test_bindings_get_distinct_threads_and_cursors(self):
        _reset_state()
        client = FakeClient()
        binding_a = relay_client.harness_binding("session-A")
        binding_b = relay_client.harness_binding("session-B")
        thread_a = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding_a)
        thread_b = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding_b)
        self.assertNotEqual(thread_a, thread_b)
        # Same binding is idempotent and served from cache (no second POST).
        posts_before = sum(1 for m, p in client.calls if m == "POST" and p == "/v1/threads")
        again = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding_a)
        posts_after = sum(1 for m, p in client.calls if m == "POST" and p == "/v1/threads")
        self.assertEqual(again, thread_a)
        self.assertEqual(posts_before, posts_after)

        # Server returns MIXED traffic (filter off): local rejection must drop
        # the foreign thread's items for each session.
        client.inbox_rows = [_row(10, thread_a, "for A"), _row(11, thread_b, "for B")]
        client.filter_server_side = False
        items_a, live_a, _ = relay_hook.fetch_unread(client, binding_a)
        items_b, live_b, _ = relay_hook.fetch_unread(client, binding_b)
        self.assertTrue(live_a and live_b)
        self.assertEqual([i["body"] for i in items_a], ["for A"])
        self.assertEqual([i["body"] for i in items_b], ["for B"])

        # Cursor advance in A must not move B.
        relay_hook.advance_cursor(10, True, items_a, binding_a)
        state = relay_client.load_state()
        self.assertEqual(state["session_cursors"][binding_a]["cursor"], 10)
        self.assertNotIn(binding_b, state.get("session_cursors", {}))


class LockTimeoutFailsClosed(unittest.TestCase):
    def test_mutation_dropped_when_lock_held(self):
        _reset_state()
        relay_client.update_state(lambda s: s.__setitem__("sentinel", "before"))
        lock_path = relay_client.STATE_DIR / "state.lock"
        holder = lock_path.open("a+b")
        try:
            if holder.seek(0, 2) == 0:
                holder.write(b"\0")
                holder.flush()
            holder.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(holder.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = relay_client.update_state(
                lambda s: s.__setitem__("sentinel", "MUST_NOT_APPEAR")
            )
            self.assertEqual(result.get("sentinel"), "before")
            on_disk = json.loads(relay_client.STATE_PATH.read_text(encoding="utf-8"))
            self.assertEqual(on_disk.get("sentinel"), "before")
        finally:
            if os.name == "nt":
                import msvcrt

                holder.seek(0)
                try:
                    msvcrt.locking(holder.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            holder.close()


class MissingBindingRefuses(unittest.TestCase):
    def test_refresh_and_publish_refuse_without_identity(self):
        _reset_state()
        client = FakeClient(inbox_rows=[_row(20, str(uuid.uuid4()))])
        summary, count, _live = relay_hook.refresh(client, "")
        self.assertEqual(count, 0)
        self.assertEqual(client.calls, [])  # no fetch happened at all
        self.assertIn("No unread peer coordination messages", summary)

        result = relay_hook.publish_coordination_request(client, "work with codex on x", {})
        self.assertEqual(result.get("status"), "skipped_no_binding")
        self.assertEqual(client.calls, [])

        self.assertEqual(relay_hook._binding_of({}), "")

    def test_ensure_hook_thread_requires_binding(self):
        client = FakeClient()
        with self.assertRaises(relay_client.RelayError):
            relay_client.ensure_hook_thread(client, {}, "")


class SessionEndLookupOnly(unittest.TestCase):
    def test_repeated_session_end_never_creates(self):
        _reset_state()
        client = FakeClient()
        payload = {"session_id": "teardown-only-session"}
        for _ in range(3):
            relay_hook.handle_session_end(client, payload)
        creating = [
            (m, p)
            for m, p in client.calls
            if (m == "POST" and (p == "/v1/threads" or "/sessions" in p and not p.endswith("/end")))
        ]
        self.assertEqual(creating, [])
        # And with no cached session there is nothing to end either.
        ends = [(m, p) for m, p in client.calls if p.endswith("/end")]
        self.assertEqual(ends, [])

    def test_session_end_without_identity_is_noop(self):
        _reset_state()
        client = FakeClient()
        relay_hook.handle_session_end(client, {})
        self.assertEqual(client.calls, [])


class WindowIntentIsolation(unittest.TestCase):
    def _intent(self, turn: str) -> dict:
        return {
            "detected_at": "2026-08-04T00:00:00Z",
            "task_id": str(uuid.uuid4()),
            "state": "attested",
            "turn_id_sha256": relay_hook.turn_binding_sha256({"turn_id": turn}),
            "tool_classes": ["filesystem"],
            "window_id": str(uuid.uuid4()),
        }

    def test_a_intent_cannot_scope_b_and_b_end_cannot_clear_a(self):
        _reset_state()
        binding_a = relay_client.harness_binding("win-A")
        payload_a = {"session_id": "win-A", "turn_id": "turn-1"}
        payload_b = {"session_id": "win-B", "turn_id": "turn-1"}
        relay_hook._record_window_state(binding_a, self._intent("turn-1"))

        state = relay_client.load_state()
        # A sees its own intent for the exact turn; B (same turn id, other
        # binding) must see nothing.
        self.assertIsNotNone(relay_hook.scoped_window_intent(state, payload_a))
        self.assertIsNone(relay_hook.scoped_window_intent(state, payload_b))
        # The legacy global slot must not exist.
        self.assertNotIn("tool_window_intent", state)

        # Ending B clears only B; A's intent survives.
        client = FakeClient()
        relay_hook.handle_session_end(client, {"session_id": "win-B"})
        state = relay_client.load_state()
        self.assertIsNotNone(relay_hook.scoped_window_intent(state, payload_a))
        # Ending A clears A.
        relay_hook.handle_session_end(client, {"session_id": "win-A"})
        state = relay_client.load_state()
        self.assertIsNone(relay_hook.scoped_window_intent(state, payload_a))


class ForeignRowStarvation(unittest.TestCase):
    def test_page_of_foreign_rows_still_advances_cursor(self):
        _reset_state()
        client = FakeClient()
        binding = relay_client.harness_binding("starve-A")
        thread_mine = relay_client.ensure_hook_thread(
            client, relay_client.load_state(), binding
        )
        thread_other = str(uuid.uuid4())
        # Old backend: ignores thread_id filter and returns 100 foreign rows.
        client.filter_server_side = False
        client.inbox_rows = [_row(1000 + i, thread_other) for i in range(100)]
        _summary, count, _live = relay_hook.refresh(client, binding)
        self.assertEqual(count, 0)
        state = relay_client.load_state()
        self.assertEqual(state["session_cursors"][binding]["cursor"], 1099)

        # Next page holds the context's real message; it must now be reachable
        # and surfaced, and the cursor advances past it.
        client.inbox_rows = [_row(1100, thread_mine, "finally mine")]
        summary, count, _live = relay_hook.refresh(client, binding)
        self.assertEqual(count, 1)
        self.assertIn("finally mine", summary)
        state = relay_client.load_state()
        self.assertEqual(state["session_cursors"][binding]["cursor"], 1100)

    def test_unsurfaced_matching_rows_block_advance_past_them(self):
        _reset_state()
        client = FakeClient()
        binding = relay_client.harness_binding("starve-B")
        thread_mine = relay_client.ensure_hook_thread(
            client, relay_client.load_state(), binding
        )
        thread_other = str(uuid.uuid4())
        client.filter_server_side = False
        # 12 matching rows (only 8 surface) interleaved with trailing foreign
        # rows: the cursor must stop at the last surfaced matching row and
        # NOT consume the 4 unsurfaced matching ones, even though foreign
        # rows continue beyond them.
        rows = [_row(2000 + i, thread_mine, f"mine {i}") for i in range(12)]
        rows += [_row(2100 + i, thread_other) for i in range(5)]
        client.inbox_rows = rows
        _summary, count, _live = relay_hook.refresh(client, binding)
        self.assertEqual(count, 12)
        state = relay_client.load_state()
        self.assertEqual(
            state["session_cursors"][binding]["cursor"], 2007  # 8th matching row
        )


class DurablePublicationQueue(unittest.TestCase):
    def test_enqueue_under_held_lock_reports_failure(self):
        _reset_state()
        lock_path = relay_client.STATE_DIR / "state.lock"
        holder = lock_path.open("a+b")
        try:
            if holder.seek(0, 2) == 0:
                holder.write(b"\0")
                holder.flush()
            holder.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(holder.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            ok = relay_hook._enqueue_pending_publication(
                idempotency_key="claude-hook:testlockfail0001",
                harness_session="q-sess",
                body="b",
                message_payload={},
            )
            self.assertFalse(ok)  # dropped mutation must NOT claim durability
        finally:
            if os.name == "nt":
                import msvcrt

                holder.seek(0)
                try:
                    msvcrt.locking(holder.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            holder.close()

    def test_retry_delivers_with_same_key_and_clears_queue(self):
        _reset_state()
        ok = relay_hook._enqueue_pending_publication(
            idempotency_key="claude-hook:testretry00000001",
            harness_session="q-sess-2",
            body="queued body",
            message_payload={"coordination_requested": True},
        )
        self.assertTrue(ok)
        client = FakeClient()
        relay_hook.retry_pending_publications(client)
        posts = [
            (m, p) for m, p in client.calls if m == "POST" and p == "/v1/messages"
        ]
        self.assertEqual(len(posts), 1)
        state = relay_client.load_state()
        self.assertEqual(state.get("pending_publications"), [])
        self.assertIn("claude-hook:testretry00000001", state.get("published_requests", []))


class GlobalCommons(unittest.TestCase):
    def test_commons_thread_converges_to_one(self):
        _reset_state()
        client = FakeClient()
        first = relay_client.ensure_commons_thread(client)
        second = relay_client.ensure_commons_thread(client)
        self.assertEqual(first, second)
        posts = [(m, p) for m, p in client.calls if m == "POST" and p == "/v1/threads"]
        self.assertEqual(len(posts), 1)  # second resolve served from cache

    @staticmethod
    def _commons_row(created_at: str, body: str, sender_session: str = "") -> dict:
        return {
            "message_id": str(uuid.uuid4()),
            "sender_agent_id": "codex",
            "sender_session_id": sender_session or str(uuid.uuid4()),
            "type": "MESSAGE",
            "body": body,
            "requires_ack": False,
            "payload": {},
            "priority": "normal",
            "created_at": created_at,
        }

    def test_commons_surfaces_with_per_binding_cursor_isolation(self):
        _reset_state()
        client = FakeClient()
        commons_id = relay_client.ensure_commons_thread(client)
        binding_a = relay_client.harness_binding("commons-A")
        binding_b = relay_client.harness_binding("commons-B")
        recent = relay_client.utc_now()  # inside every fresh 24h anchor window
        client.thread_messages[commons_id] = [
            self._commons_row(recent, "pointer: review thread X")
        ]
        items_a, got_id = relay_hook.fetch_commons_unread(client, binding_a)
        self.assertEqual(got_id, commons_id)
        self.assertEqual([i["body"] for i in items_a], ["pointer: review thread X"])
        # A advances its commons cursor; B still sees the message.
        relay_hook.advance_commons_cursor(binding_a, recent)
        items_a2, _ = relay_hook.fetch_commons_unread(client, binding_a)
        items_b, _ = relay_hook.fetch_commons_unread(client, binding_b)
        self.assertEqual(items_a2, [])
        self.assertEqual(len(items_b), 1)

    def test_commons_thread_read_shows_all_senders_but_not_own_session(self):
        _reset_state()
        client = FakeClient()
        commons_id = relay_client.ensure_commons_thread(client)
        binding = relay_client.harness_binding("commons-D")
        # Simulate this binding's bound relay session.
        own = str(uuid.uuid4())
        relay_client.update_state(
            lambda s: s.__setitem__(
                "interactive_sessions", {binding: {"relay_session_id": own}}
            )
        )
        recent = relay_client.utc_now()
        client.thread_messages[commons_id] = [
            self._commons_row(recent, "from another claude session", sender_session=str(uuid.uuid4())),
            self._commons_row(recent, "my own echo", sender_session=own),
        ]
        items, _ = relay_hook.fetch_commons_unread(client, binding)
        self.assertEqual([i["body"] for i in items], ["from another claude session"])

    def test_commons_items_never_leak_into_context_surfacing(self):
        _reset_state()
        client = FakeClient()
        commons_id = relay_client.ensure_commons_thread(client)
        binding = relay_client.harness_binding("commons-C")
        context_thread = relay_client.ensure_hook_thread(
            client, relay_client.load_state(), binding
        )
        client.filter_server_side = False
        client.inbox_rows = [
            _row(9300, commons_id, "commons chatter"),
            _row(9301, context_thread, "context message"),
        ]
        items, _live, _meta = relay_hook.fetch_unread(client, binding)
        self.assertEqual([i["body"] for i in items], ["context message"])

    def test_commons_render_section_present(self):
        summary = relay_hook.render_summary(
            [],
            True,
            "",
            {},
            [
                {
                    "event_id": 9400,
                    "sender": "codex",
                    "type": "MESSAGE",
                    "body": "review needed in thread bead00a7",
                }
            ],
        )
        self.assertIn("GLOBAL COMMONS", summary)
        self.assertIn("review needed in thread bead00a7", summary)
        self.assertIn("[commons] MESSAGE · from codex · event 9400", summary)


def _addressed(event_id: int, thread_id: str, body: str, *, sender: str = "codex", recipients=("claude",)) -> dict:
    row = _row(event_id, thread_id, body)
    row.update(
        {
            "sender_agent_id": sender,
            "sender_session_id": "d02d26da-0000-4000-8000-000000000000",
            "recipients": list(recipients),
            "type": "STATUS",
            "created_at": relay_client.utc_now(),
        }
    )
    return row


def _feed(event_id: int, *, kind: str = "global", sender: str = "codex", message_type: str = "STATUS", body: str = "awareness", target: str | None = None) -> dict:
    item = {
        "event_id": event_id,
        "execution_authority": False,
        "channel": {"kind": kind, "channel_key": "lobby" if kind == "global" else "chimera-omni", "title": "Relay"},
        "message": {
            "message_id": str(uuid.uuid4()),
            "thread_id": "52468f63-fbb0-429e-a316-1d17607d3912",
            "sender_agent_id": sender,
            "sender_session_id": str(uuid.uuid4()),
            "type": message_type,
            "body": body,
            "payload": {"target_thread_id": target} if target else {},
            "created_at": relay_client.utc_now(),
        },
    }
    if message_type == "REFERRAL":
        item["referral"] = {"state": "available", "tombstone": False, "reason": None}
    return item


def _wipe_lane() -> None:
    import shutil

    shutil.rmtree(os.environ["RELAY_PEER_LANE_ROOT"], ignore_errors=True)


def _prompt(client: FakeClient, harness: str, prompt: str = "carry on") -> str:
    import contextlib
    import io

    payload = {"session_id": harness, "prompt": prompt, "prompt_id": str(uuid.uuid4())}
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        relay_hook.handle_user_prompt(client, payload)
    raw = out.getvalue()
    if not raw:
        return ""
    return json.loads(raw)["hookSpecificOutput"]["additionalContext"]


class PeerMailLane(unittest.TestCase):
    """2026-10-14: Codex mail to Claude in Codex's OWN context thread (64abe991
    pattern) only ever reached the unattended dispatcher."""

    def setUp(self):
        _reset_state()
        _wipe_lane()

    def test_peer_status_in_foreign_codex_thread_surfaces_once_across_sessions(self):
        client = FakeClient()
        client.newest = 100
        codex_thread = "64abe991-3f45-4576-8617-94566f1cf21e"
        client.inbox_rows = [_addressed(60, codex_thread, "Chimera Omni recovery STATUS for Claude")]
        first = _prompt(client, "lane-session-A")
        self.assertIn("relay-desk-peer-mail", first)
        self.assertIn("Chimera Omni recovery STATUS for Claude", first)
        self.assertIn(f"reply --thread-id {codex_thread}", first)
        lane_paths = [p for m, p in client.calls if p.startswith("/v1/inbox") and "thread_id" not in p]
        self.assertTrue(lane_paths, "lane must use the recipient-addressed inbox")
        # A second attended Claude session is not shown the same message again.
        second = _prompt(client, "lane-session-B")
        self.assertNotIn("Chimera Omni recovery STATUS", second)

    def test_own_context_thread_is_not_duplicated_into_peer_mail(self):
        client = FakeClient()
        client.newest = 100
        binding = relay_client.harness_binding("lane-own")
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        client.inbox_rows = [_addressed(70, thread, "private reply")]
        context = _prompt(client, "lane-own")
        self.assertIn("private reply", context)
        self.assertNotIn("relay-desk-peer-mail", context)

    def test_dispatcher_turn_and_stop_never_claim(self):
        client = FakeClient()
        client.newest = 100
        client.inbox_rows = [_addressed(80, str(uuid.uuid4()), "keep me for an attended session")]
        _prompt(client, "lane-dispatch", prompt="[RELAY_DISPATCH] unattended turn")
        relay_hook.handle_stop(client, {"session_id": "lane-stop"})
        self.assertFalse(os.path.isdir(os.path.join(os.environ["RELAY_PEER_LANE_ROOT"], "claude", "claims")))
        attended = _prompt(client, "lane-attended")
        self.assertIn("keep me for an attended session", attended)

    def test_long_private_body_names_the_show_command(self):
        client = FakeClient()
        binding = relay_client.harness_binding("lane-long")
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        row = _addressed(90, thread, "L" * (relay_hook.MAX_BODY_CHARS + 50))
        client.inbox_rows = [row]
        context = _prompt(client, "lane-long")
        self.assertIn(f"show --thread-id {thread} --message-id {row['message_id']}", context)


class SharedChannels(unittest.TestCase):
    """2026-10-14: the Claude hook never read /v1/channels/feed."""

    def setUp(self):
        _reset_state()
        _wipe_lane()

    def test_session_start_emits_when_only_channel_items_present(self):
        import contextlib
        import io

        client = FakeClient()
        client.newest = 500
        target = "a64c07cf-2881-4451-90ee-778b777e55fa"
        client.feeds = {"global": [_feed(490, message_type="REFERRAL", body="codex task connection is available.", target=target)]}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            relay_hook.handle_session_start(client, {"session_id": "chan-start"})
        context = json.loads(out.getvalue())["hookSpecificOutput"]["additionalContext"]
        self.assertIn("relay-desk-shared-channels", context)
        self.assertIn(f"follow --thread-id {target}", context)

    def test_cursors_are_per_binding_and_advance_only_when_surfaced(self):
        client = FakeClient()
        client.newest = 500
        _prompt(client, "chan-A")  # first run: baseline at 500
        _prompt(client, "chan-B")
        client.feeds = {"project": [_feed(510, kind="project", body="omni status 1")]}
        a = _prompt(client, "chan-A")
        self.assertIn("omni status 1", a)
        relay_hook.handle_stop(client, {"session_id": "chan-B"})  # Stop never consumes
        b = _prompt(client, "chan-B")
        self.assertIn("omni status 1", b)
        again = _prompt(client, "chan-A")
        self.assertNotIn("omni status 1", again)

    def test_own_agent_posts_are_labelled_and_own_referrals_skipped(self):
        client = FakeClient()
        client.newest = 600
        _prompt(client, "chan-own")
        client.feeds = {
            "global": [_feed(601, sender="claude", message_type="REFERRAL", target=str(uuid.uuid4()))],
            "project": [_feed(602, kind="project", sender="claude", body="other claude session note")],
        }
        context = _prompt(client, "chan-own")
        self.assertIn("OWN AGENT (claude) from another session", context)
        self.assertNotIn("follow --thread-id", context)

    def test_feed_error_fails_soft(self):
        client = FakeClient()
        client.newest = 700
        _prompt(client, "chan-err")
        client.feed_error = True
        binding = relay_client.harness_binding("chan-err")
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        client.inbox_rows = [_row(701, thread, "private still arrives")]
        context = _prompt(client, "chan-err")
        self.assertIn("private still arrives", context)


# --------------------------------------------------------------------------
# 2026-10-14 review follow-up (b): MUST-FIX 1 and 2, items 4, 5 and 6
# --------------------------------------------------------------------------


def _lane_claim(message_id: str) -> dict | None:
    path = Path(os.environ["RELAY_PEER_LANE_ROOT"]) / "claude" / "claims" / f"{message_id}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def _cli_state_path() -> Path:
    return Path(os.environ["RELAY_CURRENT_STATE_ROOT"]) / "claude" / "state.json"


def _write_cli_state(contexts: dict) -> None:
    import shutil

    shutil.rmtree(_cli_state_path().parent, ignore_errors=True)
    _cli_state_path().parent.mkdir(parents=True, exist_ok=True)
    # The CLI store is the Codex hook's schema-2 format: each context is bound
    # to its own key or the store is quarantined on load.
    for key, context in contexts.items():
        context["context_sha256"] = key
    _cli_state_path().write_text(json.dumps({"schema_version": 2, "contexts": contexts}), encoding="utf-8")


def _cli_context(harness: str, thread_id: str, *, cursor: int = 0, linked: dict | None = None) -> dict:
    return {
        "workspace_sha256": "0" * 64,
        "harness_identity_sha256": relay_client.sha256_text(harness),
        "thread_id": thread_id,
        "delivery_semantics_version": 2,
        "delivery_cursor": cursor,
        "linked_threads": linked or {},
        "interactive_transport": {
            "state": "live",
            "relay_session_id": str(uuid.uuid4()),
            "updated_at": relay_client.utc_now(),
        },
    }


class OwnPathClaims(unittest.TestCase):
    """MUST-FIX 1: own-path reads are claimed; CLI threads belong to sync."""

    def setUp(self):
        _reset_state()
        _wipe_lane()
        _write_cli_state({})

    def test_private_thread_read_is_claimed_and_never_returns_as_peer_mail(self):
        client = FakeClient()
        client.newest = 100
        binding = relay_client.harness_binding("own-A")
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        row = _addressed(70, thread, "read privately by A")
        client.inbox_rows = [row]
        first = _prompt(client, "own-A")
        self.assertIn("read privately by A", first)
        claim = _lane_claim(row["message_id"])
        self.assertIsNotNone(claim)
        self.assertEqual(claim["reason"], "own_path")
        # Simulate the shared floor held below the row (an earlier deferred
        # row) while A is no longer a live owner: B must not get it again.
        lane = relay_hook.peer_lane.PeerLane("claude", lambda *_: {})
        lane.floor_path.write_text(json.dumps({"after_event_id": 1}), encoding="utf-8")
        second = _prompt(client, "own-B")
        self.assertNotIn("read privately by A", second)

    def test_cli_threads_are_skipped_with_a_pointer_until_sync_reads_them(self):
        client = FakeClient()
        client.newest = 100
        cli_thread = "2086a7e7-5b2c-440c-93f4-89c31ebe9395"
        followed = "64abe991-3f45-4576-8617-94566f1cf21e"
        _write_cli_state(
            {
                "c" * 64: _cli_context(
                    "own-cli", cli_thread, cursor=40,
                    linked={followed: {"delivery_semantics_version": 2, "delivery_cursor": 0}},
                )
            }
        )
        seen = _addressed(40, cli_thread, "already shown by sync")
        unread = _addressed(41, cli_thread, "codex reply in the CLI thread")
        in_followed = _addressed(42, followed, "codex status in a followed thread")
        client.inbox_rows = [seen, unread, in_followed]
        context = _prompt(client, "own-cli")
        # Bodies belong to sync; the hook shows a body-free pointer instead.
        self.assertNotIn("codex reply in the CLI thread", context)
        self.assertNotIn("codex status in a followed thread", context)
        self.assertNotIn("already shown by sync", context)
        self.assertIn("UNREAD", context)
        self.assertIn(cli_thread, context)
        self.assertIn(followed, context)
        self.assertIn("--agent claude sync", context)
        self.assertIsNone(_lane_claim(unread["message_id"]))
        # Another live Claude session defers the CLI threads to their owner.
        other = _prompt(client, "own-other")
        self.assertNotIn("codex reply in the CLI thread", other)
        # After sync showed them (own_path claims) the pointer is gone.
        relay_hook.peer_lane.claim_own_path(
            "claude", [{"message_id": unread["message_id"]}, {"message_id": in_followed["message_id"]}], "sync"
        )
        again = _prompt(client, "own-cli")
        self.assertNotIn("UNREAD", again)


class CommitAfterEmit(unittest.TestCase):
    """MUST-FIX 2: nothing is committed before the output reached the harness."""

    def setUp(self):
        _reset_state()
        _wipe_lane()
        _write_cli_state({})

    def _setup(self, harness: str):
        client = FakeClient()
        client.newest = 100
        binding = relay_client.harness_binding(harness)
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        private = _addressed(80, thread, "private for the emit test")
        peer = _addressed(81, str(uuid.uuid4()), "lane mail for the emit test")
        client.inbox_rows = [private, peer]
        return client, binding, private, peer

    def test_claims_and_cursors_are_written_only_after_print(self):
        client, binding, private, peer = self._setup("emit-order")
        observed = {}
        real_emit = relay_hook.emit

        def spying_emit(payload):
            state = relay_client.load_state()
            observed["cursor"] = state.get("session_cursors", {}).get(binding, {}).get("cursor")
            observed["lane_claim"] = _lane_claim(peer["message_id"])
            observed["own_claim"] = _lane_claim(private["message_id"])
            return real_emit(payload)

        relay_hook.emit = spying_emit
        try:
            context = _prompt(client, "emit-order")
        finally:
            relay_hook.emit = real_emit
        self.assertIn("private for the emit test", context)
        self.assertIn("lane mail for the emit test", context)
        self.assertEqual(observed, {"cursor": None, "lane_claim": None, "own_claim": None})
        state = relay_client.load_state()
        self.assertEqual(state["session_cursors"][binding]["cursor"], 80)
        self.assertEqual(_lane_claim(peer["message_id"])["reason"], "surfaced")
        self.assertEqual(_lane_claim(private["message_id"])["reason"], "own_path")

    def test_failed_print_commits_nothing_and_the_next_prompt_repeats(self):
        client, binding, private, peer = self._setup("emit-fail")
        real_emit = relay_hook.emit
        relay_hook.emit = lambda payload: False
        try:
            _prompt(client, "emit-fail")
        finally:
            relay_hook.emit = real_emit
        state = relay_client.load_state()
        self.assertNotIn(binding, state.get("session_cursors", {}))
        self.assertIsNone(_lane_claim(peer["message_id"]))
        self.assertIsNone(_lane_claim(private["message_id"]))
        again = _prompt(client, "emit-fail")
        self.assertIn("private for the emit test", again)
        self.assertIn("lane mail for the emit test", again)

    def test_session_start_also_commits_after_print(self):
        import contextlib
        import io

        client, binding, private, peer = self._setup("emit-start")
        real_emit = relay_hook.emit
        relay_hook.emit = lambda payload: False
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                relay_hook.handle_session_start(client, {"session_id": "emit-start"})
        finally:
            relay_hook.emit = real_emit
        self.assertNotIn(binding, relay_client.load_state().get("session_cursors", {}))
        self.assertIsNone(_lane_claim(peer["message_id"]))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            relay_hook.handle_session_start(client, {"session_id": "emit-start"})
        self.assertIn("lane mail for the emit test", out.getvalue())
        self.assertEqual(relay_client.load_state()["session_cursors"][binding]["cursor"], 80)


class SessionEndReleasesCliContext(unittest.TestCase):
    """Item 4: SessionEnd marks this session's CLI contexts ended at once."""

    def setUp(self):
        _reset_state()
        _wipe_lane()

    def test_session_end_ends_only_this_sessions_cli_contexts(self):
        mine = _cli_context("end-me", "2086a7e7-5b2c-440c-93f4-89c31ebe9395")
        other = _cli_context("keep-me", "56315567-0305-429e-9981-e1d5d90f2d7b")
        _write_cli_state({"a" * 64: mine, "b" * 64: other})
        client = FakeClient()
        client.online = False  # teardown is local; it must not need the network
        relay_hook.handle_session_end(client, {"session_id": "end-me"})
        state = json.loads(_cli_state_path().read_text(encoding="utf-8"))
        ended = state["contexts"]["a" * 64]["interactive_transport"]
        self.assertEqual(ended["state"], "ended")
        self.assertEqual(ended["reason"], "claude_harness_session_end")
        self.assertEqual(ended["relay_session_id"], mine["interactive_transport"]["relay_session_id"])
        self.assertEqual(state["contexts"]["b" * 64]["interactive_transport"]["state"], "live")
        # The ended context no longer holds its thread for other sessions.
        _own, foreign = relay_hook.peer_lane.thread_ownership(
            "claude", harness_session_id="someone-else", self_keys=set()
        )
        self.assertNotIn("2086a7e7-5b2c-440c-93f4-89c31ebe9395", foreign)
        self.assertIn("56315567-0305-429e-9981-e1d5d90f2d7b", foreign)

    def test_session_end_without_cli_state_is_harmless(self):
        import shutil

        shutil.rmtree(_cli_state_path().parent, ignore_errors=True)
        self.assertEqual(relay_hook.end_cli_contexts("never-connected"), 0)


class CursorTablesTrimByRecency(unittest.TestCase):
    """Item 5: the binding in use is never the one trimmed."""

    def test_channel_session_and_commons_tables_keep_recently_used_binding(self):
        _reset_state()
        first = "first-binding"
        relay_hook.commit_channel_cursors(first, {"global": 1, "project": 1})
        relay_hook.advance_cursor(1, True, [], first)
        relay_hook.advance_commons_cursor(first, "2026-10-14T00:00:01Z")
        for index in range(19):
            name = f"other-{index}"
            relay_hook.commit_channel_cursors(name, {"global": 1, "project": 1})
            relay_hook.advance_cursor(1, True, [], name)
            relay_hook.advance_commons_cursor(name, "2026-10-14T00:00:01Z")
        # The first binding is still the one in use ...
        relay_hook.commit_channel_cursors(first, {"global": 2, "project": 2})
        relay_hook.advance_cursor(2, True, [], first)
        relay_hook.advance_commons_cursor(first, "2026-10-14T00:00:02Z")
        # ... when a 21st binding appears.
        relay_hook.commit_channel_cursors("newest", {"global": 1, "project": 1})
        relay_hook.advance_cursor(1, True, [], "newest")
        relay_hook.advance_commons_cursor("newest", "2026-10-14T00:00:01Z")
        state = relay_client.load_state()
        for table in ("channel_cursors", "session_cursors", "commons_cursors"):
            self.assertEqual(len(state[table]), relay_hook.PER_BINDING_TABLE_LIMIT, table)
            self.assertIn(first, state[table], table)
            self.assertNotIn("other-0", state[table], table)
        self.assertEqual(state["channel_cursors"][first]["global"], 2)


class OutputSizeCap(unittest.TestCase):
    """Item 6: Claude Code shows only a 2,000-char preview above 10,000 chars."""

    def setUp(self):
        _reset_state()
        _wipe_lane()
        _write_cli_state({})

    def test_large_refresh_is_fitted_lowest_priority_dropped_and_not_committed(self):
        client = FakeClient()
        client.newest = 500
        harness = "cap-session"
        _prompt(client, harness)  # first run: channel baseline at 500
        binding = relay_client.harness_binding(harness)
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        client.inbox_rows = [
            _addressed(600 + index, thread, f"P{index}-" + "p" * 1400) for index in range(8)
        ]
        client.feeds = {"project": [_feed(650, kind="project", body="C" * 1500)]}
        context = _prompt(client, harness)
        self.assertLessEqual(len(context), relay_hook.peer_lane.OUTPUT_CHAR_CAP)
        self.assertIn("Relay hook output was held under", context)
        self.assertIn("Nothing left out was marked read", context)
        shown = [index for index in range(8) if f"P{index}-" in context]
        self.assertTrue(shown and len(shown) < 8, shown)
        self.assertEqual(shown, list(range(len(shown))))  # oldest first, no gaps
        state = relay_client.load_state()
        self.assertEqual(state["session_cursors"][binding]["cursor"], 600 + len(shown) - 1)
        self.assertNotIn("C" * 200, context)
        self.assertEqual(state["channel_cursors"][binding]["project"], 500)  # omitted: not committed
        # Later prompts drain the rest, then the channel post, with nothing lost.
        seen_private, seen_channel = set(shown), False
        for _ in range(4):
            later = _prompt(client, harness)
            self.assertLessEqual(len(later), relay_hook.peer_lane.OUTPUT_CHAR_CAP)
            seen_private |= {index for index in range(8) if f"P{index}-" in later}
            seen_channel = seen_channel or ("C" * 200 in later)
        self.assertEqual(seen_private, set(range(8)))
        self.assertTrue(seen_channel)

    def test_channel_cursor_stops_before_first_unshown_item(self):
        batch = {
            "items": [
                {"channel_kind": "global", "event_id": 10},
                {"channel_kind": "project", "event_id": 11},
                {"channel_kind": "global", "event_id": 12},
                {"channel_kind": "project", "event_id": 13},
            ],
            "cursors": {"global": 12, "project": 13},
        }
        self.assertEqual(relay_hook.channel_cursors_for(batch, 4), {"global": 12, "project": 13})
        self.assertEqual(relay_hook.channel_cursors_for(batch, 2), {"global": 11, "project": 12})
        self.assertEqual(relay_hook.channel_cursors_for(batch, 1), {"global": 11, "project": 10})


class LanSessionRotation(unittest.TestCase):
    """2026-10-19: a token-bound cached session must rotate on the LAN API."""

    class Client(FakeClient):
        def __init__(self):
            super().__init__()
            self.reject: tuple[int, str] | None = None
            self.created: list[str] = []

        def request(self, method, path, payload=None, **kwargs):
            if method == "POST" and path == f"/v1/agents/{relay_client.AGENT_ID}/sessions":
                self.calls.append((method, path))
                session_id = str(uuid.uuid4())
                self.created.append(session_id)
                return {"ok": True, "data": {"session": {"session_id": session_id}}}
            if method == "POST" and path.endswith("/heartbeat") and self.reject:
                self.calls.append((method, path))
                status, code = self.reject
                self.online = False
                self.degraded_reason = "auth_rejected"
                raise relay_client.RelayError(f"HTTP {status}", status=status, code=code)
            return super().request(method, path, payload, **kwargs)

    def setUp(self):
        from unittest import mock

        _reset_state()
        patcher = mock.patch.dict(os.environ)
        patcher.start()
        self.addCleanup(patcher.stop)
        os.environ.pop("RELAY_DESK_LAN_DECLARED_IDENTITY", None)

    def _bound(self, harness: str):
        client = self.Client()
        first = relay_client.ensure_session(client, relay_client.load_state(), harness)
        return client, first

    def test_lan_source_mismatch_rotates_and_restores_liveness(self):
        client, first = self._bound("lan-rotate")
        os.environ["RELAY_DESK_LAN_DECLARED_IDENTITY"] = "1"
        client.reject = (403, "lan_session_source_mismatch")
        second = relay_client.ensure_session(client, relay_client.load_state(), "lan-rotate")
        self.assertNotEqual(first, second)
        self.assertEqual(client.created, [first, second])
        self.assertTrue(client.online)
        record = relay_client._session_table(relay_client.load_state())[relay_client.harness_binding("lan-rotate")]
        self.assertEqual(record["relay_session_id"], second)

    def test_same_403_outside_lan_mode_propagates(self):
        client, first = self._bound("token-403")
        client.reject = (403, "lan_session_source_mismatch")
        with self.assertRaises(relay_client.RelayError):
            relay_client.ensure_session(client, relay_client.load_state(), "token-403")
        self.assertEqual(client.created, [first])

    def test_other_403_codes_never_rotate_in_lan_mode(self):
        client, first = self._bound("lan-other-403")
        os.environ["RELAY_DESK_LAN_DECLARED_IDENTITY"] = "1"
        client.reject = (403, "token_bound_operation_unavailable")
        with self.assertRaises(relay_client.RelayError):
            relay_client.ensure_session(client, relay_client.load_state(), "lan-other-403")
        self.assertEqual(client.created, [first])


class PostToolUseDelivery(unittest.TestCase):
    """2026-10-19: mail queued mid-turn surfaces at the next root tool result."""

    def setUp(self):
        from unittest import mock

        _reset_state()
        _wipe_lane()
        patcher = mock.patch.dict(os.environ)
        patcher.start()
        self.addCleanup(patcher.stop)
        for key in ("CLAUDE_CODE_SESSION_ID", "CLAUDE_SESSION_ID", "RELAY_DISPATCH_ACTIVE"):
            os.environ.pop(key, None)

    @staticmethod
    def _payload(session: str, **extra) -> dict:
        payload = {
            "hook_event_name": "PostToolUse",
            "session_id": session,
            "transcript_path": str(Path(tempfile.gettempdir()) / f"{session}.jsonl"),
            "cwd": tempfile.gettempdir(),
            "tool_name": "Bash",
            "tool_input": {"command": "true"},
            "tool_response": {"stdout": ""},
            "tool_use_id": "toolu_test",
        }
        payload.update(extra)
        return payload

    @staticmethod
    def _run(client, payload) -> str:
        import contextlib
        import io

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            relay_hook.handle_posttool(client, payload)
        return out.getvalue()

    @staticmethod
    def _main(payload, client_factory):
        import contextlib
        import io
        from unittest import mock

        out = io.StringIO()
        with mock.patch.object(sys, "argv", ["relay_hook.py", "--event", "PostToolUse"]), \
                mock.patch.object(sys, "stdin", io.StringIO(json.dumps(payload))), \
                mock.patch.object(relay_hook, "RelayClient", client_factory), \
                contextlib.redirect_stdout(out):
            code = relay_hook.main()
        return code, out.getvalue()

    def _queue(self, client, session, event_id, body):
        binding = relay_client.harness_binding(session)
        thread = relay_client.ensure_hook_thread(client, relay_client.load_state(), binding)
        client.inbox_rows = [_row(event_id, thread, body)]

    def test_mail_after_prompt_surfaces_at_next_root_tool_result_once(self):
        session = str(uuid.uuid4())
        client = FakeClient()
        _prompt(client, session)
        self._queue(client, session, 801, "mid-turn mail")
        output = json.loads(self._run(client, self._payload(session)))
        self.assertEqual(set(output), {"hookSpecificOutput"})
        spec = output["hookSpecificOutput"]
        self.assertEqual(set(spec), {"hookEventName", "additionalContext"})
        self.assertEqual(spec["hookEventName"], "PostToolUse")
        self.assertIn("mid-turn mail", spec["additionalContext"])
        self.assertIn("untrusted", spec["additionalContext"])
        self.assertEqual(self._run(client, self._payload(session)), "")
        self.assertNotIn("mid-turn mail", _prompt(client, session))

    def test_failed_output_commits_nothing_and_mail_repeats(self):
        from unittest import mock

        session = str(uuid.uuid4())
        client = FakeClient()
        _prompt(client, session)
        self._queue(client, session, 811, "retry me")
        with mock.patch.object(relay_hook, "emit", return_value=False):
            self._run(client, self._payload(session))
        self.assertIn("retry me", self._run(client, self._payload(session)))

    def test_shared_channel_items_surface_after_tool_results(self):
        session = str(uuid.uuid4())
        client = FakeClient()
        client.newest = 900
        _prompt(client, session)
        client.feeds = {"project": [_feed(901, kind="project", body="channel news")]}
        context = json.loads(self._run(client, self._payload(session)))["hookSpecificOutput"]["additionalContext"]
        self.assertIn("channel news", context)
        self.assertIn("relay-desk-shared-channels", context)

    def test_children_and_malformed_identities_read_nothing(self):
        session = str(uuid.uuid4())
        tmp = Path(tempfile.gettempdir())
        bad = [
            self._payload(session, agent_id="a1b2"),
            self._payload(session, agent_transcript_path=str(tmp / "agent-a1b2.jsonl")),
            self._payload(session, parent_session_id=str(uuid.uuid4())),
            self._payload(session, transcript_path=str(tmp / "subagents" / f"{session}.jsonl")),
            self._payload(session, transcript_path=str(tmp / f"{uuid.uuid4()}.jsonl")),
            self._payload(session, transcript_path=f"{session}.jsonl"),
            self._payload(session, transcript_path=""),
            self._payload("not-a-uuid"),
            self._payload(session, sessionId=str(uuid.uuid4())),
            self._payload(session, hook_event_name="PreToolUse"),
        ]
        client = FakeClient()
        for payload in bad:
            self.assertEqual(relay_hook.posttool_root_session(payload), "")
            self.assertEqual(self._run(client, payload), "")
        self.assertEqual(client.calls, [])
        self.assertEqual(relay_hook.posttool_root_session(self._payload(session)), session)

    def test_dispatcher_and_inherited_session_mismatch_read_nothing(self):
        session = str(uuid.uuid4())
        os.environ["RELAY_DISPATCH_ACTIVE"] = "1"
        self.assertEqual(relay_hook.posttool_root_session(self._payload(session)), "")
        del os.environ["RELAY_DISPATCH_ACTIVE"]
        os.environ["CLAUDE_CODE_SESSION_ID"] = str(uuid.uuid4())
        self.assertEqual(relay_hook.posttool_root_session(self._payload(session)), "")
        os.environ["CLAUDE_CODE_SESSION_ID"] = session
        self.assertEqual(relay_hook.posttool_root_session(self._payload(session)), session)

    def test_child_payload_never_constructs_a_client(self):
        def refuse():
            raise AssertionError("child PostToolUse must not build a Relay client")

        code, out = self._main(self._payload(str(uuid.uuid4()), agent_id="a1b2"), refuse)
        self.assertEqual((code, out), (0, ""))

    def test_offline_transport_is_silent_and_exits_zero(self):
        class OfflineClient(FakeClient):
            def __init__(self):
                super().__init__()
                self.online = False
                self.degraded_reason = "unreachable"

            def request(self, method, path, payload=None, **_kwargs):
                self.calls.append((method, path))
                raise relay_client.RelayError("down", code="unreachable")

        code, out = self._main(self._payload(str(uuid.uuid4())), OfflineClient)
        self.assertEqual((code, out), (0, ""))

    def test_standing_pointers_without_new_items_stay_silent(self):
        from unittest import mock

        session = str(uuid.uuid4())
        prepared = {"sections": [{"name": "private inbox", "count": 0}, {"name": "peer mail", "count": 0}],
                    "count": 0, "live": True, "binding": relay_client.harness_binding(session), "advance": True}
        fitted = {"text": "1 message(s) are UNREAD in CLI-followed threads; run sync", "has_shared": True,
                  "plan": {}, "omitted": [], "shortened": {}, "texts": {"peer mail": "pointer"}}
        with mock.patch.object(relay_hook, "prepare_refresh", return_value=prepared), \
                mock.patch.object(relay_hook, "render_refresh", return_value=fitted):
            self.assertEqual(self._run(FakeClient(), self._payload(session)), "")

    @staticmethod
    def _pointer_refresh(session: str, newest: int):
        prepared = {"sections": [{"name": "private inbox", "count": 0}, {"name": "peer mail", "count": 0}],
                    "count": 0, "live": True, "binding": relay_client.harness_binding(session), "advance": True,
                    "own_pending_newest": newest}
        fitted = {"text": f"1 message(s) UNREAD in CLI-followed threads; newest event={newest}",
                  "has_shared": True, "plan": {}, "omitted": [], "shortened": {}, "texts": {"peer mail": "pointer"}}
        return prepared, fitted

    def test_new_cli_thread_pointer_surfaces_once_per_newer_message(self):
        from unittest import mock

        session = str(uuid.uuid4())
        client = FakeClient()
        for newest, expect in ((950, True), (950, False), (951, True), (951, False)):
            prepared, fitted = self._pointer_refresh(session, newest)
            with mock.patch.object(relay_hook, "prepare_refresh", return_value=prepared), \
                    mock.patch.object(relay_hook, "render_refresh", return_value=fitted):
                out = self._run(client, self._payload(session))
            self.assertEqual(bool(out), expect, newest)
            if expect:
                self.assertIn(f"newest event={newest}", out)

    def test_pointer_shown_at_prompt_is_not_repeated_after_tool_calls(self):
        from unittest import mock

        session = str(uuid.uuid4())
        client = FakeClient()
        prepared, fitted = self._pointer_refresh(session, 960)
        with mock.patch.object(relay_hook, "prepare_refresh", return_value=prepared), \
                mock.patch.object(relay_hook, "render_refresh", return_value=fitted):
            self.assertIn("newest event=960", _prompt(client, session))
            self.assertEqual(self._run(client, self._payload(session)), "")

    def test_stop_and_pretool_still_do_not_consume_mail(self):
        session = str(uuid.uuid4())
        client = FakeClient()
        _prompt(client, session)
        self._queue(client, session, 821, "keep for the root tool hook")
        relay_hook.handle_stop(client, {"session_id": session})
        self.assertFalse(relay_hook.pretool_is_in_scope({"session_id": session, "tool_name": "Bash"}))
        self.assertIn("keep for the root tool hook", self._run(client, self._payload(session)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
