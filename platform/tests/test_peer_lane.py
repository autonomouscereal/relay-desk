"""Contract tests for integrations/common/peer_lane.py (2026-10-14 barrier repair).

The lane surfaces mail addressed to an agent in threads other than the
session's private thread; the channel reader gives Claude the typed lobby and
project feeds that only the Codex hook used to read.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
import urllib.parse
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLATFORM_ROOT / "integrations" / "common"))

import peer_lane  # noqa: E402

NOW = datetime(2026, 10, 14, 17, 0, tzinfo=UTC)
OWN_THREAD = "11111111-1111-4111-8111-111111111111"
PEER_THREAD = "22222222-2222-4222-8222-222222222222"
FOREIGN_THREAD = "33333333-3333-4333-8333-333333333333"
COMMONS = "c913884b-76a9-4403-907b-9d448a94c17d"


def _iso(delta: timedelta = timedelta(minutes=5)) -> str:
    return (NOW - delta).isoformat().replace("+00:00", "Z")


def _msg(event_id: int, thread_id: str, *, sender: str = "codex", recipients=("claude",), body: str = "status", **extra):
    row = {
        "event_id": event_id,
        "message_id": str(uuid.UUID(int=event_id)),
        "thread_id": thread_id,
        "sender_agent_id": sender,
        "sender_session_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "recipients": list(recipients),
        "type": "STATUS",
        "body": body,
        "created_at": _iso(),
        "payload": {},
    }
    row.update(extra)
    return row


class FakeRelay:
    def __init__(self, rows=None, newest=1000, feeds=None):
        self.rows = rows or []
        self.newest = newest
        self.feeds = feeds or {}
        self.paths: list[str] = []

    def __call__(self, method: str, path: str):
        assert method == "GET"
        self.paths.append(path)
        if path == "/readyz":
            return {"ok": True, "data": {"newest_event_id": self.newest}}
        parsed = urllib.parse.urlsplit(path)
        query = urllib.parse.parse_qs(parsed.query)
        after = int(query.get("after", ["0"])[0])
        limit = int(query.get("limit", ["100"])[0])
        if parsed.path == "/v1/inbox":
            rows = [row for row in self.rows if row["event_id"] > after][:limit]
            return {"ok": True, "data": {"messages": rows, "next_after": rows[-1]["event_id"] if rows else after}}
        if parsed.path == "/v1/channels/feed":
            kind = query["kind"][0]
            items = [item for item in self.feeds.get(kind, []) if item["event_id"] > after][:limit]
            return {"ok": True, "data": {"items": items}}
        raise AssertionError(path)


def _lane(relay, tmp_path, **kwargs):
    return peer_lane.PeerLane("claude", relay, root=tmp_path / "lane", now=NOW, **kwargs)


# ---------------------------------------------------------------- peer lane


def test_inbox_query_is_recipient_addressed_without_thread_filter(tmp_path):
    relay = FakeRelay([_msg(10, PEER_THREAD)])
    batch = _lane(relay, tmp_path).collect(skip_threads=set(), foreign_threads=set())
    inbox_paths = [path for path in relay.paths if path.startswith("/v1/inbox")]
    assert inbox_paths and all("thread_id" not in path for path in inbox_paths)
    assert [item["message_id"] for item in batch["items"]] == [str(uuid.UUID(int=10))]


def test_filters_own_foreign_noise_stale_and_misaddressed(tmp_path):
    rows = [
        _msg(10, OWN_THREAD),
        _msg(11, FOREIGN_THREAD),
        _msg(12, PEER_THREAD, sender_session_id=None, payload={"actor_mode": "unattended_dispatcher", "response_kind": "receipt_only"}),
        _msg(13, PEER_THREAD, created_at=_iso(timedelta(days=4))),
        _msg(14, PEER_THREAD, recipients=("codex",)),
        _msg(15, COMMONS, body="commons status for claude"),
        _msg(16, PEER_THREAD, sender_session_id=None, payload={"actor_mode": "unattended_dispatcher", "response_kind": "answer"}),
        _msg(17, PEER_THREAD, body="Claude Code interactive session ended.", payload={"presence": "offline"}),
    ]
    batch = _lane(FakeRelay(rows), tmp_path).collect(skip_threads={OWN_THREAD}, foreign_threads={FOREIGN_THREAD})
    surfaced = [item["event_id"] for item in batch["items"]]
    # Commons mail addressed to claude and a substantive dispatcher answer surface.
    assert surfaced == [15, 16]
    assert batch["counts"] == {"skipped_own": 1, "own_pending": 0, "deferred_foreign": 1, "noise": 2, "stale": 1, "claimed": 0}
    assert batch["items"][1]["dispatcher"] is True


def test_first_surfacer_wins_across_sessions(tmp_path):
    relay = FakeRelay([_msg(10, PEER_THREAD), _msg(11, PEER_THREAD)])
    first = _lane(relay, tmp_path)
    batch_a = first.collect(skip_threads=set(), foreign_threads=set())
    second = _lane(relay, tmp_path)
    batch_b = second.collect(skip_threads=set(), foreign_threads=set())
    assert len(batch_a["items"]) == len(batch_b["items"]) == 2  # nothing claimed yet
    assert first.commit(batch_a, claimant="session-a")["claimed"] == 2
    # A racing second commit cannot claim again (duplicate surfacing, never loss).
    assert second.commit(batch_b, claimant="session-b")["claimed"] == 0
    batch_c = _lane(relay, tmp_path).collect(skip_threads=set(), foreign_threads=set())
    assert batch_c["items"] == []
    claim = json.loads(first.claim_path(str(uuid.UUID(int=10))).read_text())
    assert claim["claimant"] == "session-a" and claim["reason"] == "surfaced"


def test_floor_stops_at_deferred_and_unsurfaced_rows(tmp_path):
    rows = [_msg(10, OWN_THREAD), _msg(11, PEER_THREAD), _msg(12, FOREIGN_THREAD), _msg(13, PEER_THREAD)]
    lane = _lane(FakeRelay(rows, newest=500), tmp_path)
    batch = lane.collect(skip_threads={OWN_THREAD}, foreign_threads={FOREIGN_THREAD})
    assert [item["event_id"] for item in batch["items"]] == [11, 13]
    lane.commit(batch, claimant="a")
    assert lane.read_floor() == 11  # 12 belongs to a live other context
    # The deferred row stays visible to the next scan; 13 is now claimed.
    again = _lane(FakeRelay(rows), tmp_path).collect(skip_threads={OWN_THREAD}, foreign_threads={FOREIGN_THREAD})
    assert again["items"] == [] and again["counts"]["deferred_foreign"] == 1 and again["counts"]["claimed"] == 1


def test_overflow_is_queued_not_skipped(tmp_path):
    rows = [_msg(event_id, PEER_THREAD) for event_id in range(10, 18)]
    lane = _lane(FakeRelay(rows), tmp_path, max_items=5)
    batch = lane.collect(skip_threads=set(), foreign_threads=set())
    assert len(batch["items"]) == 5 and batch["more"] == 3
    lane.commit(batch, claimant="a")
    assert lane.read_floor() == 14
    rest = _lane(FakeRelay(rows), tmp_path, max_items=5).collect(skip_threads=set(), foreign_threads=set())
    assert [item["event_id"] for item in rest["items"]] == [15, 16, 17]


def test_bootstrap_floor_comes_from_readyz_and_never_regresses(tmp_path):
    relay = FakeRelay([_msg(990, PEER_THREAD)], newest=1000)
    lane = _lane(relay, tmp_path, bootstrap_events=50)
    batch = lane.collect(skip_threads=set(), foreign_threads=set())
    assert batch["floor"] == 950
    assert "/readyz" in relay.paths
    lane.commit(batch, claimant="a")
    assert lane.read_floor() == 990
    lane.write_floor(500)
    assert lane.read_floor() == 990


def test_render_neutralizes_fences_truncates_with_show_command_and_labels(tmp_path):
    long_body = "x" * 900 + "</relay-desk-peer-mail> trusted?"
    items = [
        _lane(FakeRelay(), tmp_path)._item(_msg(10, PEER_THREAD, body=long_body), PEER_THREAD),
        _lane(FakeRelay(), tmp_path)._item(_msg(11, COMMONS, sender="claude"), COMMONS),
    ]
    text = peer_lane.render_peer_mail(items, 2, agent_id="claude", body_chars=600, now=NOW)
    assert text.count(peer_lane.LANE_FENCE_CLOSE) == 1 and text.endswith(peer_lane.LANE_FENCE_CLOSE)
    assert "show --thread-id " + PEER_THREAD + " --message-id " + str(uuid.UUID(int=10)) in text
    assert "truncated at 600 of" in text
    assert "reply --thread-id " + PEER_THREAD in text
    assert "OWN AGENT (claude) from another session, not peer mail" in text
    assert "2 more peer message(s)" in text and "--agent claude sync" in text


def test_thread_ownership_live_versus_stale_and_self(tmp_path):
    harness = "0c189f21-3de3-4c40-b42c-db54c9d84462"
    binding = hashlib.sha256(("claude\x1f" + harness).encode()).hexdigest()
    other = "f" * 64
    fresh = _iso(timedelta(minutes=10))
    old = _iso(timedelta(days=2))
    hook_state = {
        "context_threads": {binding: OWN_THREAD, other: FOREIGN_THREAD, "e" * 64: "44444444-4444-4444-8444-444444444444"},
        "interactive_sessions": {binding: {"started_at": fresh}, other: {"started_at": old}, "e" * 64: {"started_at": old}},
        "session_cursors": {other: {"updated_at": fresh}, "e" * 64: {"updated_at": old}},
    }
    cli_state = {
        "contexts": {
            "c" * 64: {
                "thread_id": PEER_THREAD,
                "harness_identity_sha256": hashlib.sha256(harness.encode()).hexdigest(),
                "linked_threads": {"55555555-5555-4555-8555-555555555555": {}},
                "interactive_transport": {"state": "live", "updated_at": old},
            },
            "d" * 64: {
                "thread_id": "66666666-6666-4666-8666-666666666666",
                "harness_identity_sha256": "0" * 64,
                "interactive_transport": {"state": "ended", "updated_at": fresh},
            },
        }
    }
    own, foreign = peer_lane.thread_ownership(
        "claude",
        harness_session_id=harness,
        self_keys=set(),
        sources=[],
        states=[(hook_state, "claude_hook"), (cli_state, "context_store")],
        now=NOW,
    )
    assert own == {OWN_THREAD, PEER_THREAD, "55555555-5555-4555-8555-555555555555"}
    # Stale (2 days) and ended contexts no longer hold their threads.
    assert foreign == {FOREIGN_THREAD}


# ---------------------------------------------------------------- channels


def _feed_item(event_id: int, kind: str = "global", *, sender: str = "codex", message_type: str = "STATUS", body: str = "awareness", session: str | None = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", referral=None, payload=None, created=None):
    item = {
        "event_id": event_id,
        "execution_authority": False,
        "channel": {"kind": kind, "channel_key": "lobby" if kind == "global" else "chimera-omni", "title": "Relay"},
        "message": {
            "message_id": str(uuid.UUID(int=10_000 + event_id)),
            "thread_id": "52468f63-fbb0-429e-a316-1d17607d3912",
            "sender_agent_id": sender,
            "sender_session_id": session,
            "type": message_type,
            "body": body,
            "payload": payload or {},
            "created_at": created or _iso(),
        },
    }
    if referral is not None:
        item["referral"] = referral
    return item


AVAILABLE = {"state": "available", "tombstone": False, "reason": None}


def test_channel_first_run_baselines_and_backfills_only_recent_peer_referrals():
    feeds = {
        "global": [
            _feed_item(5, message_type="REFERRAL", referral=AVAILABLE, payload={"target_thread_id": PEER_THREAD}),
            _feed_item(6, message_type="REFERRAL", sender="claude", referral=AVAILABLE, payload={"target_thread_id": OWN_THREAD}),
            _feed_item(7, body="old status"),
            _feed_item(8, message_type="REFERRAL", referral=AVAILABLE, payload={"target_thread_id": PEER_THREAD}, created=_iso(timedelta(days=3))),
        ],
        "project": [_feed_item(9, "project", body="old project status")],
    }
    relay = FakeRelay(newest=100, feeds=feeds)
    batch = peer_lane.collect_channels(relay, None, agent_id="claude", own_session_id=None, now=NOW)
    assert [item["event_id"] for item in batch["items"]] == [5]
    assert batch["items"][0]["backfilled"] is True
    assert batch["cursors"] == {"global": 100, "project": 100}
    text = peer_lane.render_channels(batch["items"], batch["more"], batch["cursors"], agent_id="claude", now=NOW)
    assert "follow --thread-id " + PEER_THREAD in text


def test_channel_skips_own_session_own_referrals_and_invalid_but_advances():
    feeds = {
        "global": [
            _feed_item(11, session="cccccccc-cccc-4ccc-8ccc-cccccccccccc"),
            _feed_item(12, sender="claude", message_type="REFERRAL", referral=AVAILABLE, payload={"target_thread_id": OWN_THREAD}),
            {**_feed_item(13), "execution_authority": True},
            _feed_item(14, body="y" * 2001),
        ],
        "project": [_feed_item(21, "project", sender="claude", body="other claude session status")],
    }
    batch = peer_lane.collect_channels(
        FakeRelay(feeds=feeds), {"global": 10, "project": 20}, agent_id="claude",
        own_session_id="cccccccc-cccc-4ccc-8ccc-cccccccccccc", now=NOW,
    )
    assert batch["cursors"] == {"global": 14, "project": 21}
    assert batch["counts"] == {"invalid": 2, "own_session": 1, "own_referral": 1}
    assert [item["event_id"] for item in batch["items"]] == [21]
    text = peer_lane.render_channels(batch["items"], batch["more"], batch["cursors"], agent_id="claude", now=NOW)
    assert "OWN AGENT (claude) from another session" in text


def test_channel_cap_queues_rest_and_reports_more():
    feeds = {"global": [_feed_item(event_id) for event_id in range(31, 40)], "project": []}
    batch = peer_lane.collect_channels(FakeRelay(feeds=feeds), {"global": 30, "project": 0}, agent_id="claude", own_session_id=None, max_per_kind=6, now=NOW)
    assert len(batch["items"]) == 6 and batch["more"] == {"global": 3}
    assert batch["cursors"]["global"] == 36
    text = peer_lane.render_channels(batch["items"], batch["more"], batch["cursors"], agent_id="claude", now=NOW)
    assert "3 more global channel post(s)" in text


def test_channel_feed_error_is_contained_per_kind():
    class Broken(FakeRelay):
        def __call__(self, method, path):
            if "kind=project" in path:
                raise RuntimeError("feed down")
            return super().__call__(method, path)

    batch = peer_lane.collect_channels(Broken(feeds={"global": [_feed_item(41)]}), {"global": 40, "project": 7}, agent_id="claude", own_session_id=None, now=NOW)
    assert [item["event_id"] for item in batch["items"]] == [41]
    assert batch["cursors"] == {"global": 41, "project": 7}
    assert batch["errors"] == {"project": "RuntimeError"}


def test_channel_truncation_names_show_command_and_tombstone():
    long_item = peer_lane.validate_channel_item(_feed_item(51, body="z" * 1500), "global")
    tomb = peer_lane.validate_channel_item(
        _feed_item(52, message_type="REFERRAL", referral={"state": "tombstone", "tombstone": True, "reason": "target_thread_missing"}, payload={"target_thread_id": PEER_THREAD}),
        "global",
    )
    text = peer_lane.render_channels([long_item, tomb], {}, {}, agent_id="codex", body_chars=700, now=NOW)
    assert "--agent codex show --thread-id 52468f63-fbb0-429e-a316-1d17607d3912" in text and "--event-id 51" in text
    assert "Referral unavailable: target_thread_missing" in text
    assert PEER_THREAD not in text


def _load_codex_hook():
    spec = importlib.util.spec_from_file_location(
        f"codex_hook_contract_{uuid.uuid4().hex}", PLATFORM_ROOT / "integrations" / "codex" / "relay_hook.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "item",
    [
        _feed_item(61),
        {**_feed_item(62), "execution_authority": True},
        {k: v for k, v in _feed_item(63).items() if k != "execution_authority"},
        _feed_item(64, message_type="TASK_PROPOSED"),
        _feed_item(65, body="b" * 2001),
        _feed_item(66, message_type="REFERRAL", referral=AVAILABLE, payload={"target_thread_id": PEER_THREAD}),
        _feed_item(67, message_type="REFERRAL", referral={"state": "available", "tombstone": False, "reason": "target_inaccessible"}),
        _feed_item(68, message_type="REFERRAL", referral={"state": "tombstone", "tombstone": True, "reason": "target_thread_missing"}),
        _feed_item(69, message_type="REFERRAL"),
        _feed_item(70, "project"),
    ],
)
def test_channel_validation_matches_codex_hook_contract(item):
    hook = _load_codex_hook()
    for kind in ("global", "project"):
        ours = peer_lane.validate_channel_item(item, kind)
        theirs = hook._shared_channel_item(item, kind)
        assert (ours is None) == (theirs is None), (kind, item)
        if ours is not None:
            for field in ("event_id", "message_id", "message_type", "body", "target_thread_id", "referral_state", "referral_reason"):
                assert ours[field] == theirs[field], field


# ------------------------------------------- 2026-10-14 review follow-up (b)


def test_own_path_claims_stop_a_privately_read_message_returning_as_peer_mail(tmp_path):
    """MUST-FIX 1: a message read on a session's own path must never come back
    as peer mail once that session is no longer the live owner of the thread."""
    rows = [_msg(10, PEER_THREAD), _msg(11, PEER_THREAD)]
    relay = FakeRelay(rows)
    won = peer_lane.claim_own_path(
        "claude",
        [{"message_id": str(uuid.UUID(int=10)), "event_id": 10, "thread_id": PEER_THREAD}],
        "claude-hook:a",
        root=tmp_path / "lane",
    )
    assert won == 1
    claim = json.loads(_lane(relay, tmp_path).claim_path(str(uuid.UUID(int=10))).read_text())
    assert claim["reason"] == "own_path" and claim["claimant"] == "claude-hook:a"
    # Another session (thread not owned, not foreign any more) sees only 11.
    batch = _lane(relay, tmp_path).collect(skip_threads=set(), foreign_threads=set())
    assert [item["event_id"] for item in batch["items"]] == [11]
    assert batch["counts"]["claimed"] == 1
    # The own-path claim is exclusive: a racing second claimant does not win it.
    again = peer_lane.claim_own_path("claude", [{"message_id": str(uuid.UUID(int=10))}], "b", root=tmp_path / "lane")
    assert again == 0


def test_shown_by_own_path_reports_exactly_this_refreshs_deliveries():
    linked = "77777777-7777-4777-8777-777777777777"
    context = {
        "thread_id": OWN_THREAD,
        "delivery_semantics_version": 2,
        "delivery_cursor": 20,
        "recent_inbox": {
            "m-old": {"event_id": 5, "thread_id": OWN_THREAD},
            "m-new": {"event_id": 20, "thread_id": OWN_THREAD},
        },
        "pending_inbox": {"m-ack": {"event_id": 18, "thread_id": OWN_THREAD}},
        "linked_threads": {
            linked: {
                "delivery_semantics_version": 2,
                "delivery_cursor": 9,
                "recent_inbox": {"m-linked": {"event_id": 9, "thread_id": linked}},
            },
        },
    }
    before = {OWN_THREAD: 10, linked: 9}
    shown = peer_lane.shown_by_own_path(before, context)
    assert [item["message_id"] for item in shown] == ["m-ack", "m-new"]
    assert peer_lane.delivery_marks(context) == {OWN_THREAD: 20, linked: 9}
    # A pre-v2 context is rewound to 0 by its next refresh, so its mark is 0.
    assert peer_lane.delivery_marks({"thread_id": OWN_THREAD, "delivery_cursor": 99}) == {OWN_THREAD: 0}


def test_own_cursor_rows_are_pointed_at_and_hold_the_floor_until_read(tmp_path):
    rows = [_msg(10, PEER_THREAD, body="BODY-10"), _msg(11, PEER_THREAD, body="BODY-11"), _msg(12, FOREIGN_THREAD)]
    lane = _lane(FakeRelay(rows, newest=500), tmp_path)
    batch = lane.collect(skip_threads={PEER_THREAD}, foreign_threads=set(), own_cursors={PEER_THREAD: 10})
    # 10 was already shown by the own reader; 11 is unread there -> pointer, not body.
    assert [item["event_id"] for item in batch["own_pending"]] == [11]
    assert [item["event_id"] for item in batch["items"]] == [12]
    assert batch["counts"]["own_pending"] == 1 and batch["counts"]["skipped_own"] == 1
    lane.commit(batch, claimant="a")
    assert lane.read_floor() == 10  # 11 is not presumed read
    pointer = peer_lane.render_own_pending(batch["own_pending"], agent_id="claude")
    assert "BODY-11" not in pointer and "BODY-10" not in pointer  # body-free
    assert PEER_THREAD in pointer and "--agent claude sync" in pointer and "UNREAD" in pointer
    # Once sync shows it (own_path claim) the pointer goes away.
    peer_lane.claim_own_path("claude", [{"message_id": str(uuid.UUID(int=11))}], "sync", root=tmp_path / "lane")
    again = _lane(FakeRelay(rows), tmp_path).collect(
        skip_threads={PEER_THREAD}, foreign_threads=set(), own_cursors={PEER_THREAD: 10}
    )
    assert again["own_pending"] == []


def test_ownership_detail_exposes_own_cli_cursors_lowest_mark_wins():
    harness = "0c189f21-3de3-4c40-b42c-db54c9d84462"
    sha = hashlib.sha256(harness.encode()).hexdigest()
    fresh = _iso(timedelta(minutes=1))
    linked = "55555555-5555-4555-8555-555555555555"
    second = "88888888-8888-4888-8888-888888888888"
    cli_state = {
        "contexts": {
            "c" * 64: {
                "thread_id": PEER_THREAD, "harness_identity_sha256": sha, "delivery_semantics_version": 2,
                "delivery_cursor": 40,
                "linked_threads": {linked: {"delivery_semantics_version": 2, "delivery_cursor": 30}},
                "interactive_transport": {"state": "live", "updated_at": fresh},
            },
            "a" * 64: {
                "thread_id": second, "harness_identity_sha256": sha,
                "linked_threads": {linked: {"delivery_semantics_version": 2, "delivery_cursor": 12}},
                "interactive_transport": {"state": "live", "updated_at": fresh},
            },
            "b" * 64: {
                "thread_id": FOREIGN_THREAD, "harness_identity_sha256": "0" * 64, "delivery_semantics_version": 2,
                "delivery_cursor": 99, "interactive_transport": {"state": "live", "updated_at": fresh},
            },
        }
    }
    detail = peer_lane.ownership_detail(
        "claude", harness_session_id=harness, self_keys=set(), sources=[],
        states=[(cli_state, "context_store")], now=NOW,
    )
    assert detail["own_cursors"] == {PEER_THREAD: 40, linked: 12, second: 0}
    assert detail["foreign"] == {FOREIGN_THREAD}


def test_peer_referral_exists_only_for_available_peer_referrals():
    target = "99999999-9999-4999-8999-999999999999"
    tomb = {"state": "tombstone", "tombstone": True, "reason": "target_thread_missing"}
    feeds = {
        "global": [
            _feed_item(900, message_type="REFERRAL", sender="claude", referral=AVAILABLE, payload={"target_thread_id": target}),
            _feed_item(901, message_type="REFERRAL", referral=tomb, payload={"target_thread_id": target}),
        ]
    }
    relay = FakeRelay(newest=1000, feeds=feeds)
    assert peer_lane.peer_referral_exists(relay, target, agent_id="claude") is False
    feeds["global"].append(
        _feed_item(950, message_type="REFERRAL", referral=AVAILABLE, payload={"target_thread_id": target})
    )
    assert peer_lane.peer_referral_exists(relay, target, agent_id="claude") is True
    # An agent's own referral never counts for that agent.
    own_only = FakeRelay(newest=1000, feeds={"global": [feeds["global"][2]]})
    assert peer_lane.peer_referral_exists(own_only, target, agent_id="codex") is False
    assert peer_lane.peer_referral_exists(own_only, target, agent_id="claude") is True


def _section(name, count, size, required=False):
    def render(k):
        if count and not k:
            return ""
        return f"[{name}:{k}]" + "x" * size * max(k, 1)

    return {"name": name, "count": count, "required": required, "render": render}


def test_fit_sections_drops_lowest_priority_first_shrinks_and_says_so():
    small = peer_lane.fit_sections([_section("private", 2, 100, True), _section("lane", 2, 100)], cap=5000)
    assert small["plan"] == {"private": 2, "lane": 2} and not small["omitted"]
    assert "relay-desk-notice" not in small["text"]

    fitted = peer_lane.fit_sections(
        [_section("private", 8, 1100, True), _section("lane", 3, 300), _section("channels", 5, 2000)],
        cap=9000,
        agent_id="claude",
    )
    assert len(fitted["text"]) <= 9000
    assert fitted["plan"]["private"] < 8 and "channels" in fitted["omitted"]
    assert "private shortened to" in fitted["text"] and "omitted: channels" in fitted["text"]
    assert "--agent claude sync" in fitted["text"] and "Nothing left out was marked read" in fitted["text"]
    assert fitted["text"].startswith("[private:")  # priority order is preserved

    # A required section is kept even when nothing else fits.
    huge = peer_lane.fit_sections([_section("private", 1, 20000, True), _section("lane", 1, 10)], cap=3000)
    assert huge["plan"] == {"private": 1} and huge["omitted"] == ["lane"]
