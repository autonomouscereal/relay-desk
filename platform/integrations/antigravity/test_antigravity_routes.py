"""Mail for one Antigravity conversation (NEONRELAY1, SW-1969, 2026-12-18).

Neon works in many conversations at once, one per Sprite chat. Before this lane, mail addressed to antigravity reached
only the bound conversation: antigravity_relay.attended() skips every Sprite conversation, and relay_wake wakes only
binding.json's. These tests use the hook, the sidecar and the CLI through the entry points that existed before the
change (hook, Wake.handle/check, session_cli.main/send), so the behaviour tests fail on the old code by assertion;
the helper tests reach the new functions with getattr.
"""
from __future__ import annotations

import io
import json
from pathlib import Path
import sys
import time

import pytest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import antigravity_relay as relay  # noqa: E402
import relay_wake  # noqa: E402
import session_cli  # noqa: E402

CONV_BOUND = "11111111-1111-4111-8111-111111111111"   # the bound conversation, no Sprite chat
CONV_WORK = "22222222-2222-4222-8222-222222222222"    # an adult's Sprite chat, where a lane's work runs
CONV_OTHER = "33333333-3333-4333-8333-333333333333"   # another adult Sprite chat
CONV_KID = "44444444-4444-4444-8444-444444444444"     # a child's Sprite chat
CONV_CALL = "55555555-5555-4555-8555-555555555555"    # an adult's Sprite call
CHAT_WORK = "66666666-6666-5666-8666-666666666666"    # the Sprite chat id of CONV_WORK
TOPIC_LOBBY = "52468f63-fbb0-429e-a316-1d17607d3912"
TOPIC_PRIV = "77777777-7777-4777-8777-777777777777"
MSG_1 = "a1111111-1111-4111-8111-111111111111"
MSG_2 = "a2222222-2222-4222-8222-222222222222"
MSG_3 = "a3333333-3333-4333-8333-333333333333"
MSG_SENT = "a4444444-4444-4444-8444-444444444444"


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    brain = tmp_path / "brain"
    state = tmp_path / "state"
    monkeypatch.setattr(relay, "APP_BRAIN", brain)
    monkeypatch.setattr(relay, "STATE_ROOT", state)
    monkeypatch.setattr(relay.topic_client, "STATE_ROOT", tmp_path / "topic-client")
    monkeypatch.setattr(relay, "CONFIRM_GRACE_S", 0.0)
    for conversation in (CONV_BOUND, CONV_WORK, CONV_OTHER, CONV_KID, CONV_CALL):
        logs = brain / conversation / ".system_generated" / "logs"
        logs.mkdir(parents=True)
        (logs / "transcript.jsonl").write_text("", encoding="utf-8")
    state.mkdir()
    chats = {
        CHAT_WORK: {"conversation_id": CONV_WORK, "member_role": "adult", "is_call": False, "chat_key": CHAT_WORK},
        "chat-other": {"conversation_id": CONV_OTHER, "member_role": "admin", "is_call": False},
        "chat-kid": {"conversation_id": CONV_KID, "member_role": "child", "is_call": False},
        "chat-call": {"conversation_id": CONV_CALL, "member_role": "adult", "is_call": True},
    }
    (state / "sprite_chats.json").write_text(json.dumps({"version": 1, "chats": chats}), encoding="utf-8")
    (state / "sprite_conversations.idx").write_text(
        "\n".join((CONV_WORK, CONV_OTHER, CONV_KID, CONV_CALL)) + "\n", encoding="utf-8")
    relay.bind(CONV_BOUND, "test")
    return brain, state


class FakeTransport:
    def __init__(self, events=None):
        self.agent = "antigravity"
        self.events = list(events or [])
        self.calls: list[str] = []
        self.settings = {"enabled": True, "topics": [TOPIC_LOBBY], "resources": [],
                         "aliases": {"typed/global/lobby": TOPIC_LOBBY}, "protected_fallback": False}
        self.selection_cwd = None

    def request(self, method, path, body=None, *, idempotency_key=None, headers=None):
        self.calls.append(path)
        if path.startswith("/v1/events?"):
            after = 0
            for part in path.split("?", 1)[1].split("&"):
                if part.startswith("after="):
                    after = int(part.split("=", 1)[1])
            return {"events": [event for event in self.events if event["event_id"] > after]}
        if path.startswith("/v1/topics/") and "/messages/" in path:
            message_id = path.rsplit("/", 1)[1]
            for event in self.events:
                if event["payload"]["message"]["message_id"] == message_id:
                    return {"message": dict(event["payload"]["message"])}
            raise relay.topic_client.TopicError("not_found", 404)
        if path.startswith("/v1/topics/") and "/messages" in path:
            topic = path.split("/v1/topics/", 1)[1].split("/", 1)[0]
            return {"topic_id": topic, "items": [], "next_cursor": 0, "has_more": False}
        raise AssertionError(f"unexpected path: {method} {path}")


def mail(event_id, message_id, body, *, recipients=None, thread=TOPIC_PRIV, reply_to=None, sender="claude",
         created_at=None):
    return {"event_id": event_id, "event_type": "MESSAGE_POSTED", "payload": {"message": {
        "message_id": message_id, "thread_id": thread, "sender_agent_id": sender,
        "recipients": recipients if recipients is not None else ["antigravity"], "type": "MESSAGE", "body": body,
        "reply_to": reply_to, "created_at": created_at or relay.utc_now()}}}


def use(monkeypatch, fake):
    monkeypatch.setattr(relay.topic_client, "load_settings", lambda profile=None: fake.settings)
    monkeypatch.setattr(relay.topic_client, "Transport", lambda *a, **kw: fake)


def payload(brain, conversation, **extra):
    path = brain / conversation / ".system_generated" / "logs" / "transcript.jsonl"
    return {"conversationId": conversation, "transcriptPath": str(path), "lastUserInput": "go on", **extra}


def run_hook(event, value):
    out = io.StringIO()
    record = relay.hook(event, value, out)
    return record, json.loads(out.getvalue())


def injected(answer) -> str:
    return answer["injectSteps"][0]["systemMessage"]["systemMessage"] if answer else ""


def confirm(brain, conversation, marker):
    path = brain / conversation / ".system_generated" / "logs" / "transcript_full.jsonl"
    with path.open("a", encoding="utf-8") as stream:
        stream.write(f"injected (relay-desk-delivery:{marker})\n")


# --- the hook ------------------------------------------------------------------------------------------------------

def test_mail_naming_a_sprite_conversation_reaches_it_and_not_the_bound_one(isolated, monkeypatch):
    brain, state = isolated
    fake = FakeTransport([mail(301, MSG_1, f"antigravity-to: {CONV_WORK}\nStop before any docker rm on .222.")])
    use(monkeypatch, fake)

    record, answer = run_hook("PreInvocation", payload(brain, CONV_BOUND))
    assert "docker rm" not in injected(answer)
    assert record["mail"] == []
    assert relay.read_claim(MSG_1) is None
    assert relay.read_state("mail.json", {})["floor"] == 301   # routed mail never holds the floor back
    routed = json.loads((state / "routed" / f"{MSG_1}.json").read_text(encoding="utf-8"))
    assert routed["conversation"] == CONV_WORK and routed["route"] == "conversation"

    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    text = injected(answer)
    assert text.startswith(relay.BANNER)
    assert "Stop before any docker rm on .222." in text
    assert "the Sprite member's chat does not show it" in text
    assert f"message={MSG_1}" in text and "routed-here=conversation" in text
    assert record["mail"] == [MSG_1]
    claim = relay.read_claim(MSG_1)
    assert claim["state"] == "pending" and claim["conversation"] == CONV_WORK

    confirm(brain, CONV_WORK, record["marker"])
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert answer == {}
    assert record["confirmed"] == [MSG_1]
    assert relay.read_claim(MSG_1)["state"] == "shown"
    assert not (state / "routed" / f"{MSG_1}.json").exists()


def test_other_sprite_conversations_never_see_mail_routed_elsewhere(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(311, MSG_1, f"antigravity-to: {CONV_WORK}\nfor the DSV41 conversation")])
    use(monkeypatch, fake)
    run_hook("PreInvocation", payload(brain, CONV_BOUND))
    record, answer = run_hook("PreInvocation", payload(brain, CONV_OTHER))
    assert answer == {} and "mail" not in record
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert record["mail"] == [MSG_1]


def test_sprite_chat_prefix_and_a_registered_lane_name_route_mail(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport()
    use(monkeypatch, fake)
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", CONV_WORK)
    assert session_cli.main(["--agent", "antigravity", "route", "--name", "DSV41"]) == 0
    fake.events = [mail(321, MSG_1, f"antigravity-to: {CHAT_WORK[:8]}\nby the Sprite chat id"),
                   mail(322, MSG_2, "Context first.\nAntigravity-To: dsv41\nby the lane name")]
    run_hook("PreInvocation", payload(brain, CONV_BOUND))
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert record["mail"] == [MSG_1, MSG_2]
    assert "routed-here=prefix" in injected(answer) and "routed-here=name" in injected(answer)


def test_a_reply_to_a_message_a_conversation_sent_goes_back_to_it(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport()
    use(monkeypatch, fake)

    def send_message(transport, topic, body, **kw):
        return {"message": {"message_id": MSG_SENT, "recipients": ["claude"]}, "event_id": 330}
    monkeypatch.setattr(relay.topic_client, "send_message", send_message)

    class Args:
        command, type, key, protected = "say", "MESSAGE", None, False
    session_cli.send(fake.settings, Args, TOPIC_PRIV, "status from the DSV41 work", ["claude"], None, CONV_WORK)
    fake.events = [mail(331, MSG_1, "Answer: hold the rebuild.", reply_to=MSG_SENT)]
    record, answer = run_hook("PreInvocation", payload(brain, CONV_BOUND))
    assert record["mail"] == []
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert record["mail"] == [MSG_1] and "routed-here=reply" in injected(answer)


def test_child_and_call_chats_never_take_relay_mail(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(341, MSG_1, f"antigravity-to: {CONV_KID}\nfor a child's chat"),
                          mail(342, MSG_2, f"antigravity-to: {CONV_CALL}\nfor a call")])
    use(monkeypatch, fake)
    record, answer = run_hook("PreInvocation", payload(brain, CONV_BOUND))
    assert record["mail"] == [MSG_1, MSG_2]   # refused routes stay unrouted mail, for the bound conversation
    for conversation in (CONV_KID, CONV_CALL):
        fake.calls.clear()
        record, answer = run_hook("PreInvocation", payload(brain, conversation))
        assert answer == {} and fake.calls == []
    route_refusal = getattr(relay, "route_refusal")
    assert route_refusal(CONV_KID) == "sprite_role_child"
    assert route_refusal(CONV_CALL) == "sprite_call"
    assert route_refusal(CONV_WORK) == ""
    assert route_refusal(CONV_BOUND) == ""


def test_a_route_that_cannot_be_written_leaves_the_mail_for_the_bound_conversation(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(356, MSG_1, f"antigravity-to: {CONV_WORK}\nthe disk is full")])
    use(monkeypatch, fake)

    def full(*args, **kwargs):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(relay, "record_route", full)
    record, answer = run_hook("PreInvocation", payload(brain, CONV_BOUND))
    assert record["mail"] == [MSG_1] and "error" not in record
    assert record["fetch_errors"] == ["route_OSError"]


def test_route_roles_are_the_sprite_bridge_adult_roles():
    bridge = pytest.importorskip("sprite_neon_bridge")   # the Sprite bridge ships in the private tree only
    assert getattr(relay, "SPRITE_ROUTE_ROLES") == bridge.ADULT_ROLES
    assert not getattr(relay, "SPRITE_ROUTE_ROLES") & bridge.CHILD_ROLES


def test_sprite_conversation_with_nothing_routed_to_it_calls_nothing(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(351, MSG_1, "unrouted mail for the bound conversation")])
    made = []
    monkeypatch.setattr(relay.topic_client, "load_settings", lambda profile=None: made.append("settings") or fake.settings)
    monkeypatch.setattr(relay.topic_client, "Transport", lambda *a, **kw: made.append("transport") or fake)
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert answer == {} and made == [] and record["attended"] == "sprite_conversation"
    record, answer = run_hook("Stop", payload(brain, CONV_WORK, terminationReason="NO_TOOL_CALL"))
    assert answer == {} and made == []


def test_unrouted_mail_still_goes_to_the_bound_conversation_only(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(361, MSG_1, "for whichever Neon conversation is the inbox")])
    use(monkeypatch, fake)
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert answer == {}
    record, answer = run_hook("PreInvocation", payload(brain, CONV_BOUND))
    assert record["mail"] == [MSG_1] and "routed-here" not in injected(answer)


def test_lobby_broadcast_with_a_route_line_is_still_no_mail(isolated, monkeypatch):
    brain, state = isolated
    everyone = ["antigravity", "claude", "codex", "hermes", "grok", "relay-e2e"]
    fake = FakeTransport([mail(371, MSG_1, f"antigravity-to: {CONV_WORK}\nbroadcast", recipients=everyone,
                               thread=TOPIC_LOBBY)])
    use(monkeypatch, fake)
    run_hook("PreInvocation", payload(brain, CONV_BOUND))
    assert not (state / "routed" / f"{MSG_1}.json").exists()
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert answer == {}


def test_routed_mail_lost_before_the_transcript_is_offered_again(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(381, MSG_1, f"antigravity-to: {CONV_WORK}\nonce more")])
    use(monkeypatch, fake)
    run_hook("PreInvocation", payload(brain, CONV_BOUND))
    first, _ = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert first["mail"] == [MSG_1]
    again, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))   # the marker never reached the transcript
    assert again["released"] == [MSG_1] and again["mail"] == [MSG_1]
    assert f"(relay-desk-delivery:{again['marker']})" in injected(answer)


def test_stop_never_continues_a_sprite_turn_and_tells_the_sidecar(isolated, monkeypatch):
    brain, _ = isolated
    fake = FakeTransport([mail(391, MSG_1, f"antigravity-to: {CONV_WORK}\nwhile you were busy")])
    use(monkeypatch, fake)
    told = []
    monkeypatch.setattr(relay, "notify_wake", lambda event, conversation: told.append((event, conversation)) or True)
    run_hook("PreInvocation", payload(brain, CONV_BOUND))
    record, answer = run_hook("Stop", payload(brain, CONV_WORK, terminationReason="NO_TOOL_CALL"))
    assert answer == {}
    assert told == [("Stop", CONV_WORK)]


def test_expired_routed_mail_is_cleared_and_not_shown(isolated, monkeypatch):
    brain, state = isolated
    old = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 4 * 86400))
    message = mail(395, MSG_1, f"antigravity-to: {CONV_WORK}\nold", created_at=old)["payload"]["message"]
    getattr(relay, "record_route")(message, 395, CONV_WORK, "conversation")
    use(monkeypatch, FakeTransport([]))
    record, answer = run_hook("PreInvocation", payload(brain, CONV_WORK))
    assert answer == {} and record["routed_cleared"] == [MSG_1]
    assert not (state / "routed" / f"{MSG_1}.json").exists()


# --- the wake sidecar ------------------------------------------------------------------------------------------------

def sidecar(monkeypatch, fake, run_state="RUN_STATE_IDLE"):
    use(monkeypatch, fake)
    sent = []
    monkeypatch.setattr(relay_wake, "run_state", lambda conversation: run_state)
    monkeypatch.setattr(relay_wake, "agentapi", lambda *args, **kw: sent.append(args) or (0, {}))
    return relay_wake.Wake(), sent


def test_wake_sidecar_wakes_the_named_conversation_not_the_bound_one(isolated, monkeypatch):
    event = mail(401, MSG_1, f"antigravity-to: {CONV_WORK}\nDSV41: hold the kernel rebuild")
    fake = FakeTransport([event])
    wake, sent = sidecar(monkeypatch, fake)
    wake.handle("relay", event)
    wake.check("mail", MSG_1)
    assert [args[2] for args in sent] == [CONV_WORK]
    assert "Relay mail for this conversation" in sent[0][3] and "DSV41" not in sent[0][3]   # no body in a wake


def test_wake_sidecar_still_wakes_the_bound_conversation_for_unrouted_mail(isolated, monkeypatch):
    event = mail(411, MSG_1, "for antigravity")
    wake, sent = sidecar(monkeypatch, FakeTransport([event]))
    wake.handle("relay", event)
    wake.check("mail", MSG_1)
    assert [args[2] for args in sent] == [CONV_BOUND]


def test_wake_sidecar_leaves_a_conversation_whose_transcript_has_the_mail(isolated, monkeypatch):
    brain, _ = isolated
    event = mail(421, MSG_1, f"antigravity-to: {CONV_WORK}\nshown already")
    fake = FakeTransport([event])
    use(monkeypatch, fake)
    run_hook("PreInvocation", payload(brain, CONV_BOUND))
    record, _ = run_hook("PreInvocation", payload(brain, CONV_WORK))
    confirm(brain, CONV_WORK, record["marker"])
    wake, sent = sidecar(monkeypatch, fake)
    wake.check("stop", CONV_WORK)
    assert sent == []


def test_wake_sidecar_clears_expired_mail_of_a_conversation_that_never_runs_again(isolated, monkeypatch):
    _, state = isolated
    old = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 4 * 86400))
    message = mail(461, MSG_1, f"antigravity-to: {CONV_OTHER}\nold", created_at=old)["payload"]["message"]
    getattr(relay, "record_route")(message, 461, CONV_OTHER, "conversation")
    wake, sent = sidecar(monkeypatch, FakeTransport([]))
    wake.check("stop", CONV_BOUND)
    assert sent == []
    assert not (state / "routed" / f"{MSG_1}.json").exists()


def test_wake_sidecar_looks_again_when_a_conversation_with_routed_mail_stops(isolated, monkeypatch):
    event = mail(431, MSG_1, f"antigravity-to: {CONV_WORK}\nafter your turn")
    fake = FakeTransport([event])
    wake, sent = sidecar(monkeypatch, fake, run_state="RUN_STATE_RUNNING")
    wake.handle("relay", event)
    wake.check("mail", MSG_1)
    assert sent == []   # running: its next model call shows it, and its Stop is the next event
    wake.due.clear()
    wake.handle("stop", CONV_WORK)
    assert [reason for _, reason, _ in wake.due] == ["stop"]


# --- the CLI ---------------------------------------------------------------------------------------------------------

def test_sync_shows_own_routed_mail_and_never_another_conversations(isolated, monkeypatch, capsys):
    brain, state = isolated
    fake = FakeTransport([mail(441, MSG_1, f"antigravity-to: {CONV_WORK}\nfor work"),
                          mail(442, MSG_2, f"antigravity-to: {CONV_OTHER}\nfor the other chat"),
                          mail(443, MSG_3, "unrouted")])
    use(monkeypatch, fake)
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", CONV_WORK)
    assert session_cli.main(["--agent", "antigravity", "sync"]) == 0
    shown = {item["message_id"] for item in json.loads(capsys.readouterr().out)["data"]["mail"]}
    assert shown == {MSG_1, MSG_3}
    assert relay.read_claim(MSG_2) is None
    assert not (state / "routed" / f"{MSG_1}.json").exists()
    assert (state / "routed" / f"{MSG_2}.json").exists()


def test_route_names_refuse_ids_and_names_of_other_conversations(isolated, monkeypatch, capsys):
    use(monkeypatch, FakeTransport())
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", CONV_WORK)
    for bad in ("deadbeef", "x", "1abc", "has space"):
        assert session_cli.main(["--agent", "antigravity", "route", "--name", bad]) == 2
        assert json.loads(capsys.readouterr().out)["ok"] is False
    assert session_cli.main(["--agent", "antigravity", "route", "--name", "dsv41"]) == 0
    assert json.loads(capsys.readouterr().out)["data"]["names"] == {"dsv41": CONV_WORK}
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", CONV_OTHER)
    assert session_cli.main(["--agent", "antigravity", "route", "--drop", "dsv41"]) == 2
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "route_not_yours"


# --- helpers ---------------------------------------------------------------------------------------------------------

def test_route_line_must_be_a_line_of_its_own(isolated):
    address_value = getattr(relay, "address_value")
    assert address_value(f"antigravity-to: {CONV_WORK}\nbody") == CONV_WORK
    assert address_value("hello\r\n  ANTIGRAVITY-TO:\tDSV41  \r\nmore") == "dsv41"
    assert address_value("put antigravity-to: x in your notes") is None
    assert address_value(None) is None


def test_targets_resolve_exactly_or_not_at_all(isolated):
    resolve_target = getattr(relay, "resolve_target")
    assert resolve_target(CONV_WORK) == (CONV_WORK, "conversation")
    assert resolve_target(CHAT_WORK) == (CONV_WORK, "sprite_chat")
    assert resolve_target(CHAT_WORK[:8]) == (CONV_WORK, "prefix")
    assert resolve_target(CONV_OTHER[:8]) == (CONV_OTHER, "prefix")
    assert resolve_target("1234567") == (None, "address_unknown")      # under 8 hex characters
    assert resolve_target("99999999") == (None, "address_unknown")
    (relay.APP_BRAIN / "22222222-9999-4999-8999-999999999999").mkdir()
    assert resolve_target("22222222") == (None, "address_ambiguous")
    assert resolve_target("nobody") == (None, "address_unknown")


def test_unreadable_sprite_chats_refuse_every_route(isolated, monkeypatch):
    brain, state = isolated
    (state / "sprite_chats.json").write_text("{torn", encoding="utf-8")
    route_for = getattr(relay, "route_for")
    # With the Sprite file unreadable no conversation can be known to be no child's chat, so nothing is routed and the
    # mail stays unrouted, for the bound conversation (fail closed).
    assert route_for({"body": f"antigravity-to: {CONV_WORK}\nx"}) == (None, "sprite_chats_unreadable")
    assert route_for({"body": f"antigravity-to: {CONV_BOUND}\nx"}) == (None, "sprite_chats_unreadable")
    (state / "sprite_chats.json").unlink()
    (state / "sprite_conversations.idx").unlink()
    # A PC with no Sprite bridge at all: routes go to any app conversation.
    assert route_for({"body": f"antigravity-to: {CONV_BOUND}\nx"}) == (CONV_BOUND, "conversation")


def test_the_first_route_of_a_message_stands(isolated):
    record_route = getattr(relay, "record_route")
    message = mail(451, MSG_1, "x")["payload"]["message"]
    assert record_route(message, 451, CONV_WORK, "conversation")["conversation"] == CONV_WORK
    assert record_route(message, 451, CONV_OTHER, "name")["conversation"] == CONV_WORK
    assert [r["message_id"] for r in getattr(relay, "routed_records")(CONV_WORK)] == [MSG_1]
