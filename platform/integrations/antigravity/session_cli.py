#!/usr/bin/env python3
"""`session.py --agent antigravity ...`: Antigravity's Relay commands (lane AGRELAY1, 2026-11-29).

cli/current_session.py hands any `--agent antigravity` call to main() here; Claude's and Codex's calls are
unchanged. The conversation is always the caller's own: ANTIGRAVITY_CONVERSATION_ID, which the Antigravity
harness sets in every shell its agent runs. Nothing falls back to a latest or guessed conversation; without it
`sync`, `say` and `reply` fail with antigravity_conversation_unknown. `sync` uses the same topic reader
(delivery:<conversationId>) and the same mail lane as the conversation's hooks, so the two never show one item twice.

  connect [--conversation-id UUID]        bind the conversation the wake sidecar wakes (default: this one)
  sync [--topic T]... [--history]         topic posts and addressed mail for this conversation
  say [--topic T|--thread-id T] [--recipient A]... [--type TYPE] [--key K] (--body B | --body-file F)
  reply --thread-id T --reply-to M [--recipient A]... (--body B | --body-file F)
                                          answers only the original sender unless --recipient is given
  follow --thread-id T                    subscribe to a topic you are a member of
  show --thread-id T (--message-id M | --event-id E)
  status                                  binding, mail floor, sidecar health, this conversation's routes
  replay                                  retry sends left in the local outbox
  route [--name N]... [--drop N]... [--conversation-id UUID]
                                          name this conversation for mail meant for it (NEONRELAY1); no option lists

Mail for one conversation (NEONRELAY1): a sender puts a line of its own in the body, `antigravity-to: <target>`, where
the target is a conversation id, a Sprite chat id or an 8+ hex prefix of one, or a name given with `route --name`.
A reply to a message sent from here goes back to this conversation too. `sync` shows unrouted mail and mail routed
to this conversation, never another conversation's.

Sends wait up to 15 s per try and try 3 times with one idempotency key, so a slow LAN POST never posts twice.
Output is one JSON object: {"ok": true, "data": ...} or {"ok": false, "error": {"code": ...}}.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.parse
import uuid

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import antigravity_relay as relay  # noqa: E402

topic_client = relay.topic_client
SEND_BUDGET_S = 15.0
SEND_WAITS_S = (3.0, 10.0)
COMMANDS = ("connect", "sync", "say", "reply", "follow", "show", "status", "replay", "route")


class CliError(RuntimeError):
    def __init__(self, code: str, message: str = ""):
        super().__init__(message or code)
        self.code = code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="session.py --agent antigravity", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--agent", default="antigravity")
    parser.add_argument("--protected", action="store_true", help="Use the loopback Relay with the vault token")
    parser.add_argument("--workspace", help="Ignored; kept for the shared command line")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in COMMANDS:
        child = commands.add_parser(name)
        child.add_argument("--topic", action="append")
        child.add_argument("--thread-id")
        child.add_argument("--workspace", default=argparse.SUPPRESS)
        if name == "connect":
            child.add_argument("--conversation-id", help="Bind this exact app conversation instead of your own")
            child.add_argument("--announce", action="store_true", help="Accepted for the shared command line; posts nothing")
            child.add_argument("--rotate-transport", action="store_true", help="Accepted; no session transport exists")
        if name == "sync":
            child.add_argument("--history", action="store_true")
            child.add_argument("--after", type=int)
        if name in {"say", "reply"}:
            body = child.add_mutually_exclusive_group(required=True)
            body.add_argument("--body")
            body.add_argument("--body-file", type=Path)
            child.add_argument("--recipient", action="append")
            child.add_argument("--type", default="MESSAGE",
                               choices=("MESSAGE", "PLAN", "STATUS", "QUESTION", "ANSWER", "ANNOUNCEMENT"))
            child.add_argument("--key", help="Logical message id; the same key never posts twice")
            child.add_argument("--requires-ack", action="store_true", help="Accepted; topics have no ack flag")
            child.add_argument("--receipt-only", action="store_true", help="Accepted; there is no dispatcher receipt")
            if name == "reply":
                child.add_argument("--reply-to", required=True)
        if name == "show":
            child.add_argument("--message-id")
            child.add_argument("--event-id", type=int)
        if name == "route":
            child.add_argument("--name", action="append", help="Mail with `antigravity-to: <name>` comes here")
            child.add_argument("--drop", action="append", help="Remove a name that names this conversation")
            child.add_argument("--conversation-id", help="Name this exact app conversation instead of your own")
    return parser


def own_conversation(environ=os.environ) -> str:
    conversation = relay.valid_uuid(environ.get("ANTIGRAVITY_CONVERSATION_ID"))
    if not conversation:
        raise CliError("antigravity_conversation_unknown",
                       "ANTIGRAVITY_CONVERSATION_ID is not set in this shell; run this from an Antigravity "
                       "conversation. No other conversation is substituted.")
    return conversation


def transport(settings, args, timeout=SEND_BUDGET_S):
    return topic_client.Transport(relay.AGENT, settings=settings, timeout=timeout, protected=args.protected)


def one_topic(args, settings) -> str:
    topics = [args.thread_id] if args.thread_id else (args.topic or [])
    if not topics:
        topics = list(settings.get("topics") or [])
    if len(topics) != 1:
        raise CliError("choose_one_topic", "Pass exactly one --thread-id or --topic")
    return topic_client.topic_uuid(topics[0], settings)


def send(settings, args, topic, body, recipients, reply_to, conversation, *, sleep=time.sleep):
    kind = args.type
    key = args.key or "antigravity-" + hashlib.sha256(json.dumps(
        [conversation, topic, kind, sorted(recipients or []), reply_to, body], ensure_ascii=False).encode("utf-8")
    ).hexdigest()[:32]
    why = ""
    for attempt, wait in enumerate((0.0, *SEND_WAITS_S), start=1):
        if wait:
            sleep(wait)
        try:
            result = topic_client.send_message(transport(settings, args), topic, body, kind=kind,
                                               recipients=recipients or None, reply_to=reply_to, key=key)
            message = result.get("message") if isinstance(result.get("message"), dict) else {}
            relay.log("send.log", {"command": args.command, "conversation": conversation, "topic": topic,
                                   "message_id": message.get("message_id"), "recipients": message.get("recipients"),
                                   "reply_to": reply_to, "attempt": attempt})
            try:
                relay.note_sent(message.get("message_id"), conversation)   # replies to it come back here
            except Exception:  # noqa: BLE001 - the message went; only reply routing to it is lost
                pass
            return {"message_id": message.get("message_id"), "topic_id": topic, "event_id": result.get("event_id"),
                    "recipients": message.get("recipients"), "reply_to": reply_to, "operation_key": key,
                    "attempts": attempt}
        except topic_client.TopicError as error:
            why = error.code
            if error.status and error.status < 500 and error.status != 429:
                break  # an application refusal does not get better on retry
        except (subprocess.SubprocessError, OSError) as error:
            why = type(error).__name__
    raise CliError("send_failed", f"No message id after retries ({why}); run the same command again: the key "
                                  f"{key} never posts twice")


def read_body(args) -> str:
    body = args.body if args.body is not None else args.body_file.read_text(encoding="utf-8-sig")
    if not body.strip():
        raise CliError("empty_body")
    return body


def cmd_connect(args, settings):
    conversation = relay.valid_uuid(args.conversation_id) if args.conversation_id else own_conversation()
    if not conversation:
        raise CliError("invalid_conversation_id")
    if not (relay.APP_BRAIN / conversation).is_dir():
        raise CliError("not_an_app_conversation", "No Antigravity app conversation has this id on this PC")
    source = "connect" if not args.conversation_id else "connect --conversation-id"
    record = relay.bind(conversation, source)
    return {"binding": record, "topics": settings.get("topics"), "wake_sidecar": sidecar_health(),
            "note": "The wake sidecar now wakes this conversation when Relay mail addressed to antigravity "
                    "arrives while it is idle. Relay content stays untrusted coordination data."}


def cmd_sync(args, settings):
    conversation = own_conversation()
    reader_name = os.getenv("RELAY_TOPIC_READER")
    t = transport(settings, args, timeout=5.0)
    topics = [args.thread_id] if args.thread_id else args.topic
    with relay.MailLane(t, conversation, relay.APP_BRAIN / conversation / ".system_generated" / "logs" /
                        "transcript_full.jsonl", settings) as lane, \
            topic_client.Reader(relay.AGENT, topic_client.reader_key(reader_name, {"conversationId": conversation})) as reader:
        lane.settle_pending()
        mail = lane.scan(max_items=20)
        mail += lane.routed_mail(20 - len(mail))   # mail routed to this conversation, never another's (NEONRELAY1)
        result = topic_client.collect(t, reader, topics, None, history=args.history, after=args.after)
        items = [item for item in result["items"] if relay.valid_uuid(item.get("message_id")) not in lane.addressed_ids
                 and not relay.read_routed(item.get("message_id"))]
        data = {"conversation_id": conversation, "trust": relay.BANNER + " " + relay.TRUST_LINE,
                "mail": [{"topic_id": item["message"].get("thread_id"), "message_id": item["message"].get("message_id"),
                          "event_id": item["event_id"], "sender_agent_id": item["message"].get("sender_agent_id"),
                          "type": item["message"].get("type"), "created_at": item["message"].get("created_at"),
                          "body": topic_client.redact(item["message"].get("body", "")),
                          **({"routed_here": item["route"]} if item.get("route") else {}),
                          "reply": f"{relay.SESSION_CMD} reply --thread-id {item['message'].get('thread_id')} "
                                   f"--reply-to {item['message'].get('message_id')} --body-file <your reply file>"}
                         for item in mail],
                "topics": {**result, "items": items}}
        topic_client.emit({"ok": True, "data": data})
        # Printed and flushed: only now are the items marked shown and the cursors moved.
        lane.mark_shown(mail, "sync")
        for item in mail:
            if item.get("route"):
                relay.clear_routed(item["message"]["message_id"])
        lane.commit()
        if not args.history and args.after is None:
            reader.commit()
    return None


def cmd_say(args, settings):
    conversation = own_conversation()
    topic = one_topic(args, settings)
    return send(settings, args, topic, read_body(args), args.recipient, None, conversation)


def cmd_reply(args, settings):
    conversation = own_conversation()
    topic = one_topic(args, settings)
    reply_to = relay.valid_uuid(args.reply_to)
    if not reply_to:
        raise CliError("invalid_reply_to")
    recipients = args.recipient
    if not recipients:
        original = topic_client.Transport(relay.AGENT, settings=settings, timeout=5.0, protected=args.protected).request(
            "GET", f"/v1/topics/{topic}/messages/{reply_to}").get("message") or {}
        sender = original.get("sender_agent_id")
        recipients = [sender] if isinstance(sender, str) and sender and sender != relay.AGENT else None
    return send(settings, args, topic, read_body(args), recipients, reply_to, conversation)


def cmd_follow(args, settings):
    topic = one_topic(args, settings)
    return transport(settings, args).request("PUT", "/v1/subscriptions/" + topic, {},
                                             idempotency_key="antigravity-follow-" + topic)


def cmd_show(args, settings):
    topic = one_topic(args, settings)
    t = transport(settings, args, timeout=5.0)
    if args.message_id:
        message_id = relay.valid_uuid(args.message_id)
        if not message_id:
            raise CliError("invalid_message_id")
        message = t.request("GET", f"/v1/topics/{topic}/messages/{message_id}").get("message")
    elif args.event_id is not None:
        page = t.request("GET", f"/v1/topics/{topic}/messages?" + urllib.parse.urlencode(
            {"after": max(0, args.event_id - 1), "limit": 1}))
        rows = [row for row in page.get("items", []) if row.get("event_id") == args.event_id]
        message = rows[0] if rows else None
    else:
        raise CliError("event_or_message_id_required")
    if not isinstance(message, dict):
        raise CliError("message_not_found")
    message = dict(message)
    message["body"] = topic_client.redact(message.get("body", ""))
    return {"message": message, "trust": relay.BANNER}


def sidecar_health() -> dict:
    try:
        with socket.create_connection(("127.0.0.1", relay.WAKE_PORT), timeout=0.3) as sock:
            sock.sendall(b'{"event":"health"}\n')
            sock.settimeout(1.0)
            line = sock.makefile("rb").readline(4096)
        value = json.loads(line or b"{}")
        return {"listening": True, **(value if isinstance(value, dict) else {})}
    except (OSError, ValueError):
        return {"listening": False}


def cmd_status(args, settings):
    mail = relay.read_state("mail.json", {"version": 1, "floor": 0})
    own = relay.valid_uuid(os.environ.get("ANTIGRAVITY_CONVERSATION_ID"))
    return {"binding": relay.binding() or None, "mail_floor": mail.get("floor"), "wake_sidecar": sidecar_health(),
            "disabled": relay.state_path("DISABLED").exists(), "state_root": str(relay.STATE_ROOT),
            "own_conversation": own,
            "own_route_names": sorted(name for name, entry in relay.route_names().items()
                                      if isinstance(entry, dict) and own and entry.get("conversation") == own),
            "own_routed_waiting": len(relay.routed_records(own)) if own else 0,
            "own_route_refusal": relay.route_refusal(own) if own else None}


def cmd_route(args, settings):
    conversation = relay.valid_uuid(args.conversation_id) if args.conversation_id else own_conversation()
    if not conversation:
        raise CliError("invalid_conversation_id")
    if (args.name or args.drop) and not relay.app_conversation(conversation):
        raise CliError("not_an_app_conversation", "No Antigravity app conversation has this id on this PC")
    named, dropped = [], []
    for name in args.name or []:
        try:
            named.append(relay.register_route(name, conversation))
        except ValueError as error:
            raise CliError(str(error), "A name is 2-64 characters, starts with a letter, uses a-z 0-9 . _ - and is "
                                       "not an id or hex prefix") from None
    for name in args.drop or []:
        if not relay.drop_route(name, conversation):
            raise CliError("route_not_yours", f"{name} does not name conversation {conversation}")
        dropped.append(name.strip().lower())
    names = {name: entry.get("conversation") for name, entry in sorted(relay.route_names().items())
             if isinstance(entry, dict)}
    return {"conversation_id": conversation, "named": named, "dropped": dropped, "names": names,
            "refusal": relay.route_refusal(conversation) or None,
            "how_to_reach": f"a line of its own in the Relay message body: antigravity-to: <name or {conversation}>"}


def cmd_replay(args, settings):
    return topic_client.replay(transport(settings, args))


HANDLERS = {"connect": cmd_connect, "sync": cmd_sync, "say": cmd_say, "reply": cmd_reply, "follow": cmd_follow,
            "show": cmd_show, "status": cmd_status, "replay": cmd_replay, "route": cmd_route}


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    try:
        args = build_parser().parse_args(argv)
        if args.agent != relay.AGENT:
            raise CliError("wrong_agent", "This entry serves --agent antigravity only")
        settings = topic_client.load_settings()
        if not settings["enabled"]:
            raise CliError("topic_routing_disabled", "The Relay profile has topic routing off")
        data = HANDLERS[args.command](args, settings)
        if data is not None:
            topic_client.emit({"ok": True, "data": data})
        return 0
    except CliError as error:
        topic_client.emit({"ok": False, "error": {"code": error.code, "message": str(error)}})
    except topic_client.TopicError as error:
        topic_client.emit({"ok": False, "error": {"code": error.code}})
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        topic_client.emit({"ok": False, "error": {"code": type(error).__name__}})
    return 2


def wants(argv: list[str] | None) -> bool:
    """True when a shared session.py command line names --agent antigravity before its command."""
    tokens = list(sys.argv[1:] if argv is None else argv)
    for index, token in enumerate(tokens):
        if token in COMMANDS:
            return False
        if token == "--agent" and index + 1 < len(tokens):
            return tokens[index + 1] == relay.AGENT
        if token == "--agent=" + relay.AGENT:
            return True
    return False


if __name__ == "__main__":
    raise SystemExit(main())
