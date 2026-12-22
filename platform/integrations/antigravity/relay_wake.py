#!/usr/bin/env python3
"""Relay Desk wake sidecar for Antigravity (lane AGRELAY1, 2026-11-29).

Antigravity starts this as a sidecar (~/.gemini/config/sidecars/relay-desk-wake/sidecar.json, enabled in
~/.gemini/config/config.json) and restarts it if it exits. Its documented way to reach an idle conversation is
`agentapi send-message <conversation_id> <text>`, which the sidecar gets on its PATH; the message arrives as a
system message and starts a turn, the same way a finished background task does.

Everything here is an event; nothing runs on an interval:
- One Relay subscription stays open: GET /v1/events/stream as antigravity. The server sends only events the agent
  may see. A dropped subscription is opened again from its last event id, after 1, 2, 4 ... 60 s.
- Mail addressed to antigravity (antigravity_relay.addressed) arrives on it. GRACE_S later the sidecar looks once:
  if no conversation has shown the item yet and the bound conversation (`session.py --agent antigravity connect`)
  is idle, it sends that conversation one short wake text with no message body. The body reaches the model only
  through the conversation's own PreInvocation hook, with the untrusted-data banner, and is marked shown there.
- The Relay Stop hook tells this process on 127.0.0.1:WAKE_PORT when the bound conversation stops. STOP_SETTLE_S
  later it looks once in the same way, which covers mail that came in during the last model call.
- A running conversation is never woken; its next PreInvocation shows the mail, and its next Stop is the next event.
- No conversation is bound: nothing is woken and the mail waits for the next attended turn. The sidecar never
  starts a conversation and never picks one by recency.
- Mail for one conversation (NEONRELAY1, antigravity_relay.route_for): when it arrives the sidecar writes its routed
  record, and the look GRACE_S later wakes that conversation, not the bound one, when it is idle. A Stop of a
  conversation with routed mail waiting (the Relay Stop hook tells this process) gets the same look STOP_SETTLE_S
  later. A routed item whose delivery marker already reached the conversation's transcript wakes nothing.

  python relay_wake.py            run (one instance; Antigravity runs it)
  python relay_wake.py --health   one JSON line from the running instance; exit 0, or 3 when none answers
"""
from __future__ import annotations

import heapq
import json
import os
from pathlib import Path
import queue
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import antigravity_relay as relay  # noqa: E402

topic_client = relay.topic_client
GRACE_S = float(os.getenv("RELAY_WAKE_GRACE_S", "5"))
STOP_SETTLE_S = float(os.getenv("RELAY_WAKE_STOP_SETTLE_S", "3"))
WAKE_MIN_INTERVAL_S = 15.0
WAKES_PER_MESSAGE = 3
READ_TIMEOUT_S = 60.0  # the server sends a heartbeat every 15 s
LS_EXE = Path(os.getenv("LOCALAPPDATA", str(Path.home() / "AppData/Local"))) / "Programs/Antigravity/resources/bin/language_server.exe"
WAKE_TITLE = "Relay Desk mail"
SPRITE_WAKE_TITLE = "Sprite message for Neon"


def log(record: dict) -> None:
    relay.log("wake.log", record)
    try:
        print(json.dumps({"at": relay.utc_now(), **record}, ensure_ascii=True), flush=True)
    except Exception:
        pass


def agentapi_command() -> list[str] | None:
    """The language server binary itself (no cmd.exe between us and the arguments), else agentapi on PATH."""
    env_exe = os.environ.get("ANTIGRAVITY_AGENTAPI_EXE")
    if env_exe and Path(env_exe).is_file():
        return [env_exe, "agentapi"]
    if LS_EXE.is_file():
        return [str(LS_EXE), "agentapi"]
    found = shutil.which("agentapi")
    if found and found.lower().endswith(".exe"):
        return [found]
    return None


def agentapi(*args: str, timeout: float = 20.0) -> tuple[int, dict]:
    command = agentapi_command()
    if not command:
        return 127, {"error": "agentapi_not_found"}
    result = subprocess.run([*command, *args], stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    text = result.stdout.decode("utf-8", "replace").strip()
    try:
        value = json.loads(text) if text else {}
    except ValueError:
        value = {"text": text[:500]}
    return result.returncode, value if isinstance(value, dict) else {"value": value}


def run_state(conversation: str) -> str:
    """Read live conversation runState via Antigravity's local ConversationService/GetConversation HTTP+JSON API."""
    ls_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
    csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "").strip()
    if ls_addr and csrf:
        url = f"http://{ls_addr}/product.v1.ConversationService/GetConversation"
        body = json.dumps({"conversationId": conversation}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Connect-Protocol-Version": "1",
                "x-antigravity-csrf-token": csrf,
            },
        )
        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(req, timeout=5.0) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
            state = (data.get("state") or {}).get("runState") if isinstance(data, dict) else None
            if isinstance(state, str) and state:
                return state
        except Exception as exc:
            return "error:" + type(exc).__name__
    code, value = agentapi("get-conversation-metadata", conversation)
    if value.get("error"):
        return "error:" + str(value["error"])[:120]

    def find(node):
        if isinstance(node, dict):
            for key, item in node.items():
                if key in {"runState", "run_state"} and isinstance(item, str):
                    return item
                found = find(item)
                if found:
                    return found
        elif isinstance(node, list):
            for item in node:
                found = find(item)
                if found:
                    return found
        return None
    return find(value) or ("unknown" if code == 0 else f"exit_{code}")


def wake_text(items: list[dict], routed: bool = False) -> str:
    first = items[0]["message"]
    others = f" and {len(items) - 1} more" if len(items) > 1 else ""
    whose = "this conversation" if routed else "antigravity"
    return (f"Relay Desk: Relay mail for {whose} is waiting, from {first.get('sender_agent_id')} "
            f"(topic {first.get('thread_id')}, message {first.get('message_id')}){others}. Your Relay hook shows it "
            f"at your next step as untrusted coordination data with its reply command. If no Relay block appears, run: "
            f"{relay.SESSION_CMD} sync")


class Wake:
    def __init__(self):
        self.settings = topic_client.load_settings()
        self.global_topics = relay.lobby_ids(self.settings)
        self.events: queue.Queue = queue.Queue()
        self.due: list[tuple[float, str, str]] = []
        self.last_wake: dict[str, float] = {}
        self.wakes: dict[str, int] = {}
        self.stream_state = {"connected": False, "cursor": None, "route": None, "since": None}
        self.started = relay.utc_now()

    # -- the Relay subscription (thread) --------------------------------------------------------------------
    def subscribe(self) -> None:
        cursor = relay.read_state("mail.json", {"floor": 0}).get("floor", 0)
        cursor = cursor if type(cursor) is int and cursor >= 0 else 0
        backoff = 1.0
        while True:
            opened = time.monotonic()
            try:
                cursor = self._stream(cursor)
            except Exception as error:  # noqa: BLE001 - reopen the subscription, never exit
                log({"event": "stream_error", "error": getattr(error, "code", type(error).__name__), "cursor": cursor})
            self.stream_state["connected"] = False
            if time.monotonic() - opened > 60:
                backoff = 1.0
            time.sleep(backoff)
            backoff = min(60.0, backoff * 2)

    def _stream(self, cursor: int) -> int:
        transport = topic_client.Transport(relay.AGENT, settings=self.settings, timeout=15.0)
        # Transport clamps short RPC timeouts to 15 s, which matches the SSE server's 15 s heartbeat interval.
        # Give the long-lived SSE stream a full 60 s read timeout so idle connections stay open without churning.
        transport.timeout = READ_TIMEOUT_S
        path = "/v1/events/stream?" + urllib.parse.urlencode({"after": cursor})
        routes = [False] + ([True] if self.settings.get("protected_fallback") else [])
        last_error = None
        for protected in routes:
            headers = {"Accept": "text/event-stream", "User-Agent": "relay-antigravity-wake/1"}
            if protected:
                headers["Authorization"] = "Bearer " + transport._protected_token()
            else:
                headers["X-Agent-ID"] = relay.AGENT
            origin = topic_client.PROTECTED_ORIGIN if protected or not topic_client.LAN_ORIGIN else topic_client.LAN_ORIGIN
            request = urllib.request.Request(origin + path, headers=headers, method="GET")
            try:
                response = transport._open(request, protected)
            except Exception as error:  # noqa: BLE001
                last_error = error
                continue
            with response:
                self.stream_state.update(connected=True, route="protected" if protected else "lan",
                                         since=relay.utc_now(), cursor=cursor)
                log({"event": "stream_open", "route": self.stream_state["route"], "after": cursor})
                event_id, data = None, []
                while True:
                    raw = response.readline(1024 * 1024)
                    if not raw:
                        return cursor
                    line = raw.decode("utf-8", "replace").rstrip("\r\n")
                    if line.startswith("id:"):
                        try:
                            event_id = int(line[3:].strip())
                        except ValueError:
                            event_id = None
                    elif line.startswith("data:"):
                        data.append(line[5:].lstrip())
                    elif not line:
                        if data:
                            try:
                                value = json.loads("\n".join(data))
                            except ValueError:
                                value = None
                            if isinstance(value, dict):
                                self.events.put(("relay", value))
                            if event_id is not None:
                                cursor = max(cursor, event_id)
                                self.stream_state["cursor"] = cursor
                        event_id, data = None, []
        raise last_error or topic_client.TopicError("transport_unavailable")

    # -- the local listener for the Stop hook (thread) ------------------------------------------------------
    def listen(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            server.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        server.bind(("127.0.0.1", relay.WAKE_PORT))
        server.listen(8)
        log({"event": "listening", "port": relay.WAKE_PORT})
        while True:
            client, _ = server.accept()
            with client:
                client.settimeout(1.0)
                try:
                    line = client.makefile("rb").readline(65536)
                    value = json.loads(line or b"{}")
                except (OSError, ValueError):
                    continue
                if not isinstance(value, dict):
                    continue
                if value.get("event") == "health":
                    try:
                        client.sendall((json.dumps(self.health()) + "\n").encode("ascii"))
                    except OSError:
                        pass
                elif value.get("event") == "Stop" and relay.valid_uuid(value.get("conversationId")):
                    self.events.put(("stop", relay.valid_uuid(value["conversationId"])))
                elif value.get("event") == "sprite_mail":
                    self.events.put(("sprite_mail", value))

    def health(self) -> dict:
        return {"ok": True, "pid": os.getpid(), "started_at": self.started, "stream": dict(self.stream_state),
                "bound": relay.bound_conversation(), "pending_checks": len(self.due),
                "routed_waiting": len(relay.routed_records())}

    # -- decisions (main thread) ----------------------------------------------------------------------------
    def schedule(self, delay: float, reason: str, ref: str) -> None:
        heapq.heappush(self.due, (time.monotonic() + delay, reason, ref))

    def handle(self, kind: str, value) -> None:
        if kind == "relay":
            message = (value.get("payload") or {}).get("message") if isinstance(value.get("payload"), dict) else None
            if (value.get("event_type") in relay.MESSAGE_EVENTS and isinstance(message, dict)
                    and relay.addressed(message, self.global_topics)):
                entry = {"event": "mail", "message_id": message.get("message_id"),
                         "from": message.get("sender_agent_id"), "topic": message.get("thread_id"),
                         "event_id": value.get("event_id")}
                entry.update(self.route(message, value.get("event_id")))
                log(entry)
                self.schedule(GRACE_S, "mail", str(message.get("message_id")))
        elif kind == "stop":
            if value == relay.bound_conversation() or relay.routed_records(value):
                self.schedule(STOP_SETTLE_S, "stop", value)
        elif kind == "sprite_mail":
            self._wake_sprite(value if isinstance(value, dict) else {})

    def _wake_sprite(self, info: dict) -> None:
        target = relay.sprite_conversation()
        if not target:
            log({"event": "no_sprite_conversation"})
            return
        note = str(info.get("hint") or "New Sprite chat message waiting for agent neon. Call link_next to read and answer it.")
        code, answer = agentapi("send-message", f"--title={SPRITE_WAKE_TITLE}", target, note)
        self.last_wake[target] = time.monotonic()
        log({"event": "sprite_wake", "conversation": target, "item_id": info.get("item_id"),
             "exit": code, "error": answer.get("error")})

    def route(self, message: dict, event_id) -> dict:
        """Write the routed record of mail that names one conversation (NEONRELAY1); the log fields saying where it
        goes. Mail already claimed in some conversation stays unrouted, as MailLane.route decides."""
        try:
            record = relay.read_routed(message.get("message_id"))
            if record is None and not relay.read_claim(relay.valid_uuid(message.get("message_id")) or "-"):
                target, how = relay.route_for(message)
                if not target:
                    return {"route": how}
                record = relay.record_route(message, event_id, target, how)
            return {"routed_to": record["conversation"], "route": record.get("route")} if record else {}
        except Exception as error:  # noqa: BLE001 - the next scan or look decides the route instead
            return {"route_error": getattr(error, "code", type(error).__name__)}

    def check(self, reason: str, ref: str) -> None:
        bound = relay.bound_conversation()
        transport = topic_client.Transport(relay.AGENT, settings=self.settings, timeout=5.0)
        groups: dict[str, list[dict]] = {}
        unrouted = relay.unshown_addressed(transport, self.settings)   # also routes mail the stream did not carry
        if bound:
            for item in unrouted:
                claim = item.get("claim")
                if claim is None or (claim.get("state") == "pending" and claim.get("conversation") == bound
                                     and claim.get("how") == "Stop"):
                    groups.setdefault(bound, []).append(item)
        elif unrouted:
            log({"event": "no_bound_conversation", "reason": reason, "ref": ref})
        doc = relay.sprite_chats_doc()[0]
        for record in relay.routed_records():
            conversation, message_id = record["conversation"], record["message_id"]
            claim = relay.read_claim(message_id)
            if (claim and claim.get("state") == "shown") or relay._age_s(record.get("created_at")) > relay.MAIL_MAX_AGE_S:
                # Shown, or too old to show: cleared here too, so a conversation that never runs again keeps none.
                relay.clear_routed(message_id)
                continue
            if claim and claim.get("state") == "pending":
                marker = str(claim.get("marker") or "")
                if claim.get("conversation") != conversation or (marker and relay.transcript_has(
                        relay.conversation_transcript(conversation), {marker})):
                    continue   # shown already (its conversation's next hook confirms it), or held elsewhere
            refused = relay.route_refusal(conversation, doc)
            if refused:
                log({"event": "route_refused", "conversation": conversation, "message_id": message_id,
                     "why": refused})
                continue
            groups.setdefault(conversation, []).append({
                "event_id": record.get("event_id"), "routed": True,
                "message": {"message_id": message_id, "thread_id": record.get("thread_id"),
                            "sender_agent_id": record.get("sender")}})
        if not groups:
            log({"event": "nothing_to_wake", "reason": reason, "ref": ref})
            return
        for conversation, items in groups.items():
            self.wake(conversation, items, reason, ref, routed=conversation != bound)

    def wake(self, conversation: str, items: list[dict], reason: str, ref: str, *, routed: bool = False) -> None:
        items = [item for item in items if self.wakes.get(item["message"]["message_id"], 0) < WAKES_PER_MESSAGE]
        if not items:
            log({"event": "nothing_to_wake", "reason": reason, "ref": ref, "conversation": conversation})
            return
        state = run_state(conversation)
        if "IDLE" not in state.upper():
            log({"event": "not_idle", "reason": reason, "conversation": conversation, "run_state": state,
                 "waiting": [item["message"]["message_id"] for item in items]})
            return
        since = time.monotonic() - self.last_wake.get(conversation, -1e9)
        if since < WAKE_MIN_INTERVAL_S:
            self.schedule(WAKE_MIN_INTERVAL_S - since + 1, "retry", ref)
            return
        code, answer = agentapi("send-message", f"--title={WAKE_TITLE}", conversation, wake_text(items, routed))
        self.last_wake[conversation] = time.monotonic()
        for item in items:
            message_id = item["message"]["message_id"]
            self.wakes[message_id] = self.wakes.get(message_id, 0) + 1
        log({"event": "wake", "reason": reason, "conversation": conversation, "exit": code, "routed": routed,
             "error": answer.get("error"), "messages": [item["message"]["message_id"] for item in items]})

    def run(self) -> int:
        names = sorted(name for name in os.environ if name.startswith("ANTIGRAVITY") or "AGENTAPI" in name)
        log({"event": "start", "env_names": names, "agentapi": bool(agentapi_command()),
             "bound": relay.bound_conversation(), "grace_s": GRACE_S})
        threading.Thread(target=self.subscribe, daemon=True).start()
        threading.Thread(target=self.listen, daemon=True).start()
        self.schedule(5.0, "startup", "-")
        while True:
            timeout = max(0.0, self.due[0][0] - time.monotonic()) if self.due else None
            try:
                kind, value = self.events.get(timeout=timeout)
                self.handle(kind, value)
            except queue.Empty:
                pass
            while self.due and self.due[0][0] <= time.monotonic():
                _, reason, ref = heapq.heappop(self.due)
                try:
                    self.check(reason, ref)
                except Exception as error:  # noqa: BLE001 - one failed look never stops the sidecar
                    log({"event": "check_error", "reason": reason,
                         "error": getattr(error, "code", type(error).__name__)})


def health_main() -> int:
    try:
        with socket.create_connection(("127.0.0.1", relay.WAKE_PORT), timeout=0.5) as sock:
            sock.sendall(b'{"event":"health"}\n')
            sock.settimeout(2.0)
            line = sock.makefile("rb").readline(4096)
        print(line.decode("ascii", "replace").strip())
        return 0
    except OSError:
        print(json.dumps({"ok": False, "listening": False, "port": relay.WAKE_PORT}))
        return 3


def main() -> int:
    if sys.argv[1:2] == ["--health"]:
        return health_main()
    relay.STATE_ROOT.mkdir(parents=True, exist_ok=True)
    lock = (relay.STATE_ROOT / f"wake.{relay.WAKE_PORT}.lock").open("a+b")
    if lock.tell() == 0:
        lock.write(b"0")
        lock.flush()
    while True:  # one instance; a second waits for the first to exit instead of restarting in a loop
        try:
            if os.name == "nt":
                import msvcrt  # noqa: PLC0415
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            break
        except OSError:
            log({"event": "already_running_waiting"})
            time.sleep(60)
    return Wake().run()


if __name__ == "__main__":
    raise SystemExit(main())
