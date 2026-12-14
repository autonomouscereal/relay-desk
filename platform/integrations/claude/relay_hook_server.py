"""Warm local endpoint for Claude Code's synchronous Relay hooks.

Claude Code's UserPromptSubmit, PreToolUse and PostToolUse Relay hooks used
to start Python, import the dispatcher and topic client, and only then make
their HTTPS call: 0.35 s on a quiet PC, about 1.1 s at 100% CPU, on every
prompt and twice per tool call. Here one long-lived process serves them as
Claude Code `type: "http"` hooks on 127.0.0.1.

Delivery is the same code path as native_profile_dispatch.py with topic
routing on: topic_client.hook_main(), the same reader key, the same file
lock, the same collect(). The response is written to the socket first, and
hook_main commits the reader cursor only after that write succeeds. Mail
that fails to send stays unread for the next hook. When this process is
down, Claude Code records a non-blocking hook error (the hooks set
onFailure "continue"), the cursor does not move, and the next served hook
delivers the mail.

Anything the in-process path cannot reproduce exactly runs the original
command (dispatcher + relay_hook.py) as a subprocess with the same stdin:
topic routing turned off in the profile, or a session that sets
RELAY_TOPIC_READER, RELAY_TOPICS or RELAY_RESOURCES (passed in headers).

  pythonw relay_hook_server.py            serve (single instance per port)
  python  relay_hook_server.py --ensure   start one if none answers (exit 0)
  python  relay_hook_server.py --health   one JSON line; exit 0 ok, 3 down

Only 127.0.0.1 is bound. Requests need Host 127.0.0.1:<port> and the header
X-Claude-Hook: relay, so a browser page cannot drive it (a custom header
forces a CORS preflight, which is never answered).
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
COMMON = HERE.parent / "common"
HOST = "127.0.0.1"
PORT = int(os.getenv("RELAY_HOOK_SERVER_PORT", "27841"))
PROFILE = Path(os.getenv("RELAY_HOOK_SERVER_PROFILE", str(Path.home() / ".relay-desk/native-http-profile.json")))
STATE_DIR = Path.home() / ".relay-desk/hook-server"
LOG_PATH = STATE_DIR / "relay_hook_server.log"
LOCK_PATH = STATE_DIR / f"relay_hook_server.{PORT}.lock"
PY = os.environ.get("RELAY_DESK_PYTHON", "").strip() or sys.executable
DISPATCHER = COMMON / "native_profile_dispatch.py"
RELAY_HOOK = HERE / "relay_hook.py"
EVENTS = frozenset({"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop", "SessionEnd"})
ENV_HEADERS = {"x-relay-topic-reader": "RELAY_TOPIC_READER", "x-relay-topics": "RELAY_TOPICS",
               "x-relay-resources": "RELAY_RESOURCES"}
MAX_BODY = 64 * 1024 * 1024
SOURCE_FILES = [HERE / "relay_hook_server.py", COMMON / "topic_client.py", COMMON / "native_profile_dispatch.py",
                COMMON / "lan_http.py"]


def legacy_command(event: str) -> list[str]:
    return [PY, "-B", str(DISPATCHER), "--profile", str(PROFILE), "--agent", "claude", "--",
            PY, str(RELAY_HOOK), "--event", event]


def log(record: dict) -> None:
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        record.setdefault("at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        record.setdefault("pid", os.getpid())
        with LOG_PATH.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n")
    except Exception:
        pass


class ResponseStream:
    """A text stream for topic_client.emit() whose write() is the HTTP reply.

    emit() raises when the write fails, so hook_main never commits the reader
    cursor for mail that did not leave this process.
    """

    def __init__(self, handler: "HookHandler"):
        self.handler = handler
        self.sent = False

    def write(self, text: str) -> int:
        if self.sent:
            raise OSError("second hook response")
        self.handler.reply(200, text.encode("utf-8"))
        self.sent = True
        return len(text)

    def flush(self) -> None:
        pass


class ProfileCache:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stamp = None
        self.value = None

    def get(self, dispatch) -> dict:
        info = PROFILE.stat()
        stamp = (info.st_mtime_ns, info.st_size)
        with self.lock:
            if stamp != self.stamp:
                self.value = dispatch.load_profile({"RELAY_DESK_NATIVE_PROFILE": str(PROFILE)})
                self.stamp = stamp
            return self.value


def take_lock(wait_s: float = 0.0):
    """The single-instance lock: an open, locked file handle, or None."""
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + wait_s
    while True:
        fd = os.open(str(LOCK_PATH), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            if os.name == "nt":
                import msvcrt  # noqa: PLC0415
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl  # noqa: PLC0415
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except OSError:
            os.close(fd)
            if time.monotonic() >= deadline:
                return None
            time.sleep(0.05)


def server_running() -> bool:
    fd = take_lock()
    if fd is None:
        return True
    os.close(fd)  # Closing the handle releases the lock.
    return False


class ExclusiveServer(ThreadingHTTPServer):
    """No SO_REUSEADDR: on Windows it lets a second socket bind the same port."""
    allow_reuse_address = False

    def server_bind(self):
        if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


class HookHandler(BaseHTTPRequestHandler):
    server_version = "relay-hook-server/1"
    protocol_version = "HTTP/1.1"
    timeout = 15  # Socket timeout: a stalled client cannot hold a thread.

    def log_message(self, format, *args):  # noqa: A002 - BaseHTTPRequestHandler API
        pass

    def reply(self, status: int, body: bytes = b"") -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        # One request per connection: no idle keep-alive thread outlives its
        # reply, so a restart's server_close() returns as soon as hooks finish.
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        if body:
            self.wfile.write(body)
        self.wfile.flush()

    def allowed(self) -> bool:
        host = (self.headers.get("Host") or "").strip().lower()
        return host in {f"127.0.0.1:{PORT}", f"localhost:{PORT}"} and self.headers.get("X-Claude-Hook") == "relay"

    def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler API
        if self.path == "/health":
            state = self.server.state
            self.reply(200, json.dumps({"ok": True, "pid": os.getpid(), "served": state["served"],
                                        "started_at": state["started_at"]}).encode("ascii"))
        else:
            self.reply(404)

    def do_OPTIONS(self):  # noqa: N802 - never grant a CORS preflight
        self.reply(403)

    def do_POST(self):  # noqa: N802 - BaseHTTPRequestHandler API
        started = time.monotonic()
        event = self.path.rsplit("/", 1)[-1] if self.path.startswith("/claude/") else ""
        if not self.allowed() or event not in EVENTS:
            self.reply(403)
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY:
            self.reply(413)
            return
        raw = self.rfile.read(length) if length else b""
        overrides = {env: self.headers.get(name, "") for name, env in ENV_HEADERS.items()
                     if self.headers.get(name, "").strip()}
        route = "in_process"
        payload = {}
        stream = ResponseStream(self)
        try:
            try:
                payload = json.loads(raw) if raw else {}
            except (ValueError, UnicodeDecodeError):
                payload = {}
            profile = self.server.profiles.get(self.server.dispatch)
            topic = (isinstance(profile.get("topic_routing"), dict) and profile.get("enabled") is True
                     and profile["topic_routing"].get("enabled") is True)
            if topic and not overrides:
                self.server.topic_client.hook_main("claude", event, payload if isinstance(payload, dict) else {},
                                                   profile=profile, stream=stream)
            else:
                route = "legacy_subprocess"
                self.run_legacy(event, raw, payload, overrides, stream)
        except Exception as error:  # noqa: BLE001 - a hook must never fail the harness
            route = "error:" + type(error).__name__
        if not stream.sent:
            try:
                self.reply(200)
            except OSError:
                pass
        state = self.server.state
        with state["lock"]:
            state["served"] += 1
        record = {"event": event, "route": route, "delivered": stream.sent, "bytes_in": len(raw),
                  "ms": round((time.monotonic() - started) * 1000, 1)}
        if overrides:
            record["overrides"] = sorted(overrides)  # names only, never values
            if isinstance(payload, dict) and isinstance(payload.get("session_id"), str):
                record["session_id"] = payload["session_id"]
        log(record)

    def run_legacy(self, event, raw, payload, overrides, stream) -> None:
        env = dict(os.environ)
        env.update(overrides)
        session = payload.get("session_id") if isinstance(payload, dict) else None
        if isinstance(session, str) and session:
            env["CLAUDE_CODE_SESSION_ID"] = session
        cwd = payload.get("cwd") if isinstance(payload, dict) else None
        result = subprocess.run(legacy_command(event), input=raw, capture_output=True, env=env, timeout=9,
                                cwd=cwd if isinstance(cwd, str) and os.path.isdir(cwd) else None,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        text = result.stdout.decode("utf-8", errors="replace").strip()
        if text:
            try:
                if isinstance(json.loads(text), dict):
                    stream.write(text + "\n")
            except ValueError:
                pass


def source_stamp():
    stamp = []
    for path in SOURCE_FILES:
        try:
            info = path.stat()
            stamp.append((info.st_mtime_ns, info.st_size))
        except OSError:
            stamp.append((0, 0))
    return tuple(stamp)


def spawn_detached(args: list[str]) -> None:
    exe = sys.executable
    windowless = Path(exe).with_name("pythonw.exe")
    if os.name == "nt" and windowless.exists():
        exe = str(windowless)
    flags = 0
    if os.name == "nt":
        flags = (getattr(subprocess, "DETACHED_PROCESS", 0x8) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x200)
                 | getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000))
    for extra in ((getattr(subprocess, "CREATE_BREAKAWAY_FROM_JOB", 0x01000000),) if os.name == "nt" else ()) + (0,):
        try:
            subprocess.Popen([exe, str(Path(__file__).resolve()), *args], cwd=str(HERE), stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True,
                             creationflags=flags | extra, start_new_session=os.name != "nt")
            return
        except OSError:
            continue


def answering(timeout: float = 0.5) -> dict | None:
    try:
        with socket.create_connection((HOST, PORT), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(f"GET /health HTTP/1.1\r\nHost: {HOST}:{PORT}\r\nConnection: close\r\n\r\n".encode())
            data = b""
            while b"\r\n\r\n" not in data or len(data) < 4096:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
        body = data.split(b"\r\n\r\n", 1)[1]
        return json.loads(body)
    except Exception:
        return None


def serve(takeover: bool = False) -> int:
    # One server per port. A duplicate start exits at once; a successor started
    # on a code change waits for its predecessor to let go of the lock.
    lock_fd = take_lock(30.0 if takeover else 0.0)
    if lock_fd is None:
        return 0
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    try:
        sys.stderr = open(STATE_DIR / "relay_hook_server.stderr.log", "a", encoding="utf-8", buffering=1)
    except OSError:
        pass
    for name in ENV_HEADERS.values():
        os.environ.pop(name, None)  # Per-session values come only from headers.
    sys.path.insert(0, str(COMMON))
    import native_profile_dispatch as dispatch  # noqa: PLC0415
    import topic_client  # noqa: PLC0415

    deadline = time.monotonic() + 15
    while True:
        try:
            server = ExclusiveServer((HOST, PORT), HookHandler)
            break
        except OSError:
            if time.monotonic() > deadline:
                log({"event": "bind_failed", "port": PORT, "takeover": takeover})
                return 0 if answering() is not None else 1
            time.sleep(0.05)  # A restarting predecessor is releasing the port.
    server.daemon_threads = False  # server_close() waits for in-flight hooks.
    server.dispatch = dispatch
    server.topic_client = topic_client
    server.profiles = ProfileCache()
    server.state = {"served": 0, "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "lock": threading.Lock()}
    stamp = source_stamp()
    log({"event": "started", "port": PORT})

    def watch() -> None:
        while True:
            time.sleep(5)
            if source_stamp() != stamp:
                log({"event": "source_changed_restart"})
                spawn_detached(["--takeover"])
                server.shutdown()
                return

    threading.Thread(target=watch, daemon=True).start()
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
        log({"event": "stopped", "served": server.state["served"]})
    return 0


def main() -> int:
    args = sys.argv[1:]
    if args[:1] == ["--health"]:
        health = answering()
        sys.stdout.write(json.dumps({"healthy": health is not None, "server": health, "port": PORT}) + "\n")
        return 0 if health is not None else 3
    if args[:1] == ["--ensure"]:
        if not server_running():
            spawn_detached([])
        return 0
    return serve(takeover=args[:1] == ["--takeover"])


if __name__ == "__main__":
    sys.exit(main())
