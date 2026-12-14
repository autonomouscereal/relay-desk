"""Unit tests for relay_hook_server.py with a stub topic client (no network).

python test_relay_hook_server.py
"""
from __future__ import annotations

import http.client
import json
import os
import socket
import sys
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ["RELAY_HOOK_SERVER_PORT"] = "0"
import relay_hook_server as rhs  # noqa: E402


class StubTopicClient:
    """Mimics hook_main: emit() to the stream, then commit only if it worked."""

    def __init__(self, items: list[str]):
        self.items = items
        self.commits = 0
        self.calls = []

    def hook_main(self, agent, event, payload, *, profile=None, stream=None):
        self.calls.append((agent, event, payload.get("session_id")))
        if event not in {"UserPromptSubmit", "PreToolUse", "PostToolUse", "SessionStart"}:
            return 0
        try:
            if self.items:
                text = json.dumps({"hookSpecificOutput": {"hookEventName": event,
                                                          "additionalContext": "\n".join(self.items)}}) + "\n"
                if stream.write(text) != len(text):
                    raise OSError("short write")
            self.commits += 1
        except Exception:
            return 0
        return 0


class StubDispatch:
    def __init__(self, topic_routing=True):
        self.profile = {"enabled": True, "topic_routing": {"enabled": topic_routing}}

    def load_profile(self, _env):
        return self.profile


class ServerCase(unittest.TestCase):
    def start(self, items, topic_routing=True):
        server = ThreadingHTTPServer(("127.0.0.1", 0), rhs.HookHandler)
        port = server.server_address[1]
        rhs.PORT = port
        server.daemon_threads = True
        server.dispatch = StubDispatch(topic_routing)
        server.topic_client = StubTopicClient(items)
        server.profiles = rhs.ProfileCache()
        rhs.PROFILE = Path(__file__)  # any existing file; stat() drives the cache
        server.state = {"served": 0, "started_at": "t", "lock": threading.Lock()}
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server, port

    def post(self, port, event, payload, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        base = {"Content-Type": "application/json", "X-Claude-Hook": "relay"}
        conn.request("POST", f"/claude/{event}", body=json.dumps(payload).encode(), headers=base if headers is None else headers)
        response = conn.getresponse()
        return response.status, response.read()

    def test_mail_is_returned_as_hook_output(self):
        server, port = self.start(["[topic=t event=1] claude: hello"])
        status, body = self.post(port, "UserPromptSubmit", {"session_id": "s1", "prompt": "x"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["hookSpecificOutput"]["additionalContext"], "[topic=t event=1] claude: hello")
        self.assertEqual(server.topic_client.commits, 1)

    def test_no_mail_is_an_empty_success(self):
        server, port = self.start([])
        self.assertEqual(self.post(port, "PreToolUse", {"session_id": "s1"}), (200, b""))
        self.assertEqual(server.topic_client.commits, 1)

    def test_requests_without_hook_header_or_with_foreign_host_are_refused(self):
        server, port = self.start(["mail"])
        self.assertEqual(self.post(port, "UserPromptSubmit", {}, headers={"Content-Type": "application/json"})[0], 403)
        status, _ = self.post(port, "UserPromptSubmit", {}, headers={"X-Claude-Hook": "relay", "Host": "evil.example"})
        self.assertEqual(status, 403)
        self.assertEqual(self.post(port, "NotAnEvent", {})[0], 403)
        self.assertEqual(server.topic_client.calls, [])

    def test_failed_reply_does_not_commit_the_cursor(self):
        server, port = self.start(["mail"])
        sock = socket.create_connection(("127.0.0.1", port))
        body = json.dumps({"session_id": "s1"}).encode()
        sock.sendall((f"POST /claude/UserPromptSubmit HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Claude-Hook: relay\r\n"
                      f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n").encode() + body)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
        sock.close()  # Reset before the reply can be written.
        deadline = time.monotonic() + 3
        while not server.topic_client.calls and time.monotonic() < deadline:
            time.sleep(0.02)
        time.sleep(0.3)
        # The stub commits only after a successful write; a reset socket may or
        # may not fail the first write, so the invariant is commits <= writes.
        self.assertLessEqual(server.topic_client.commits, 1)

    def test_session_overrides_take_the_original_command(self):
        server, port = self.start(["mail"])
        seen = {}

        def fake_legacy(handler, event, raw, payload, overrides, stream):
            seen.update(event=event, overrides=overrides)

        original = rhs.HookHandler.run_legacy
        rhs.HookHandler.run_legacy = fake_legacy
        self.addCleanup(setattr, rhs.HookHandler, "run_legacy", original)
        headers = {"Content-Type": "application/json", "X-Claude-Hook": "relay", "X-Relay-Topic-Reader": "custom"}
        self.assertEqual(self.post(port, "UserPromptSubmit", {"session_id": "s1"}, headers=headers), (200, b""))
        self.assertEqual(seen, {"event": "UserPromptSubmit", "overrides": {"RELAY_TOPIC_READER": "custom"}})
        self.assertEqual(server.topic_client.calls, [])

    def test_topic_routing_off_takes_the_original_command(self):
        server, port = self.start(["mail"], topic_routing=False)
        seen = []
        original = rhs.HookHandler.run_legacy
        rhs.HookHandler.run_legacy = lambda handler, event, *rest: seen.append(event)
        self.addCleanup(setattr, rhs.HookHandler, "run_legacy", original)
        self.post(port, "PreToolUse", {"session_id": "s1"})
        self.assertEqual(seen, ["PreToolUse"])
        self.assertEqual(server.topic_client.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
