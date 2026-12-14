"""Post-only LAN sources (COORD_LAN_POST_ONLY_SOURCES, _TOPICS, _AGENTS).

A post-only source (a release follower) posts STATUS lines to one release topic. That source may send only a STATUS
post to a listed topic as a listed agent; every other request from it answers 403 source_forbidden, and the full
allowlist keeps its behaviour. The socket source is patched per request (backend.lan_identity.peer_ip); no
PostgreSQL is used, so a request that passes the LAN boundary stops later at authentication or the database.
"""
from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from backend import api_topics, lan_identity
from backend.app import create_app
from backend.config import Config
from backend.validation import json_body

FULL = "10.0.0.84"
FOLLOWER = "10.0.0.250"
OTHER = "10.0.0.99"
TOPIC = "db1fe673-e64b-4a44-bcf8-4401abebbbdb"
OTHER_TOPIC = "52468f63-fbb0-429e-a316-1d17607d3912"
STATUS = {"type": "STATUS", "body": "REL55 follower: the fixed end, no hang"}


def lan_config(**changes) -> Config:
    values = dict(
        database_dsn="",
        host="127.0.0.1",
        lan_declared_identity=True,
        lan_trusted_ordinary=True,
        lan_allowed_sources=(FULL,),
        lan_post_only_sources=(FOLLOWER,),
        lan_post_only_topics=(TOPIC,),
        lan_post_only_agents=("claude",),
    )
    values.update(changes)
    config = Config(**values)
    config.validate()
    return config


class PostOnlyConfigTests(unittest.TestCase):
    def test_valid_configuration(self) -> None:
        config = lan_config()
        self.assertEqual(config.lan_post_only_sources, (FOLLOWER,))

    def test_from_env_reads_the_three_lists(self) -> None:
        env = {
            "COORD_LAN_DECLARED_IDENTITY": "1",
            "COORD_LAN_ALLOWED_SOURCES": FULL,
            "COORD_LAN_POST_ONLY_SOURCES": FOLLOWER,
            "COORD_LAN_POST_ONLY_TOPICS": f"{TOPIC}, {OTHER_TOPIC}",
            "COORD_LAN_POST_ONLY_AGENTS": "claude",
        }
        with patch.dict("os.environ", env, clear=True):
            config = Config.from_env()
        self.assertEqual(config.lan_post_only_topics, (TOPIC, OTHER_TOPIC))
        self.assertEqual(config.lan_post_only_agents, ("claude",))

    def test_unset_means_no_post_only_source(self) -> None:
        with patch.dict("os.environ", {"COORD_LAN_DECLARED_IDENTITY": "1", "COORD_LAN_ALLOWED_SOURCES": FULL}, clear=True):
            config = Config.from_env()
        self.assertEqual(config.lan_post_only_sources, ())

    def test_invalid_configurations_are_refused(self) -> None:
        cases = {
            "sources without topics": dict(lan_post_only_topics=()),
            "sources without agents": dict(lan_post_only_agents=()),
            "without LAN declared mode": dict(lan_declared_identity=False, lan_trusted_ordinary=False),
            "a public address": dict(lan_post_only_sources=("8.8.8.8",)),
            "the unspecified address": dict(lan_post_only_sources=("0.0.0.0",)),
            "a source also in the full allowlist": dict(lan_post_only_sources=(FULL,)),
            "a topic that is no UUID": dict(lan_post_only_topics=("release-thread",)),
            "an uppercase topic": dict(lan_post_only_topics=(TOPIC.upper(),)),
            "a reserved agent": dict(lan_post_only_agents=("dispatcher",)),
            "an agent id with a space": dict(lan_post_only_agents=("claude code",)),
        }
        for name, change in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                lan_config(**change)


class PostOnlyBoundaryTests(unittest.IsolatedAsyncioTestCase):
    """The real application's routes and middleware order, with no database."""

    async def asyncSetUp(self) -> None:
        self.client = TestClient(TestServer(create_app(lan_config())))
        await self.client.start_server()

    async def asyncTearDown(self) -> None:
        await self.client.close()

    async def send(self, source, method, path, body=None, agent="claude"):
        headers = {"Accept": "application/json", "Idempotency-Key": "follow-test-0001"}
        if agent is not None:
            headers["X-Agent-ID"] = agent
        data = json.dumps(body) if body is not None else None
        if data is not None:
            headers["Content-Type"] = "application/json"
        with patch("backend.lan_identity.peer_ip", return_value=source):
            response = await self.client.request(method, path, data=data, headers=headers)
            text = await response.text()
        try:
            code = (json.loads(text).get("error") or {}).get("code")
        except (ValueError, AttributeError):
            code = None
        return response.status, code

    async def test_the_release_post_passes_the_boundary(self) -> None:
        # Past the LAN boundary the request reaches authentication, which needs PostgreSQL (none here).
        with self.assertLogs("lan-attribution", level="WARNING") as logs:
            status, code = await self.send(FOLLOWER, "POST", f"/v1/topics/{TOPIC}/messages", STATUS)
        self.assertEqual((status, code), (503, "database_unavailable"))
        line = json.loads(logs.output[-1].split(":", 2)[2])
        self.assertTrue(line["post_only"])
        self.assertEqual(line["source_ip"], FOLLOWER)

    async def test_an_uppercase_topic_in_the_path_is_the_same_topic(self) -> None:
        status, code = await self.send(FOLLOWER, "POST", f"/v1/topics/{TOPIC.upper()}/messages", STATUS)
        self.assertEqual((status, code), (503, "database_unavailable"))

    async def test_every_other_request_from_the_follower_is_refused(self) -> None:
        cases = [
            ("GET", "/healthz", None),
            ("GET", "/v1/topics", None),
            ("GET", f"/v1/topics/{TOPIC}", None),
            ("GET", f"/v1/topics/{TOPIC}/messages", None),
            ("GET", f"/v1/topics/{OTHER_TOPIC}/messages", None),
            ("POST", "/v1/topics", {"title": "x", "participants": ["claude"]}),
            ("POST", f"/v1/topics/{TOPIC}/members", {"agent_id": "claude", "action": "add"}),
            ("POST", f"/v1/topics/{OTHER_TOPIC}/messages", STATUS),
            ("POST", "/v1/topics/not-a-uuid/messages", STATUS),
            ("GET", "/v1/inbox", None),
            ("POST", "/v1/no-such-route", STATUS),
        ]
        for method, path, body in cases:
            with self.subTest(method=method, path=path):
                status, code = await self.send(FOLLOWER, method, path, body)
                self.assertEqual((status, code), (403, "source_forbidden"))

    async def test_only_a_listed_agent_and_a_plain_status_body(self) -> None:
        cases = {
            "another agent": (STATUS, "codex"),
            "a NOTE": ({"type": "NOTE", "body": "x"}, "claude"),
            "a REFERRAL": ({"type": "REFERRAL", "body": "x"}, "claude"),
            "recipients": ({**STATUS, "recipients": ["codex"]}, "claude"),
            "a reply": ({**STATUS, "reply_to": OTHER_TOPIC}, "claude"),
            "no type": ({"body": "x"}, "claude"),
        }
        for name, (body, agent) in cases.items():
            with self.subTest(name):
                status, code = await self.send(FOLLOWER, "POST", f"/v1/topics/{TOPIC}/messages", body, agent)
                self.assertEqual((status, code), (403, "source_forbidden"))

    async def test_the_follower_still_declares_one_agent(self) -> None:
        status, code = await self.send(FOLLOWER, "POST", f"/v1/topics/{TOPIC}/messages", STATUS, agent=None)
        self.assertEqual((status, code), (400, "declared_agent_required"))
        status, code = await self.send(FOLLOWER, "POST", f"/v1/topics/{TOPIC}/messages", STATUS, agent="dispatcher")
        self.assertEqual((status, code), (403, "reserved_identity"))

    async def test_a_body_that_is_not_a_json_object(self) -> None:
        # The lead's review (23:1xZ): no body shape may give the follower's source anything but the 403.
        headers = {"X-Agent-ID": "claude", "Content-Type": "application/json", "Idempotency-Key": "follow-test-0002"}
        for data in ("{not json", json.dumps([STATUS]), json.dumps("STATUS"), "42", "null", "", "\xff"):
            with self.subTest(data=data), patch("backend.lan_identity.peer_ip", return_value=FOLLOWER):
                response = await self.client.post(f"/v1/topics/{TOPIC}/messages", data=data, headers=headers)
                body = await response.json()
                self.assertEqual((response.status, body["error"]["code"]), (403, "source_forbidden"))

    async def test_a_full_source_keeps_the_malformed_json_answer(self) -> None:
        headers = {"X-Agent-ID": "claude", "Content-Type": "application/json", "Idempotency-Key": "follow-test-0003"}
        with patch("backend.lan_identity.peer_ip", return_value=FULL):
            response = await self.client.post(f"/v1/topics/{TOPIC}/messages", data=json.dumps([STATUS]), headers=headers)
            body = await response.json()
        # A full source passes the LAN boundary untouched; without PostgreSQL it stops at authentication.
        self.assertEqual((response.status, body["error"]["code"]), (503, "database_unavailable"))

    async def test_a_full_source_log_line_keeps_its_keys(self) -> None:
        with self.assertLogs("lan-attribution", level="WARNING") as logs:
            await self.send(FULL, "GET", "/healthz")
        line = json.loads(logs.output[-1].split(":", 2)[2])
        self.assertEqual(sorted(line), ["declared_agent_id", "event", "identity_verified", "method", "route",
                                        "source_ip", "status"])

    async def test_other_sources_keep_their_answers(self) -> None:
        status, code = await self.send(OTHER, "POST", f"/v1/topics/{TOPIC}/messages", STATUS)
        self.assertEqual((status, code), (403, "source_forbidden"))
        for method, path, expected in (("GET", "/healthz", (200, None)),
                                       ("GET", f"/v1/topics/{TOPIC}/messages", (503, "database_unavailable")),
                                       ("GET", "/v1/topics", (503, "database_unavailable"))):
            with self.subTest(method=method, path=path):
                self.assertEqual(await self.send(FULL, method, path), expected)


class PostOnlyRouteTableTests(unittest.TestCase):
    def test_the_post_only_route_is_the_topic_message_post(self) -> None:
        app = create_app(lan_config())
        routes = [r for r in app.router.routes()
                  if r.method == "POST" and r.resource is not None and r.resource.canonical == lan_identity.POST_ONLY_ROUTE]
        self.assertEqual(len(routes), 1)
        self.assertIs(routes[0].handler, api_topics.post_message)


class PostOnlyHandlerTests(unittest.IsolatedAsyncioTestCase):
    """A stand-in handler on the same route: it reads the body again and sees the request's attribution."""

    async def asyncSetUp(self) -> None:
        self.seen = []
        config = lan_config()

        async def post_message(request):
            body = await json_body(request, config.max_json_bytes)
            self.seen.append((body, dict(lan_identity.attribution.get()), lan_identity.trusted_ordinary()))
            return web.json_response({"ok": True}, status=201)

        app = web.Application(middlewares=[lan_identity.lan_boundary])
        app["config"] = config
        app.router.add_post(lan_identity.POST_ONLY_ROUTE, post_message)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self) -> None:
        await self.client.close()

    async def test_the_handler_reads_the_body_and_the_post_only_attribution(self) -> None:
        headers = {"X-Agent-ID": "claude", "Content-Type": "application/json"}
        with patch("backend.lan_identity.peer_ip", return_value=FOLLOWER):
            response = await self.client.post(f"/v1/topics/{TOPIC}/messages", data=json.dumps(STATUS), headers=headers)
        self.assertEqual(response.status, 201)
        self.assertEqual(response.headers["X-Identity-Verified"], "false")
        body, marker, trusted = self.seen[0]
        self.assertEqual(body, STATUS)
        self.assertTrue(marker["post_only"])
        self.assertEqual(marker["ordinary_authority"], "none")
        self.assertFalse(trusted)

    async def test_a_full_source_keeps_trusted_ordinary_authority(self) -> None:
        headers = {"X-Agent-ID": "claude", "Content-Type": "application/json"}
        with patch("backend.lan_identity.peer_ip", return_value=FULL):
            response = await self.client.post(f"/v1/topics/{TOPIC}/messages", data=json.dumps(STATUS), headers=headers)
        self.assertEqual(response.status, 201)
        body, marker, trusted = self.seen[0]
        self.assertNotIn("post_only", marker)  # a full source's attribution, and so its events, keep their keys
        self.assertTrue(trusted)


if __name__ == "__main__":
    unittest.main()
