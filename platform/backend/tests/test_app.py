from __future__ import annotations

import secrets
import unittest
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

from backend.app import LOG, create_app, main
from backend.config import Config


class AppTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = TestClient(TestServer(ConfiguredApp.create()))
        await self.client.start_server()

    async def asyncTearDown(self) -> None:
        await self.client.close()

    async def test_health_does_not_require_database(self) -> None:
        with patch.object(
            self.client.app["database"], "connect",
            side_effect=AssertionError("liveness must never reconnect PostgreSQL"),
        ) as connect:
            response = await self.client.get("/healthz")
            connect.assert_not_called()
        self.assertEqual(response.status, 200)
        body = await response.json()
        self.assertTrue(body["ok"])
        self.assertEqual(body["data"]["service"], "coordd")

    async def test_readiness_fails_closed_without_database(self) -> None:
        response = await self.client.get("/readyz")
        self.assertEqual(response.status, 503)
        body = await response.json()
        self.assertEqual(body["error"]["code"], "database_unavailable")

    async def test_api_requires_authentication(self) -> None:
        response = await self.client.get("/v1/events")
        self.assertIn(response.status, {401, 503})
        body = await response.json()
        self.assertFalse(body["ok"])

    async def test_development_identity_refuses_a_rebound_host(self) -> None:
        # A page that re-points its own name at 127.0.0.1 sends that name as Host.
        response = await self.client.get(
            "/v1/agents", headers={"Host": "rebound.example:27831", "X-Agent-ID": "admin"}
        )
        self.assertEqual(response.status, 421)
        body = await response.json()
        self.assertEqual(body["error"]["code"], "host_not_allowed")
        for host in ("127.0.0.1:27831", "localhost:27831", "[::1]:27831"):
            with self.subTest(host=host):
                response = await self.client.get("/healthz", headers={"Host": host})
                self.assertEqual(response.status, 200)

    async def test_contract_routes_are_registered(self) -> None:
        app = ConfiguredApp.create()
        registered = {
            (route.method, route.resource.canonical) for route in app.router.routes()
        }
        required = {
            ("GET", "/healthz"),
            ("GET", "/readyz"),
            ("GET", "/v1/events"),
            ("GET", "/v1/events/stream"),
            ("POST", "/v1/agents/register"),
            ("POST", "/v1/agents/{agent_id}/sessions"),
            ("POST", "/v1/sessions/{session_id}/end"),
            ("POST", "/v1/threads"),
            ("POST", "/v1/channels/ensure"),
            ("GET", "/v1/channels"),
            ("GET", "/v1/channels/feed"),
            ("GET", "/v1/channels/{thread_id}/feed"),
            ("POST", "/v1/channels/{thread_id}/messages"),
            ("POST", "/v1/messages"),
            ("GET", "/v1/inbox"),
            ("GET", "/v1/attention/tasks"),
            ("POST", "/v1/tasks"),
            ("POST", "/v1/claims/acquire"),
            ("POST", "/v1/claims/{claim_set_id}/recovery-decision"),
            ("POST", "/v1/collaboration-windows"),
            ("GET", "/v1/collaboration-windows"),
            ("GET", "/v1/collaboration-windows/{window_id}"),
            ("POST", "/v1/collaboration-windows/{window_id}/attest"),
            ("POST", "/v1/collaboration-windows/{window_id}/preflight"),
            ("POST", "/v1/collaboration-windows/{window_id}/revoke"),
            ("POST", "/v1/artifacts"),
            ("POST", "/v1/approvals"),
            ("GET", "/v1/audit"),
        }
        self.assertTrue(required.issubset(registered))


class ConfiguredApp:
    @staticmethod
    def create():
        return create_app(
            Config(
                database_dsn="",
                host="127.0.0.1",
                dev_identity_headers=True,
            )
        )


class ConfigTests(unittest.TestCase):
    def test_access_log_is_disabled_by_default(self) -> None:
        self.assertFalse(Config(database_dsn="").access_log_enabled)

    def test_main_only_enables_access_log_when_configured(self) -> None:
        for enabled, expected in ((False, None), (True, LOG)):
            config = Config(database_dsn="", access_log_enabled=enabled)
            with (
                self.subTest(enabled=enabled),
                patch("backend.app.Config.from_env", return_value=config),
                patch("backend.app.create_app", return_value=object()),
                patch("backend.app.web.run_app") as run_app,
            ):
                main()
            self.assertIs(run_app.call_args.kwargs["access_log"], expected)

    def test_non_loopback_binding_requires_auth_and_tls(self) -> None:
        with self.assertRaises(ValueError):
            Config(database_dsn="", host="0.0.0.0").validate()

    def test_non_loopback_development_headers_are_forbidden(self) -> None:
        with self.assertRaises(ValueError):
            Config(
                database_dsn="",
                host="0.0.0.0",
                admin_token=secrets.token_urlsafe(32),
                tls_terminated=True,
                dev_identity_headers=True,
            ).validate()


if __name__ == "__main__":
    unittest.main()
