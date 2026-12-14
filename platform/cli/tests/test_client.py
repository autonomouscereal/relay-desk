from __future__ import annotations

import unittest

from aiohttp import web

from cli.client import ClientConfig, RelayClient
from cli.common import CliError


class RelayClientRetryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.keys: list[str | None] = []
        self.calls = 0
        self.preflight_headers: dict[str, str] = {}
        self.preflight_body: dict[str, object] = {}

        async def mutate(request: web.Request) -> web.Response:
            self.calls += 1
            self.keys.append(request.headers.get("Idempotency-Key"))
            if self.calls == 1:
                return web.json_response(
                    {
                        "ok": False,
                        "error": {
                            "code": "db_unavailable",
                            "message": "retry",
                            "details": {},
                        },
                    },
                    status=503,
                )
            return web.json_response(
                {"ok": True, "data": {"message_id": "m-1"}, "event_id": 9}
            )

        async def preflight(request: web.Request) -> web.Response:
            self.preflight_headers = dict(request.headers)
            self.preflight_body = await request.json()
            return web.json_response(
                {
                    "ok": True,
                    "data": {"authorization": {"authorized": True}},
                    "event_id": 10,
                }
            )

        app = web.Application()
        app.router.add_post("/v1/messages", mutate)
        app.router.add_post(
            "/v1/collaboration-windows/{window_id}/preflight", preflight
        )
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        sockets = self.site._server.sockets
        self.port = sockets[0].getsockname()[1]

    async def asyncTearDown(self) -> None:
        await self.runner.cleanup()

    async def test_retry_reuses_one_idempotency_key(self) -> None:
        config = ClientConfig(
            base_url=f"http://127.0.0.1:{self.port}",
            agent_id="codex",
            retries=1,
            timeout_seconds=2,
        )
        async with RelayClient(config) as client:
            response = await client.request(
                "POST", "/v1/messages", body={"thread_id": "t", "body": "hello"}
            )
        self.assertEqual(response["event_id"], 9)
        self.assertEqual(self.calls, 2)
        self.assertTrue(self.keys[0])
        self.assertEqual(self.keys[0], self.keys[1])

    async def test_url_cannot_embed_credentials(self) -> None:
        with self.assertRaises(CliError) as caught:
            RelayClient(ClientConfig(base_url="http://user:secret@127.0.0.1:27831"))
        self.assertEqual(caught.exception.code, "invalid_url")

    async def test_preflight_binds_session_and_keeps_bearer_out_of_body(self) -> None:
        token = "unit-test-only-bearer"
        session_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        window_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        body = {
            "session_id": session_id,
            "tool_class": "shell",
            "operation_sha256": "1" * 64,
            "mutation": False,
            "claim_set_id": None,
            "fencing_token": None,
            "resources": [],
        }
        config = ClientConfig(
            base_url=f"http://127.0.0.1:{self.port}",
            token=token,
            agent_id="codex",
            retries=0,
            timeout_seconds=2,
        )
        async with RelayClient(config) as client:
            await client.request(
                "POST",
                f"/v1/collaboration-windows/{window_id}/preflight",
                body=body,
                idempotency_key="window-preflight-client-test",
                session_id=session_id,
            )
        self.assertEqual(self.preflight_headers.get("Authorization"), f"Bearer {token}")
        self.assertEqual(self.preflight_headers.get("X-Session-ID"), session_id)
        self.assertEqual(
            self.preflight_headers.get("Idempotency-Key"),
            "window-preflight-client-test",
        )
        self.assertEqual(self.preflight_body, body)
        self.assertNotIn(token, str(self.preflight_body))

    async def test_admin_headers_do_not_inherit_agent_session(self) -> None:
        session_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        client = RelayClient(
            ClientConfig(
                base_url=f"http://127.0.0.1:{self.port}",
                token="agent-token-fixture",
                admin_token="admin-token-fixture",
                agent_id="codex",
                session_id=session_id,
            )
        )
        headers = client._headers(admin=True, idempotency_key=None)
        self.assertEqual(headers["Authorization"], "Bearer admin-token-fixture")
        self.assertNotIn("X-Session-ID", headers)


if __name__ == "__main__":
    unittest.main()
