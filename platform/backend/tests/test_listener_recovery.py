from __future__ import annotations

import asyncio
import socket
import struct
import sys
import unittest
from unittest.mock import patch

from aiohttp import ClientSession, ClientTimeout, TCPConnector
from aiohttp.test_utils import TestServer

from backend.app import create_app, create_service_loop, main
from backend.config import Config


class ServiceLoopTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "win32", "Windows loop selection")
    def test_http_selector_does_not_change_default_subprocess_loop(self):
        service_loop = create_service_loop()
        default_loop = asyncio.new_event_loop()
        try:
            self.assertIsInstance(service_loop, asyncio.SelectorEventLoop)
            self.assertIsInstance(default_loop, asyncio.ProactorEventLoop)
        finally:
            service_loop.close()
            default_loop.close()

    def test_non_windows_preserves_default_loop_factory(self):
        sentinel = object()
        with (
            patch("backend.app.sys.platform", "linux"),
            patch("backend.app.asyncio.new_event_loop", return_value=sentinel),
        ):
            self.assertIs(create_service_loop(), sentinel)

    def test_main_passes_and_closes_service_loop_on_startup_failure(self):
        loop = create_service_loop()
        config = Config(database_dsn="")
        with (
            patch("backend.app.Config.from_env", return_value=config),
            patch("backend.app.create_service_loop", return_value=loop),
            patch("backend.app.web.run_app", side_effect=RuntimeError("bind failed")) as run,
        ):
            with self.assertRaisesRegex(RuntimeError, "bind failed"):
                main()
        self.assertIs(run.call_args.kwargs["loop"], loop)
        self.assertTrue(loop.is_closed())

    def test_real_listener_survives_abrupt_client_disconnects(self):
        # Exercise the same loop factory as the executable service. No live
        # Relay instance, credentials, database or fixed port are involved.
        with asyncio.Runner(loop_factory=create_service_loop) as runner:
            runner.run(self._disconnect_probe())

    async def _disconnect_probe(self):
        app = create_app(Config(database_dsn="", host="127.0.0.1"))
        async with TestServer(app, host="127.0.0.1") as server:
            def reset_client(payload):
                with socket.create_connection((server.host, server.port), timeout=3) as client:
                    linger = struct.pack("HH" if sys.platform == "win32" else "ii", 1, 0)
                    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
                    if payload:
                        client.sendall(payload)

            async with ClientSession(
                timeout=ClientTimeout(total=3), connector=TCPConnector(force_close=True)
            ) as client:
                for index in range(30):
                    payload = (
                        b"", b"GET /healthz HTTP/1.1\r\n",
                        b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
                    )[index % 3]
                    await asyncio.to_thread(reset_client, payload)
                    async with client.get(server.make_url("/healthz")) as response:
                        self.assertEqual(response.status, 200)
                        self.assertTrue((await response.json())["ok"])


if __name__ == "__main__":
    unittest.main()
