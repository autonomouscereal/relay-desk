from __future__ import annotations

import asyncio
import json
import logging
import os
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer, make_mocked_request

from backend import api_topics
from backend.app import create_app
from backend.auth import AuthContext
from backend.config import Config
from backend.db import Database
from backend.errors import error_middleware


class AsyncContext:
    def __init__(self, value: Any) -> None:
        self.value = value

    async def __aenter__(self) -> Any:
        return self.value

    async def __aexit__(self, *_arguments: Any) -> bool:
        return False


class FakeDatabase:
    def __init__(self, connection: Any) -> None:
        self.connection = connection

    def require_pool(self) -> "FakeDatabase":
        return self

    def acquire(self) -> AsyncContext:
        return AsyncContext(self.connection)


def _actor(agent_id: str = "codex", *, is_admin: bool = False) -> AuthContext:
    return AuthContext(
        agent_id,
        session_id=uuid.uuid4(),
        scopes=("admin",) if is_admin else ("interactive",),
        token_id=uuid.uuid4(),
        session_kind="interactive",
        session_fresh=True,
    )


class TopicMessagesQueryTests(unittest.IsolatedAsyncioTestCase):
    def _request(self, topic_id: uuid.UUID, connection: Any, query: str = "", auth: AuthContext | None = None) -> web.Request:
        app = web.Application()
        app["database"] = FakeDatabase(connection)
        target = f"/v1/topics/{topic_id}/messages" + (f"?{query}" if query else "")
        request = make_mocked_request(
            "GET",
            target,
            match_info={"topic_id": str(topic_id)},
            app=app,
        )
        request["auth"] = auth or _actor()
        return request

    def _connection(self, topic_id: uuid.UUID, rows: list[dict[str, Any]]):
        recorded: dict[str, Any] = {}

        class Conn:
            async def fetchrow(self, query: str, *args: Any):
                if "FROM agent_coordination.threads t" in query:
                    return {
                        "thread_id": topic_id,
                        "title": "Perf",
                        "participants": ["claude", "codex"],
                        "kind": "ordinary",
                        "channel_key": None,
                        "actor_enabled": True,
                    }
                raise AssertionError(query)

            async def fetch(self, query: str, *args: Any):
                recorded["query"] = query
                recorded["args"] = args
                return rows

        return Conn(), recorded

    async def test_messages_query_drives_from_events_with_earliest_event_guard(self) -> None:
        topic_id = uuid.uuid4()
        now = datetime.now(timezone.utc)
        rows = [
            {
                "event_id": i,
                "message_id": uuid.uuid4(),
                "thread_id": topic_id,
                "sender_agent_id": "claude",
                "recipients": ["codex"],
                "type": "STATUS",
                "body": f"msg-{i}",
                "created_at": now,
            }
            for i in (10, 11, 12)
        ]
        conn, recorded = self._connection(topic_id, rows)
        response = await api_topics.messages(self._request(topic_id, conn, query="after=5&limit=2"))
        body = json.loads(response.body)
        self.assertTrue(body["ok"])
        self.assertEqual([item["event_id"] for item in body["data"]["items"]], [10, 11])
        self.assertEqual(body["data"]["next_cursor"], 11)
        self.assertTrue(body["data"]["has_more"])

        sql = " ".join(recorded["query"].split())
        self.assertIn("FROM agent_coordination.events e JOIN agent_coordination.messages m", sql)
        self.assertIn("WHERE e.thread_id=$1 AND e.event_id>$2", sql)
        self.assertIn("e.message_id IS NOT NULL", sql)
        self.assertIn("e.event_type IN ('MESSAGE_POSTED','CHANNEL_MESSAGE_POSTED')", sql)
        self.assertIn("AND NOT EXISTS (", sql)
        self.assertIn("prev.event_id<e.event_id", sql)
        self.assertIn("($4 OR m.sender_agent_id=$5 OR $5=ANY(m.recipients))", sql)
        self.assertIn("ORDER BY e.event_id LIMIT $3", sql)
        self.assertEqual(recorded["args"], (topic_id, 5, 3, False, "codex"))

    async def test_messages_tail_orders_desc_and_returns_ascending_slice(self) -> None:
        topic_id = uuid.uuid4()
        now = datetime.now(timezone.utc)
        rows = [
            {
                "event_id": i,
                "message_id": uuid.uuid4(),
                "thread_id": topic_id,
                "sender_agent_id": "claude",
                "recipients": ["codex"],
                "type": "STATUS",
                "body": f"msg-{i}",
                "created_at": now,
            }
            for i in (30, 29, 28)
        ]
        conn, recorded = self._connection(topic_id, rows)
        response = await api_topics.messages(self._request(topic_id, conn, query="tail=true&limit=2"))
        body = json.loads(response.body)
        self.assertTrue(body["ok"])
        self.assertEqual([item["event_id"] for item in body["data"]["items"]], [29, 30])
        self.assertEqual(body["data"]["next_cursor"], 30)
        self.assertTrue(body["data"]["has_more"])
        self.assertIn("ORDER BY e.event_id DESC LIMIT $3", " ".join(recorded["query"].split()))

    async def test_messages_rejects_tail_with_after(self) -> None:
        topic_id = uuid.uuid4()
        conn, _ = self._connection(topic_id, [])
        with self.assertRaises(api_topics.ApiError) as raised:
            await api_topics.messages(self._request(topic_id, conn, query="tail=true&after=1"))
        self.assertEqual(raised.exception.status, 422)
        self.assertEqual(raised.exception.code, "invalid_cursor")

    def test_migration_006_is_transactional_partial_covering_index(self) -> None:
        migration = (
            Path(__file__).resolve().parents[2]
            / "migrations"
            / "006_events_message_posted_idx.sql"
        ).read_text(encoding="utf-8")
        statements = "\n".join(
            line for line in migration.splitlines() if not line.lstrip().startswith("--")
        )
        self.assertNotIn("CONCURRENTLY", statements.upper())
        self.assertIn("CREATE INDEX IF NOT EXISTS events_thread_message_posted_idx", migration)
        self.assertIn("ON agent_coordination.events (thread_id, event_id)", migration)
        self.assertIn("INCLUDE (message_id)", migration)
        self.assertIn("message_id IS NOT NULL", migration)
        self.assertIn("'MESSAGE_POSTED'", migration)
        self.assertIn("'CHANNEL_MESSAGE_POSTED'", migration)


class DatabaseTimeoutAndReadinessTests(unittest.IsolatedAsyncioTestCase):
    def test_config_timeout_defaults_and_env_overrides(self) -> None:
        defaults = Config(database_dsn="")
        self.assertEqual(defaults.command_timeout_seconds, 30)
        self.assertEqual(defaults.pool_acquire_timeout_seconds, 5)
        with patch.dict(
            os.environ,
            {
                "COORD_COMMAND_TIMEOUT_SECONDS": "15",
                "COORD_POOL_ACQUIRE_TIMEOUT_SECONDS": "3",
            },
            clear=False,
        ):
            parsed = Config.from_env()
        self.assertEqual(parsed.command_timeout_seconds, 15)
        self.assertEqual(parsed.pool_acquire_timeout_seconds, 3)

    async def test_connect_and_acquire_pass_configured_timeouts(self) -> None:
        fake_pool = MagicMock()
        fake_pool.acquire.return_value = AsyncContext(object())
        config = Config(
            database_dsn="postgresql://user:pass@127.0.0.1:5432/db",
            command_timeout_seconds=18,
            pool_acquire_timeout_seconds=4,
        )
        database = Database(config)
        with patch("backend.db.asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as create_pool:
            await database.connect()
        self.assertEqual(create_pool.await_args.kwargs["command_timeout"], 18)
        self.assertEqual(create_pool.await_args.kwargs["timeout"], 4)

        async with database.require_pool().acquire():
            pass
        fake_pool.acquire.assert_called_with(timeout=4)

        async with database.acquire():
            pass
        self.assertEqual(fake_pool.acquire.call_count, 2)
        fake_pool.acquire.assert_called_with(timeout=4)

        async with database.acquire(timeout=9):
            pass
        fake_pool.acquire.assert_called_with(timeout=9)

    async def test_error_middleware_maps_timeouts_to_504_without_traceback(self) -> None:
        for exc in (TimeoutError("acquire timed out"), asyncpg.QueryCanceledError("statement timeout")):
            with self.subTest(exc=type(exc).__name__):
                async def failing(_request: web.Request) -> web.Response:
                    raise exc

                app = web.Application(middlewares=[error_middleware])
                app.router.add_get("/boom", failing)
                async with TestClient(TestServer(app)) as client:
                    with self.assertLogs("coordd", level=logging.WARNING) as logs:
                        response = await client.get("/boom")
                        body = await response.json()
                self.assertEqual(response.status, 504)
                self.assertEqual(body["error"]["code"], "database_timeout")
                self.assertTrue(all(record.exc_info is None for record in logs.records))
                self.assertTrue(any("timed out" in record.getMessage() for record in logs.records))

    async def test_error_middleware_keeps_connection_errors_as_503(self) -> None:
        for exc in (asyncpg.PostgresConnectionError("down"), asyncpg.CannotConnectNowError("starting")):
            with self.subTest(exc=type(exc).__name__):
                async def failing(_request: web.Request) -> web.Response:
                    raise exc

                app = web.Application(middlewares=[error_middleware])
                app.router.add_get("/down", failing)
                async with TestClient(TestServer(app)) as client:
                    response = await client.get("/down")
                    body = await response.json()
                self.assertEqual(response.status, 503)
                self.assertEqual(body["error"]["code"], "database_unavailable")

    async def test_readyz_maps_timeout_and_oserror_to_503(self) -> None:
        for exc in (TimeoutError("pool busy"), OSError("network reset")):
            with self.subTest(exc=type(exc).__name__):
                class FailingPool:
                    pool = object()

                    def require_pool(self):
                        return self

                    async def close(self) -> None:
                        return None

                    def acquire(self):
                        class Ctx:
                            async def __aenter__(self_inner):
                                raise exc

                            async def __aexit__(self_inner, *_args):
                                return False

                        return Ctx()

                app = create_app(Config(database_dsn="", host="127.0.0.1", dev_identity_headers=True))
                async with TestClient(TestServer(app)) as client:
                    app["database"] = FailingPool()
                    response = await client.get("/readyz")
                    body = await response.json()
                self.assertEqual(response.status, 503)
                self.assertEqual(body["error"]["code"], "database_unavailable")

    async def test_healthz_remains_strictly_liveness_only(self) -> None:
        app = create_app(Config(database_dsn="", host="127.0.0.1", dev_identity_headers=True))
        async with TestClient(TestServer(app)) as client:
            app["database"] = SimpleNamespace(
                pool=None,
                connect=AsyncMock(side_effect=AssertionError("must not connect")),
                require_pool=MagicMock(side_effect=AssertionError("must not touch pool")),
                close=AsyncMock(),
            )
            response = await client.get("/healthz")
            body = await response.json()
        self.assertEqual(response.status, 200)
        self.assertTrue(body["ok"])


if __name__ == "__main__":
    unittest.main()
