from __future__ import annotations

import json
import unittest
import uuid
from typing import Any

from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from backend.api_coordination import inbox
from backend.auth import AuthContext
from backend.errors import ApiError


class AsyncContext:
    def __init__(self, value: Any) -> None:
        self.value = value

    async def __aenter__(self) -> Any:
        return self.value

    async def __aexit__(self, *_arguments: Any) -> bool:
        return False


class FakeConnection:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, query: str, *arguments: Any) -> list[dict[str, Any]]:
        self.calls.append((query, arguments))
        return self.rows


class FakeDatabase:
    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection

    def require_pool(self) -> "FakeDatabase":
        return self

    def acquire(self) -> AsyncContext:
        return AsyncContext(self.connection)


class InboxIsolationTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def request(database: FakeDatabase, query: str):
        app = web.Application()
        app["database"] = database
        request = make_mocked_request("GET", f"/v1/inbox?{query}", app=app)
        request["auth"] = AuthContext("codex", scopes=("interactive",))
        return request

    async def test_exact_thread_filter_is_parameterized_and_echoed(self) -> None:
        thread_id = uuid.uuid4()
        message_id = uuid.uuid4()
        connection = FakeConnection(
            [
                {
                    "message_id": message_id,
                    "thread_id": thread_id,
                    "event_id": 17,
                }
            ]
        )
        response = await inbox(
            self.request(
                FakeDatabase(connection),
                f"after=4&limit=9&thread_id={thread_id}",
            )
        )
        body = json.loads(response.body)
        self.assertEqual(response.status, 200)
        self.assertEqual(body["data"]["thread_id"], str(thread_id))
        self.assertEqual(body["data"]["next_after"], 17)
        self.assertEqual(len(connection.calls), 1)
        sql, arguments = connection.calls[0]
        self.assertIn("m.thread_id = $4", sql)
        self.assertIn("agent_coordination.coordination_channels", sql)
        self.assertIn("channel.thread_id = m.thread_id", sql)
        self.assertEqual(arguments, ("codex", 4, 9, thread_id))

    async def test_invalid_thread_filter_fails_before_database_access(self) -> None:
        connection = FakeConnection([])
        with self.assertRaises(ApiError) as caught:
            await inbox(
                self.request(
                    FakeDatabase(connection),
                    "after=0&limit=10&thread_id=not-a-uuid",
                )
            )
        self.assertEqual(caught.exception.status, 422)
        self.assertEqual(connection.calls, [])


if __name__ == "__main__":
    unittest.main()
