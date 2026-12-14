from __future__ import annotations

import json
import unittest
import uuid
from datetime import datetime, timezone
from typing import Any

from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from backend.api_attention import task_attention
from backend.auth import AuthContext
from backend.errors import ApiError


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


class AttentionConnection:
    def __init__(self, count: int = 55) -> None:
        now = datetime.now(timezone.utc)
        self.listener_session_id = uuid.uuid4()
        self.rows = [
            {
                "event_id": index,
                "origin_agent_id": "codex" if index % 3 == 0 else "claude",
                "origin_session_id": self.listener_session_id
                if index % 3 == 0
                else uuid.uuid4(),
                "task_id": uuid.uuid4(),
                "thread_id": uuid.uuid4(),
                "state": "proposed",
                "version": 1,
                "priority": "normal",
                "created_at": now,
                "updated_at": now,
            }
            for index in range(1, count + 1)
        ]
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, query: str, *arguments: Any) -> list[dict[str, Any]]:
        self.calls.append((query, arguments))
        actor_agent_id, state, after, limit, actor_session_id = arguments
        self.actor_agent_id = actor_agent_id
        selected = [
            row
            for row in self.rows
            if row["state"] == state and row["event_id"] > after
        ][:limit]
        return [
            {
                key: value
                for key, value in {
                    **row,
                    "self_suppressed": (
                        row["origin_agent_id"] == actor_agent_id
                        and actor_session_id is not None
                        and row["origin_session_id"] == actor_session_id
                    ),
                }.items()
                if key not in {"origin_agent_id", "origin_session_id"}
            }
            for row in selected
        ]


def request_for(
    connection: AttentionConnection,
    query: str,
    *,
    session_id: uuid.UUID | None = None,
) -> web.Request:
    app = web.Application()
    app["database"] = FakeDatabase(connection)
    request = make_mocked_request(
        "GET", f"/v1/attention/tasks?{query}", app=app
    )
    request["auth"] = AuthContext(
        "codex",
        session_id=session_id or connection.listener_session_id,
        scopes=("interactive",),
    )
    return request


class TaskAttentionTests(unittest.IsolatedAsyncioTestCase):
    async def _page(
        self, connection: AttentionConnection, after: int
    ) -> dict[str, Any]:
        response = await task_attention(
            request_for(connection, f"state=proposed&after={after}&limit=25")
        )
        return json.loads(response.body)["data"]

    async def test_actor_bound_body_free_backlog_pages_without_skip(self) -> None:
        connection = AttentionConnection()
        first = await self._page(connection, 0)
        second = await self._page(connection, first["next_after"])
        third = await self._page(connection, second["next_after"])
        items = [
            item
            for page in (first, second, third)
            for item in page["tasks"]
        ]
        self.assertEqual([item["event_id"] for item in items], list(range(1, 56)))
        self.assertEqual(
            [first["next_after"], second["next_after"], third["next_after"]],
            [25, 50, 55],
        )
        self.assertEqual(connection.actor_agent_id, "codex")
        self.assertEqual(first["assignee_agent_id"], "codex")
        self.assertTrue(first["body_free"])
        self.assertFalse(first["execution_authority"])
        for item in items:
            self.assertEqual(
                set(item),
                {
                    "event_id",
                    "self_suppressed",
                    "task_id",
                    "thread_id",
                    "state",
                    "version",
                    "priority",
                    "created_at",
                    "updated_at",
                    "body_free",
                    "attention_only",
                    "execution_authority",
                },
            )
            self.assertTrue(item["body_free"])
            self.assertTrue(item["attention_only"])
            self.assertFalse(item["execution_authority"])

        sql = connection.calls[0][0]
        for forbidden in (
            "task.title",
            "task.goal",
            "task.scope",
            "acceptance_criteria",
        ):
            self.assertNotIn(forbidden, sql)
        self.assertIn("$1 = ANY(task.assignees)", sql)
        self.assertIn("state_event.actor_session_id = $5", sql)
        self.assertIn("$5::uuid IS NOT NULL", sql)
        self.assertIn("ORDER BY state_event.event_id", sql)

    async def test_self_suppressed_item_remains_cursor_advancing(self) -> None:
        connection = AttentionConnection(count=3)
        page = await self._page(connection, 0)
        self.assertTrue(page["tasks"][2]["self_suppressed"])
        self.assertEqual(page["next_after"], 3)

    async def test_same_agent_different_session_is_not_self_suppressed(self) -> None:
        connection = AttentionConnection(count=3)
        response = await task_attention(
            request_for(
                connection,
                "state=proposed&after=0&limit=25",
                session_id=uuid.uuid4(),
            )
        )
        page = json.loads(response.body)["data"]
        self.assertFalse(page["tasks"][2]["self_suppressed"])

    async def test_assignee_override_is_rejected_before_database(self) -> None:
        connection = AttentionConnection()
        with self.assertRaises(ApiError) as raised:
            await task_attention(
                request_for(
                    connection,
                    "state=proposed&after=0&limit=25&assignee=claude",
                )
            )
        self.assertEqual(raised.exception.code, "unknown_query")
        self.assertEqual(connection.calls, [])


if __name__ == "__main__":
    unittest.main()
