from __future__ import annotations

import asyncio
import json
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import asyncpg
from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from backend.api_channels import (
    CHANNEL_LOCK_NAMESPACE,
    GLOBAL_CHANNEL_KEY,
    MAX_CHANNEL_BODY_CHARS,
    MAX_CHANNEL_PAYLOAD_BYTES,
    _channel_for_actor,
    _ensure_channel_record,
    _feed_item,
    _validate_referral,
    aggregate_channel_feed,
    channel_feed,
    post_channel_message,
)
from backend.api_coordination import create_task, post_message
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


def actor(agent_id: str = "codex") -> AuthContext:
    return AuthContext(
        agent_id,
        session_id=uuid.uuid4(),
        scopes=("interactive",),
        token_id=uuid.uuid4(),
        session_kind="interactive",
        session_fresh=True,
    )


def request_for(
    method: str,
    path: str,
    auth: AuthContext,
    *,
    thread_id: uuid.UUID | None = None,
    query: str = "",
    database: Any | None = None,
) -> web.Request:
    target = path + (f"?{query}" if query else "")
    app = web.Application()
    app["config"] = SimpleNamespace(
        max_json_bytes=1_048_576,
        channel_message_rate_limit=60,
    )
    if database is not None:
        app["database"] = database
    request = make_mocked_request(
        method,
        target,
        match_info={"thread_id": str(thread_id)} if thread_id else {},
        app=app,
    )
    request["auth"] = auth
    return request


class ConcurrentChannelStore:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.contended = 0
        self.registry_inserts = 0
        self.enabled = ["claude", "codex"]
        self.channel: dict[str, Any] | None = None
        self.pending_threads: dict[uuid.UUID, dict[str, Any]] = {}
        self.lock_arguments: list[tuple[Any, ...]] = []


class ConcurrentEnsureConnection:
    def __init__(self, store: ConcurrentChannelStore) -> None:
        self.store = store

    async def execute(self, query: str, *_arguments: Any) -> str:
        if "pg_advisory_xact_lock" in query:
            self.store.lock_arguments.append(_arguments)
            if self.store.lock.locked():
                self.store.contended += 1
            await self.store.lock.acquire()
            await asyncio.sleep(0)
        return "OK"

    async def fetchval(self, query: str, *arguments: Any) -> str:
        if "set_config('lock_timeout'" in query:
            return arguments[0]
        raise AssertionError(query)

    async def fetch(self, query: str, *_arguments: Any) -> list[dict[str, str]]:
        if "FROM agent_coordination.agents" in query:
            return [{"agent_id": item} for item in self.store.enabled]
        raise AssertionError(query)

    async def fetchrow(self, query: str, *arguments: Any) -> dict[str, Any] | None:
        if "FROM agent_coordination.coordination_channels channel" in query:
            return dict(self.store.channel) if self.store.channel else None
        if "UPDATE agent_coordination.threads" in query:
            assert self.store.channel is not None
            self.store.channel["participants"] = list(arguments[1])
            self.store.channel["title"] = arguments[2]
            result = {
                "thread_id": self.store.channel["thread_id"],
                "title": self.store.channel["title"],
                "participants": list(self.store.channel["participants"]),
            }
            self.store.lock.release()
            return result
        if "INSERT INTO agent_coordination.threads" in query:
            thread_id, title, participants, _metadata = arguments
            self.store.pending_threads[thread_id] = {
                "thread_id": thread_id,
                "title": title,
                "participants": list(participants),
            }
            return dict(self.store.pending_threads[thread_id])
        if "INSERT INTO agent_coordination.coordination_channels" in query:
            thread_id, kind, channel_key = arguments
            if self.store.channel is not None:
                raise AssertionError("unique channel registry key was inserted twice")
            thread = self.store.pending_threads[thread_id]
            self.store.channel = {
                **thread,
                "kind": kind,
                "channel_key": channel_key,
                "created_at": datetime.now(timezone.utc),
            }
            self.store.registry_inserts += 1
            result = {
                key: self.store.channel[key]
                for key in ("thread_id", "kind", "channel_key", "created_at")
            }
            self.store.lock.release()
            return result
        raise AssertionError(query)


class ChannelEnsureTests(unittest.IsolatedAsyncioTestCase):
    def test_listener_safe_body_limit_is_two_thousand(self) -> None:
        self.assertEqual(MAX_CHANNEL_BODY_CHARS, 2_000)

    async def test_two_token_race_ensures_one_global_thread(self) -> None:
        store = ConcurrentChannelStore()
        first_actor = actor("codex")
        second_actor = actor("claude")
        self.assertNotEqual(first_actor.token_id, second_actor.token_id)

        async def ensure(auth: AuthContext) -> tuple[dict[str, Any], bool]:
            return await _ensure_channel_record(
                ConcurrentEnsureConnection(store),
                auth,
                kind="global",
                channel_key=GLOBAL_CHANNEL_KEY,
                title="Relay Global Lobby",
                participants=[],
            )

        first, second = await asyncio.gather(
            ensure(first_actor), ensure(second_actor)
        )
        self.assertEqual(first[0]["thread_id"], second[0]["thread_id"])
        self.assertEqual({first[1], second[1]}, {False, True})
        self.assertEqual(store.registry_inserts, 1)
        self.assertGreaterEqual(store.contended, 1)
        self.assertEqual(store.channel["participants"], ["claude", "codex"])
        self.assertEqual(
            store.lock_arguments,
            [
                (CHANNEL_LOCK_NAMESPACE, "global:lobby"),
                (CHANNEL_LOCK_NAMESPACE, "global:lobby"),
            ],
        )

    async def test_global_reconcile_removes_disabled_members(self) -> None:
        store = ConcurrentChannelStore()
        thread_id = uuid.uuid4()
        store.channel = {
            "thread_id": thread_id,
            "kind": "global",
            "channel_key": "lobby",
            "created_at": datetime.now(timezone.utc),
            "title": "Relay Global Lobby",
            "participants": ["claude", "codex", "disabled-agent"],
        }
        channel, created = await _ensure_channel_record(
            ConcurrentEnsureConnection(store),
            actor(),
            kind="global",
            channel_key="lobby",
            title="Relay Global Lobby",
            participants=[],
        )
        self.assertFalse(created)
        self.assertEqual(channel["participants"], ["claude", "codex"])

    async def test_advisory_lock_timeout_has_bounded_retry_contract(self) -> None:
        class TimeoutConnection:
            async def fetchval(self, query: str, *arguments: Any) -> str:
                self.timeout_query = query
                return arguments[0]

            async def execute(self, _query: str, *_arguments: Any) -> str:
                raise asyncpg.LockNotAvailableError("lock timeout")

        with self.assertRaises(ApiError) as raised:
            await _ensure_channel_record(
                TimeoutConnection(),
                actor(),
                kind="global",
                channel_key="lobby",
                title="Relay Global Lobby",
                participants=[],
                lock_timeout_ms=750,
            )
        self.assertEqual(raised.exception.status, 503)
        self.assertEqual(raised.exception.code, "channel_lock_timeout")
        self.assertEqual(raised.exception.details["lock_timeout_ms"], 750)
        self.assertEqual(raised.exception.response().headers["Retry-After"], "1")

    def test_migration_has_registry_uniqueness_and_task_guard(self) -> None:
        migration = (
            Path(__file__).resolve().parents[2]
            / "migrations"
            / "004_coordination_channels.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("UNIQUE (kind, channel_key)", migration)
        self.assertIn("thread_id uuid PRIMARY KEY", migration)
        self.assertIn("ON DELETE RESTRICT", migration)
        self.assertIn("tasks_require_ordinary_thread", migration)
        self.assertIn("channel_messages_are_server_validated", migration)


class VisibilityConnection:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self.row = row

    async def fetchrow(self, _query: str, *_arguments: Any) -> dict[str, Any] | None:
        return self.row


class ChannelVisibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_project_feed_rejects_nonmember(self) -> None:
        row = {
            "thread_id": uuid.uuid4(),
            "kind": "project",
            "channel_key": "relay",
            "created_at": datetime.now(timezone.utc),
            "title": "Relay",
            "participants": ["claude"],
            "actor_enabled": True,
        }
        with self.assertRaises(ApiError) as raised:
            await _channel_for_actor(
                VisibilityConnection(row), row["thread_id"], actor("codex")
            )
        self.assertEqual(raised.exception.code, "channel_forbidden")

    async def test_enabled_agent_can_see_global_channel_before_reconcile(self) -> None:
        row = {
            "thread_id": uuid.uuid4(),
            "kind": "global",
            "channel_key": "lobby",
            "created_at": datetime.now(timezone.utc),
            "title": "Relay Global Lobby",
            "participants": ["claude"],
            "actor_enabled": True,
        }
        visible = await _channel_for_actor(
            VisibilityConnection(row), row["thread_id"], actor("codex")
        )
        self.assertEqual(visible["channel_key"], "lobby")


class FeedConnection:
    def __init__(self, thread_id: uuid.UUID, count: int = 45) -> None:
        self.thread_id = thread_id
        self.rows = [self._row(index) for index in range(1, count + 1)]

    def _row(self, event_id: int) -> dict[str, Any]:
        return {
            "event_id": event_id,
            "message_id": uuid.uuid4(),
            "thread_id": self.thread_id,
            "sender_agent_id": "claude",
            "sender_session_id": uuid.uuid4(),
            "recipients": ["codex"],
            "type": "STATUS",
            "body": f"status-{event_id}",
            "reply_to": None,
            "requires_ack": False,
            "priority": "normal",
            "payload": {
                "channel_kind": "project",
                "channel_key": "relay",
                "execution_authority": False,
            },
            "artifacts": [],
            "created_at": datetime.now(timezone.utc),
            "channel_kind": "project",
            "channel_key": "relay",
            "channel_title": "Relay",
        }

    async def fetchrow(self, query: str, *_arguments: Any) -> dict[str, Any] | None:
        if "FROM agent_coordination.coordination_channels channel" in query:
            return {
                "thread_id": self.thread_id,
                "kind": "project",
                "channel_key": "relay",
                "created_at": datetime.now(timezone.utc),
                "title": "Relay",
                "participants": ["claude", "codex"],
                "actor_enabled": True,
            }
        raise AssertionError(query)

    async def fetch(self, query: str, *arguments: Any) -> list[dict[str, Any]]:
        if "FROM agent_coordination.messages message" not in query:
            raise AssertionError(query)
        after = arguments[1]
        limit = arguments[2]
        return [row for row in self.rows if row["event_id"] > after][:limit]


class ChannelFeedTests(unittest.IsolatedAsyncioTestCase):
    def test_stale_referral_is_cursor_advancing_tombstone(self) -> None:
        connection = FeedConnection(uuid.uuid4(), count=1)
        row = connection.rows[0]
        row["type"] = "REFERRAL"
        row["payload"] = {
            "target_thread_id": str(uuid.uuid4()),
            "target_task_id": str(uuid.uuid4()),
            "channel_kind": "project",
            "channel_key": "relay",
            "execution_authority": False,
        }
        row["referral_state"] = "tombstone"
        row["referral_reason"] = "target_task_missing_or_reassigned"
        item = _feed_item(row)
        self.assertEqual(item["event_id"], 1)
        self.assertTrue(item["referral"]["tombstone"])
        self.assertEqual(
            item["referral"]["reason"], "target_task_missing_or_reassigned"
        )

    async def _page_exact(
        self, connection: FeedConnection, after: int
    ) -> dict[str, Any]:
        response = await channel_feed(
            request_for(
                "GET",
                f"/v1/channels/{connection.thread_id}/feed",
                actor(),
                thread_id=connection.thread_id,
                query=f"after={after}&limit=20",
                database=FakeDatabase(connection),
            )
        )
        return json.loads(response.body)["data"]

    async def _page_aggregate(
        self, connection: FeedConnection, after: int
    ) -> dict[str, Any]:
        response = await aggregate_channel_feed(
            request_for(
                "GET",
                "/v1/channels/feed",
                actor(),
                query=f"kind=project&after={after}&limit=20",
                database=FakeDatabase(connection),
            )
        )
        return json.loads(response.body)["data"]

    async def test_exact_feed_pages_more_than_twenty_without_skip(self) -> None:
        connection = FeedConnection(uuid.uuid4())
        first = await self._page_exact(connection, 0)
        second = await self._page_exact(connection, first["next_after"])
        third = await self._page_exact(connection, second["next_after"])
        event_ids = [
            item["event_id"]
            for page in (first, second, third)
            for item in page["messages"]
        ]
        self.assertEqual(event_ids, list(range(1, 46)))
        self.assertEqual([first["next_after"], second["next_after"], third["next_after"]], [20, 40, 45])

    async def test_aggregate_feed_pages_backlog_without_fixed_channel_cap(self) -> None:
        connection = FeedConnection(uuid.uuid4())
        first = await self._page_aggregate(connection, 0)
        second = await self._page_aggregate(connection, first["next_after"])
        third = await self._page_aggregate(connection, second["next_after"])
        event_ids = [
            item["event_id"]
            for page in (first, second, third)
            for item in page["messages"]
        ]
        self.assertEqual(event_ids, list(range(1, 46)))
        self.assertTrue(
            all(
                item["execution_authority"] is False
                for page in (first, second, third)
                for item in page["messages"]
            )
        )


class MessageConnection:
    def __init__(self, thread_id: uuid.UUID, *, recent_count: int = 0) -> None:
        self.thread_id = thread_id
        self.recent_count = recent_count
        self.members = ["claude", "codex", "hermes"]
        self.target_thread_id = uuid.uuid4()
        self.target_task_id = uuid.uuid4()
        self.inserted_message: dict[str, Any] | None = None
        self.event_spec: Any | None = None

    async def fetchrow(self, query: str, *arguments: Any) -> dict[str, Any] | None:
        if "FROM agent_coordination.coordination_channels channel" in query:
            return {
                "thread_id": self.thread_id,
                "kind": "project",
                "channel_key": "relay",
                "created_at": datetime.now(timezone.utc),
                "title": "Relay",
                "participants": self.members,
                "actor_enabled": True,
            }
        if "SELECT thread.participants" in query:
            if arguments[0] != self.target_thread_id:
                return None
            return {
                "participants": ["codex", "claude"],
                "channel_kind": None,
                "actor_enabled": True,
            }
        if "AS message_count" in query:
            return {
                "message_count": self.recent_count,
                "retry_after_seconds": 7,
            }
        if "INSERT INTO agent_coordination.messages" in query:
            (
                message_id,
                thread_id,
                sender_agent_id,
                sender_session_id,
                recipients,
                message_type,
                body,
                payload,
            ) = arguments
            self.inserted_message = {
                "message_id": message_id,
                "thread_id": thread_id,
                "sender_agent_id": sender_agent_id,
                "sender_session_id": sender_session_id,
                "recipients": recipients,
                "type": message_type,
                "body": body,
                "reply_to": None,
                "requires_ack": False,
                "priority": "normal",
                "payload": payload,
                "artifacts": [],
                "created_at": datetime.now(timezone.utc),
            }
            return self.inserted_message
        raise AssertionError(query)

    async def fetch(self, query: str, *_arguments: Any) -> list[dict[str, str]]:
        if "FROM agent_coordination.agents" in query:
            return [{"agent_id": item} for item in self.members]
        raise AssertionError(query)

    async def fetchval(self, query: str, *_arguments: Any) -> Any:
        if "created_at >=" in query:
            return self.recent_count
        if "FROM agent_coordination.tasks" in query:
            return self.target_thread_id
        raise AssertionError(query)

    async def execute(self, _query: str, *_arguments: Any) -> str:
        return "OK"


async def run_operation(
    connection: Any,
    _request: web.Request,
    _logical: dict[str, Any],
    operation: Any,
    **_kwargs: Any,
) -> web.Response:
    result = await operation(connection, "channel-test-key")
    return web.json_response(result.body, status=result.status)


class ChannelMessageTests(unittest.IsolatedAsyncioTestCase):
    async def _post(
        self,
        connection: MessageConnection,
        body: dict[str, Any],
    ) -> web.Response:
        request = request_for(
            "POST",
            f"/v1/channels/{connection.thread_id}/messages",
            actor(),
            thread_id=connection.thread_id,
        )

        async def execute(
            request: web.Request,
            logical: dict[str, Any],
            operation: Any,
            **kwargs: Any,
        ) -> web.Response:
            return await run_operation(
                connection, request, logical, operation, **kwargs
            )

        async def emit(_connection: Any, spec: Any) -> dict[str, int]:
            connection.event_spec = spec
            return {"event_id": 77}

        with (
            patch(
                "backend.api_channels.json_body", new=AsyncMock(return_value=body)
            ),
            patch("backend.api_channels.execute_mutation", new=execute),
            patch("backend.api_channels.emit_event", new=emit),
        ):
            return await post_channel_message(request)

    async def test_server_computes_recipients_and_stamps_non_authority(self) -> None:
        connection = MessageConnection(uuid.uuid4())
        response = await self._post(
            connection,
            {"type": "STATUS", "body": "ready", "payload": {}},
        )
        data = json.loads(response.body)["data"]
        self.assertEqual(data["recipients"], ["claude", "hermes"])
        self.assertEqual(data["channel"]["kind"], "project")
        stored_payload = data["message"]["payload"]
        self.assertEqual(stored_payload["channel_kind"], "project")
        self.assertEqual(stored_payload["channel_key"], "relay")
        self.assertIs(stored_payload["execution_authority"], False)
        event_payload = connection.event_spec.payload
        self.assertTrue(event_payload["body_free"])
        self.assertNotIn("body", event_payload)
        self.assertNotIn("message", event_payload)
        self.assertEqual(event_payload["message_id"], data["message"]["message_id"])

    async def test_valid_referral_carries_only_validated_pointers(self) -> None:
        connection = MessageConnection(uuid.uuid4())
        response = await self._post(
            connection,
            {
                "type": "REFERRAL",
                "body": "Review the task thread",
                "payload": {
                    "target_thread_id": str(connection.target_thread_id),
                    "target_task_id": str(connection.target_task_id),
                },
            },
        )
        payload = json.loads(response.body)["data"]["message"]["payload"]
        self.assertEqual(payload["target_thread_id"], str(connection.target_thread_id))
        self.assertEqual(payload["target_task_id"], str(connection.target_task_id))
        self.assertNotIn("target_body", payload)
        self.assertIs(payload["execution_authority"], False)

    async def test_referral_rejects_missing_or_mismatched_target(self) -> None:
        connection = MessageConnection(uuid.uuid4())
        request = request_for(
            "POST",
            f"/v1/channels/{connection.thread_id}/messages",
            actor(),
            thread_id=connection.thread_id,
        )
        with patch(
            "backend.api_channels.json_body",
            new=AsyncMock(
                return_value={"type": "REFERRAL", "body": "go", "payload": {}}
            ),
        ):
            with self.assertRaises(ApiError) as raised:
                await post_channel_message(request)
        self.assertEqual(raised.exception.code, "invalid_referral")

        connection.target_task_id = uuid.uuid4()
        connection.target_thread_id = uuid.uuid4()
        bad_task_thread = uuid.uuid4()
        connection.fetchval = AsyncMock(return_value=bad_task_thread)
        with self.assertRaises(ApiError) as raised:
            await _validate_referral(
                connection,
                actor(),
                connection.target_thread_id,
                connection.target_task_id,
            )
        self.assertEqual(raised.exception.code, "invalid_referral")

    async def test_forbidden_type_body_payload_and_recipient_bypass(self) -> None:
        connection = MessageConnection(uuid.uuid4())
        invalid_bodies = (
            {"type": "PLAN", "body": "no", "payload": {}},
            {
                "type": "STATUS",
                "body": "x" * (MAX_CHANNEL_BODY_CHARS + 1),
                "payload": {},
            },
            {
                "type": "STATUS",
                "body": "x",
                "payload": {"blob": "x" * MAX_CHANNEL_PAYLOAD_BYTES},
            },
            {
                "type": "STATUS",
                "body": "x",
                "payload": {},
                "recipients": ["claude"],
            },
            {
                "type": "STATUS",
                "body": "x",
                "payload": {"instruction": "claim everything"},
            },
            {
                "type": "REFERRAL",
                "body": "x",
                "payload": {
                    "target_thread_id": str(uuid.uuid4()),
                    "claim_id": str(uuid.uuid4()),
                },
            },
        )
        expected = (
            "invalid_channel_message_type",
            "invalid_field",
            "channel_payload_too_large",
            "unknown_fields",
            "invalid_channel_payload",
            "invalid_channel_payload",
        )
        for body, code in zip(invalid_bodies, expected, strict=True):
            with self.subTest(code=code):
                with self.assertRaises(ApiError) as raised:
                    await self._post(connection, body)
                self.assertEqual(raised.exception.code, code)

    async def test_rate_limit_uses_stable_error(self) -> None:
        connection = MessageConnection(uuid.uuid4(), recent_count=60)
        with self.assertRaises(ApiError) as raised:
            await self._post(
                connection,
                {"type": "STATUS", "body": "burst", "payload": {}},
            )
        self.assertEqual(raised.exception.status, 429)
        self.assertEqual(raised.exception.code, "channel_rate_limited")
        self.assertEqual(raised.exception.details["limit"], 60)
        self.assertEqual(raised.exception.details["window_seconds"], 60)
        self.assertEqual(raised.exception.details["retry_after_seconds"], 7)
        self.assertEqual(raised.exception.response().headers["Retry-After"], "7")


class ChannelUseConnection:
    def __init__(self) -> None:
        self.calls = 0

    async def fetchrow(self, query: str, *_arguments: Any) -> dict[str, Any]:
        self.calls += 1
        if "FROM agent_coordination.threads" in query:
            return {"participants": ["claude", "codex"]}
        if "FROM agent_coordination.coordination_channels" in query:
            return {"kind": "project", "channel_key": "relay"}
        raise AssertionError(query)


class ChannelBypassTests(unittest.IsolatedAsyncioTestCase):
    async def _run_handler(
        self, handler: Any, body: dict[str, Any]
    ) -> ApiError:
        connection = ChannelUseConnection()
        request = request_for("POST", "/v1/mutation", actor())

        async def execute(
            request: web.Request,
            logical: dict[str, Any],
            operation: Any,
            **kwargs: Any,
        ) -> web.Response:
            return await run_operation(
                connection, request, logical, operation, **kwargs
            )

        with (
            patch(
                "backend.api_coordination.json_body",
                new=AsyncMock(return_value=body),
            ),
            patch("backend.api_coordination.execute_mutation", new=execute),
        ):
            try:
                await handler(request)
            except ApiError as error:
                return error
        raise AssertionError("handler unexpectedly accepted a channel bypass")

    async def test_generic_message_endpoint_rejects_channel_thread(self) -> None:
        thread_id = uuid.uuid4()
        error = await self._run_handler(
            post_message,
            {
                "thread_id": str(thread_id),
                "recipients": ["claude"],
                "type": "STATUS",
                "body": "bypass",
                "payload": {},
            },
        )
        self.assertEqual(error.code, "channel_endpoint_required")

    async def test_task_creation_rejects_channel_thread(self) -> None:
        thread_id = uuid.uuid4()
        error = await self._run_handler(
            create_task,
            {
                "thread_id": str(thread_id),
                "title": "not here",
                "goal": "must remain exact-scope",
                "assignees": ["claude"],
                "scope": {"paths": []},
                "acceptance_criteria": ["rejected"],
                "priority": "normal",
            },
        )
        self.assertEqual(error.code, "channel_task_forbidden")


if __name__ == "__main__":
    unittest.main()
