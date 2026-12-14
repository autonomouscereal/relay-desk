from __future__ import annotations

import json
import unittest
import uuid
from typing import Any

from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from backend.auth import AuthContext
from backend.mutation import (
    _idempotency_actor_key,
    execute_mutation,
    mutation_success,
)


class AsyncContext:
    def __init__(self, value: Any = None) -> None:
        self.value = value

    async def __aenter__(self) -> Any:
        return self.value

    async def __aexit__(self, *_arguments: Any) -> bool:
        return False


class FakeConnection:
    def __init__(self) -> None:
        self.records: dict[tuple[str, str], dict[str, Any]] = {}

    def transaction(self) -> AsyncContext:
        return AsyncContext()

    async def fetchrow(self, query: str, *arguments: Any) -> dict[str, Any] | None:
        if "FROM agent_coordination.idempotency_records" not in query:
            raise AssertionError(f"unexpected fetchrow query: {query}")
        return self.records.get((arguments[0], arguments[1]))

    async def execute(self, query: str, *arguments: Any) -> None:
        if "pg_advisory_xact_lock" in query:
            return
        if "INSERT INTO agent_coordination.idempotency_records" not in query:
            raise AssertionError(f"unexpected execute query: {query}")
        actor_key, key, digest, status, body, event_id = arguments
        self.records[(actor_key, key)] = {
            "request_sha256": digest,
            "response_status": status,
            "response_body": body,
            "event_id": event_id,
        }


class FakePool:
    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection

    def acquire(self) -> AsyncContext:
        return AsyncContext(self.connection)


class FakeDatabase:
    def __init__(self, connection: FakeConnection) -> None:
        self.pool = FakePool(connection)

    def require_pool(self) -> FakePool:
        return self.pool


class IdempotencyAuthorityTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _request(database: FakeDatabase, context: AuthContext):
        app = web.Application()
        app["database"] = database
        request = make_mocked_request(
            "POST",
            "/v1/replay-isolation",
            headers={"Idempotency-Key": "replay-isolation-0001"},
            app=app,
        )
        request["auth"] = context
        return request

    async def test_replay_is_isolated_by_exact_token_and_session(self) -> None:
        connection = FakeConnection()
        database = FakeDatabase(connection)
        first_token = uuid.uuid4()
        second_token = uuid.uuid4()
        first_session = uuid.uuid4()
        second_session = uuid.uuid4()
        calls = 0

        async def operation(_connection: Any, _key: str):
            nonlocal calls
            calls += 1
            return mutation_success({"operation_call": calls}, calls)

        contexts = [
            AuthContext(
                "codex",
                session_id=first_session,
                scopes=("interactive",),
                token_id=first_token,
            ),
            AuthContext(
                "codex",
                session_id=first_session,
                scopes=("interactive",),
                token_id=first_token,
            ),
            AuthContext(
                "codex",
                session_id=second_session,
                scopes=("interactive",),
                token_id=first_token,
            ),
            AuthContext(
                "codex",
                session_id=first_session,
                scopes=("interactive",),
                token_id=second_token,
            ),
        ]

        operation_calls = []
        for context in contexts:
            response = await execute_mutation(
                self._request(database, context),
                {"same": "logical payload"},
                operation,
            )
            body = json.loads(response.body)
            operation_calls.append(body["data"]["operation_call"])

        self.assertEqual(operation_calls, [1, 1, 2, 3])
        self.assertEqual(calls, 3)
        self.assertEqual(len(connection.records), 3)

    def test_admin_and_dev_keep_non_token_namespaces(self) -> None:
        self.assertEqual(
            _idempotency_actor_key(
                AuthContext("human-admin", is_admin=True, scopes=("admin",))
            ),
            "human-admin",
        )
        self.assertEqual(
            _idempotency_actor_key(AuthContext("codex", scopes=("agent",))),
            "codex",
        )

    def test_non_token_session_still_gets_exact_session_partition(self) -> None:
        session_id = uuid.uuid4()
        self.assertEqual(
            _idempotency_actor_key(
                AuthContext(
                    "codex",
                    session_id=session_id,
                    scopes=("agent",),
                    session_kind="legacy",
                )
            ),
            f"codex:session:{session_id}",
        )


if __name__ == "__main__":
    unittest.main()
