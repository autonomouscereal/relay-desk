from __future__ import annotations

import unittest
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from backend.api_coordination import (
    CLAIMABLE_TASK_STATES,
    _authorize_claim_release,
    _authorize_task_transition,
    acquire_claim,
    decide_recovery,
    release_claim,
    renew_claim,
)
from backend.auth import AuthContext
from backend.db import fetch_events, jsonable, recompute_event_hash
from backend.errors import ApiError


def task_record() -> dict[str, object]:
    return {
        "participants": ["coordinator", "worker-a", "worker-b", "reviewer"],
        "assignees": ["worker-a", "worker-b"],
        "coordinator_agent_id": "coordinator",
    }


class TaskAuthorizationTests(unittest.TestCase):
    def test_unrelated_agent_cannot_mutate_task(self) -> None:
        with self.assertRaises(ApiError) as raised:
            _authorize_task_transition(
                AuthContext("outsider"), task_record(), "blocked"
            )
        self.assertEqual(raised.exception.code, "task_forbidden")

    def test_worker_cannot_verify_or_complete_own_task(self) -> None:
        for state in ("verified", "complete", "failed"):
            with self.subTest(state=state), self.assertRaises(ApiError):
                _authorize_task_transition(
                    AuthContext("worker-a"), task_record(), state
                )

    def test_independent_participant_can_verify(self) -> None:
        _authorize_task_transition(
            AuthContext("reviewer"), task_record(), "verified"
        )

    def test_nonparticipant_cannot_verify(self) -> None:
        with self.assertRaises(ApiError) as raised:
            _authorize_task_transition(
                AuthContext("outsider"), task_record(), "verified"
            )
        self.assertEqual(raised.exception.code, "task_forbidden")

    def test_admin_can_verify_but_cannot_accept_for_assignee(self) -> None:
        admin = AuthContext("human-admin", is_admin=True, scopes=("admin",))
        _authorize_task_transition(admin, task_record(), "verified")
        with self.assertRaises(ApiError) as raised:
            _authorize_task_transition(admin, task_record(), "accepted")
        self.assertEqual(raised.exception.code, "assignee_required")

    def test_claimable_states_fail_closed(self) -> None:
        self.assertEqual(
            CLAIMABLE_TASK_STATES, {"accepted", "claimed", "in_progress"}
        )


class ClaimReleaseAuthorizationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.agent_id = "worker-a"
        self.session_id = uuid.uuid4()
        self.token_id = uuid.uuid4()
        self.claim_set_id = uuid.uuid4()
        self.actor = AuthContext(
            self.agent_id,
            session_id=self.session_id,
            scopes=("interactive",),
            token_id=self.token_id,
            session_kind="interactive",
            session_fresh=False,
        )

    def _request(self, path: str) -> web.Request:
        app = {"config": SimpleNamespace(max_json_bytes=4096)}
        request = make_mocked_request(
            "POST",
            path,
            match_info={"claim_set_id": str(self.claim_set_id)},
            app=app,
        )
        request["auth"] = self.actor
        return request

    async def test_stale_owner_can_enter_exact_release_but_not_acquire_or_renew(
        self,
    ) -> None:
        for handler, path in (
            (acquire_claim, "/v1/claims/acquire"),
            (renew_claim, f"/v1/claims/{self.claim_set_id}/renew"),
        ):
            with (
                self.subTest(handler=handler.__name__),
                self.assertRaises(ApiError) as raised,
            ):
                await handler(self._request(path))
            self.assertEqual(raised.exception.code, "session_stale")

        body = {
            "session_id": str(self.session_id),
            "fencing_token": 17,
            "reason": "stale owner cleanup",
        }
        sentinel = web.json_response({"ok": True})
        with (
            patch(
                "backend.api_coordination.json_body",
                new=AsyncMock(return_value=body),
            ),
            patch(
                "backend.api_coordination.execute_mutation",
                new=AsyncMock(return_value=sentinel),
            ) as execute,
        ):
            response = await release_claim(
                self._request(f"/v1/claims/{self.claim_set_id}/release")
            )
        self.assertIs(response, sentinel)
        execute.assert_awaited_once()

    def test_release_authorization_requires_exact_owner_session_and_fence(self) -> None:
        claim = {
            "owner_agent_id": self.agent_id,
            "owner_session_id": self.session_id,
            "fencing_token": 17,
        }
        _authorize_claim_release(self.actor, claim, self.session_id, 17)

        mismatches = (
            ({**claim, "owner_agent_id": "worker-b"}, self.session_id, 17),
            ({**claim, "owner_session_id": uuid.uuid4()}, self.session_id, 17),
            (claim, self.session_id, 18),
        )
        for mismatched_claim, session_id, fencing_token in mismatches:
            with (
                self.subTest(claim=mismatched_claim, fencing_token=fencing_token),
                self.assertRaises(ApiError) as raised,
            ):
                _authorize_claim_release(
                    self.actor, mismatched_claim, session_id, fencing_token
                )
            self.assertEqual(raised.exception.code, "fencing_mismatch")


class FakeEventConnection:
    def __init__(self) -> None:
        self.query = ""
        self.arguments: tuple[object, ...] = ()

    async def fetch(self, query: str, *arguments: object):
        self.query = query
        self.arguments = arguments
        return []


class EventSecurityTests(unittest.IsolatedAsyncioTestCase):
    async def test_recovery_decision_rejects_non_admin_before_mutation(self) -> None:
        request = make_mocked_request(
            "POST",
            "/v1/claims/00000000-0000-0000-0000-000000000001/recovery-decision",
            match_info={"claim_set_id": "00000000-0000-0000-0000-000000000001"},
        )
        request["auth"] = AuthContext("worker-a")
        with self.assertRaises(ApiError) as raised:
            await decide_recovery(request)
        self.assertEqual(raised.exception.code, "admin_required")

    async def test_replay_query_is_identity_scoped_and_message_specific(self) -> None:
        connection = FakeEventConnection()
        await fetch_events(
            connection, 9, 25, actor_agent_id="worker-a", is_admin=False
        )
        self.assertEqual(connection.arguments, (9, None, None, 25, False, "worker-a"))
        self.assertIn("e.actor_agent_id = $6", connection.query)
        self.assertIn("$6 = ANY(e.recipients)", connection.query)
        self.assertIn("e.message_id IS NULL", connection.query)
        self.assertIn("ANY(th.participants)", connection.query)

    def test_event_hash_recomputes_from_api_timestamp(self) -> None:
        event = {
            "event_id": 42,
            "event_uuid": uuid.UUID("00000000-0000-0000-0000-000000000042"),
            "schema_version": 1,
            "protocol_version": "ACP/1.0",
            "event_type": "STATUS",
            "idempotency_key": "hash-test-0001",
            "actor_agent_id": "worker-a",
            "actor_session_id": None,
            "thread_id": None,
            "task_id": None,
            "message_id": None,
            "claim_set_id": None,
            "artifact_id": None,
            "approval_id": None,
            "correlation_id": uuid.UUID("00000000-0000-0000-0000-000000000043"),
            "causation_id": None,
            "recipients": ["worker-b"],
            "ack_required": False,
            "payload": {"status": "ready"},
            "occurred_at": datetime(2026, 8, 1, 6, 30, tzinfo=timezone.utc),
            "previous_event_hash": "0" * 64,
        }
        api_event = jsonable(event)
        api_event["event_hash"] = recompute_event_hash(event)
        self.assertEqual(api_event["occurred_at"], "2026-08-01T06:30:00Z")
        self.assertEqual(
            api_event["event_hash"], recompute_event_hash(api_event)
        )


if __name__ == "__main__":
    unittest.main()
