from __future__ import annotations

import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from aiohttp.test_utils import make_mocked_request

from backend.api_collaboration import (
    _attestation_session,
    _authorization_hash,
    _claim_covers,
    _current_acceptance_proposal_version,
    _mutation_resources_are_write_capable,
    _tool_class,
    _validated_authorization_hash,
    _window_representation,
    get_window,
    list_windows,
)
from backend.api_common import start_session
from backend.auth import (
    AuthContext,
    require_interactive_session,
    session_kind_for_scopes,
)
from backend.errors import ApiError


class ScopeAndSessionTests(unittest.IsolatedAsyncioTestCase):
    def test_scope_classification_is_exact(self) -> None:
        self.assertEqual(session_kind_for_scopes(("interactive",)), "interactive")
        self.assertEqual(session_kind_for_scopes(("dispatcher",)), "dispatcher")
        self.assertEqual(session_kind_for_scopes(("agent",)), "legacy")
        for scopes in (
            ("interactive", "dispatcher"),
            ("interactive", "extra"),
            (),
        ):
            with self.subTest(scopes=scopes), self.assertRaises(ApiError) as raised:
                session_kind_for_scopes(scopes)
            self.assertEqual(raised.exception.code, "invalid_token_scopes")

    def test_interactive_authority_requires_bound_fresh_session(self) -> None:
        session_id = uuid.uuid4()
        token_id = uuid.uuid4()
        request = make_mocked_request("POST", "/v1/tasks")
        request["auth"] = AuthContext(
            "codex",
            session_id=session_id,
            scopes=("interactive",),
            token_id=token_id,
            session_kind="interactive",
            session_fresh=True,
        )
        self.assertEqual(require_interactive_session(request).session_id, session_id)

        request["auth"] = AuthContext(
            "codex",
            session_id=session_id,
            scopes=("dispatcher",),
            token_id=token_id,
            session_kind="dispatcher",
            session_fresh=True,
        )
        with self.assertRaises(ApiError) as raised:
            require_interactive_session(request)
        self.assertEqual(raised.exception.code, "dispatcher_forbidden")

        request["auth"] = AuthContext(
            "codex",
            session_id=session_id,
            scopes=("interactive",),
            token_id=token_id,
            session_kind="interactive",
            session_fresh=False,
        )
        with self.assertRaises(ApiError) as raised:
            require_interactive_session(request)
        self.assertEqual(raised.exception.code, "session_stale")

    async def test_dispatcher_cannot_start_session(self) -> None:
        request = make_mocked_request(
            "POST", "/v1/agents/codex/sessions", match_info={"agent_id": "codex"}
        )
        request["auth"] = AuthContext(
            "codex", scopes=("dispatcher",), token_id=uuid.uuid4()
        )
        with self.assertRaises(ApiError) as raised:
            await start_session(request)
        self.assertEqual(raised.exception.code, "dispatcher_forbidden")

    async def test_dispatcher_cannot_read_window_authority(self) -> None:
        for handler, path in (
            (get_window, "/v1/collaboration-windows/00000000-0000-0000-0000-000000000001"),
            (list_windows, "/v1/collaboration-windows"),
        ):
            request = make_mocked_request("GET", path)
            request["auth"] = AuthContext(
                "codex", scopes=("dispatcher",), token_id=uuid.uuid4()
            )
            with self.subTest(handler=handler.__name__), self.assertRaises(
                ApiError
            ) as raised:
                await handler(request)
            self.assertEqual(raised.exception.code, "dispatcher_forbidden")

    async def test_long_lived_heartbeat_fresh_session_can_attest(self) -> None:
        class Connection:
            async def fetchrow(self, _query, *_arguments):
                return {
                    "started_at": datetime(2026, 7, 1, tzinfo=timezone.utc),
                    "ended_at": None,
                    "session_kind": "interactive",
                    "heartbeat_fresh": True,
                    "token_active": True,
                    "token_scopes": ["interactive"],
                }

        row = await _attestation_session(
            Connection(),
            agent_id="codex",
            session_id=uuid.uuid4(),
            token_id=uuid.uuid4(),
            liveness_seconds=45,
        )
        self.assertEqual(row["session_kind"], "interactive")


class AuthorizationDigestTests(unittest.TestCase):
    def test_digest_matches_cross_harness_vector(self) -> None:
        digest = _authorization_hash(
            agent_id="codex",
            session_id=uuid.UUID("11111111-1111-4111-8111-111111111111"),
            task_id=uuid.UUID("44444444-4444-4444-8444-444444444444"),
            tool_classes=["shell", "filesystem", "shell"],
            direct_user_prompt_sha256="a" * 64,
        )
        self.assertEqual(
            digest,
            "9da5cc7977e8ec594c8dabd2df6e2bf993a7390fc50d2194e4b86583a6896756",
        )

    def test_digest_binds_agent_session_and_prompt(self) -> None:
        common = {
            "task_id": uuid.UUID("44444444-4444-4444-8444-444444444444"),
            "tool_classes": ["filesystem"],
            "direct_user_prompt_sha256": "a" * 64,
        }
        first = _authorization_hash(
            agent_id="codex",
            session_id=uuid.UUID("11111111-1111-4111-8111-111111111111"),
            **common,
        )
        second = _authorization_hash(
            agent_id="claude",
            session_id=uuid.UUID("22222222-2222-4222-8222-222222222222"),
            **common,
        )
        self.assertNotEqual(first, second)

    def test_arbitrary_well_formed_digest_is_rejected(self) -> None:
        with self.assertRaises(ApiError) as raised:
            _validated_authorization_hash(
                "0" * 64,
                agent_id="codex",
                session_id=uuid.UUID("11111111-1111-4111-8111-111111111111"),
                task_id=uuid.UUID("44444444-4444-4444-8444-444444444444"),
                tool_classes=["filesystem", "shell"],
                direct_user_prompt_sha256="a" * 64,
            )
        self.assertEqual(raised.exception.code, "window_authorization_mismatch")

    def test_tool_class_grammar(self) -> None:
        self.assertEqual(_tool_class(" Git.Read "), "git.read")
        for invalid in ("", "1shell", "has space", "x" * 65):
            with self.subTest(value=invalid), self.assertRaises(ApiError):
                _tool_class(invalid)


class ClaimCoverageTests(unittest.TestCase):
    def test_parent_write_claim_covers_child_mutation(self) -> None:
        claimed = {
            "kind": "file",
            "key": "file:c:/work",
            "match_key": "c:/work",
            "mode": "write",
        }
        requested = {
            "kind": "file",
            "key": "file:c:/work/a.py",
            "match_key": "c:/work/a.py",
            "mode": "write",
        }
        self.assertTrue(_claim_covers(claimed, requested))
        self.assertFalse(_claim_covers(requested, claimed))

    def test_read_claim_does_not_cover_mutation(self) -> None:
        claimed = {
            "kind": "git",
            "key": "git:c:/repo#main",
            "match_key": "c:/repo#main",
            "mode": "read",
        }
        requested = dict(claimed, mode="write")
        self.assertFalse(_claim_covers(claimed, requested))


class MutationResourceModeTests(unittest.TestCase):
    def test_mutation_requires_every_resource_to_be_write_capable(self) -> None:
        self.assertTrue(
            _mutation_resources_are_write_capable(
                [{"mode": "write"}, {"mode": "exclusive"}]
            )
        )
        for mode in ("read", "shared"):
            with self.subTest(mode=mode):
                self.assertFalse(
                    _mutation_resources_are_write_capable(
                        [{"mode": "write"}, {"mode": mode}]
                    )
                )

    def test_empty_resource_set_is_not_write_capable(self) -> None:
        self.assertFalse(_mutation_resources_are_write_capable([]))


class FakeAcceptanceConnection:
    def __init__(
        self, transition_version: int | None, accepted_agents: list[str]
    ) -> None:
        self.transition_version = transition_version
        self.accepted_agents = accepted_agents
        self.transition_query = ""

    async def fetchval(self, query, *_arguments):
        self.transition_query = query
        return self.transition_version

    async def fetch(self, _query, *_arguments):
        return [{"agent_id": agent_id} for agent_id in self.accepted_agents]


class AcceptanceEpochTests(unittest.IsolatedAsyncioTestCase):
    async def test_current_task_uses_governing_acceptance_epoch(self) -> None:
        connection = FakeAcceptanceConnection(2, ["claude", "codex"])
        proposal_version = await _current_acceptance_proposal_version(
            connection,
            task_id=uuid.uuid4(),
            task_version=7,
            assignees=["claude", "codex"],
        )
        self.assertEqual(proposal_version, 1)
        self.assertIn("needs_reconciliation", connection.transition_query)

    async def test_missing_acceptance_transition_rejects_window(self) -> None:
        with self.assertRaises(ApiError) as raised:
            await _current_acceptance_proposal_version(
                FakeAcceptanceConnection(None, []),
                task_id=uuid.uuid4(),
                task_version=7,
                assignees=["claude", "codex"],
            )
        self.assertEqual(raised.exception.code, "window_task_acceptance_missing")

    async def test_both_exact_current_assignees_must_have_accepted(self) -> None:
        for accepted_agents in (["codex"], ["claude", "codex", "rogue"]):
            with self.subTest(accepted_agents=accepted_agents):
                with self.assertRaises(ApiError) as raised:
                    await _current_acceptance_proposal_version(
                        FakeAcceptanceConnection(2, accepted_agents),
                        task_id=uuid.uuid4(),
                        task_version=7,
                        assignees=["claude", "codex"],
                    )
                self.assertEqual(
                    raised.exception.code, "window_task_acceptance_incomplete"
                )


class FakeAttestationConnection:
    def __init__(self, attestations):
        self.attestations = attestations

    async def fetch(self, _query, *_arguments):
        return self.attestations


class DerivedStateTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _row(now: datetime) -> dict[str, object]:
        return {
            "window_id": uuid.uuid4(),
            "task_id": uuid.uuid4(),
            "task_version": 7,
            "acceptance_proposal_version": 1,
            "task_scope_sha256": "b" * 64,
            "assignees": ["claude", "codex"],
            "tool_classes": ["filesystem"],
            "reason": "bounded test",
            "lifecycle_state": "armed",
            "duration_seconds": 300,
            "liveness_seconds": 45,
            "attestation_deadline_at": now - timedelta(seconds=10),
            "activated_at": now - timedelta(seconds=5),
            "expires_at": now + timedelta(seconds=295),
            "created_at": now - timedelta(seconds=20),
            "revoked_at": None,
            "revoked_by_agent_id": None,
            "revoke_reason": None,
            "current_task_version": 7,
            "current_task_state": "in_progress",
            "current_task_scope": {"hash_fixture": True},
            "current_accepted_assignees": ["claude", "codex"],
            "acceptance_transition_exists": True,
            "observed_at": now,
        }

    @staticmethod
    def _attestation(agent_id: str, now: datetime) -> dict[str, object]:
        return {
            "agent_id": agent_id,
            "session_id": uuid.uuid4(),
            "direct_user_prompt_sha256": "a" * 64,
            "authorization_sha256": "c" * 64,
            "attested_at": now - timedelta(seconds=5),
            "session_kind": "interactive",
            "started_at": now - timedelta(seconds=10),
            "last_heartbeat_at": now - timedelta(seconds=1),
            "ended_at": None,
            "auth_token_id": uuid.uuid4(),
            "token_active": True,
            "token_scopes": ["interactive"],
            "token_agent_id": agent_id,
        }

    async def test_active_suspends_on_one_stale_heartbeat_without_touching_claims(
        self,
    ) -> None:
        from backend.validation import content_hash

        now = datetime(2026, 8, 1, tzinfo=timezone.utc)
        row = self._row(now)
        row["task_scope_sha256"] = content_hash(row["current_task_scope"])
        attestations = [
            self._attestation("claude", now),
            self._attestation("codex", now),
        ]
        active, _ = await _window_representation(
            FakeAttestationConnection(attestations), row
        )
        self.assertEqual(active["effective_state"], "active")

        attestations[0]["last_heartbeat_at"] = now - timedelta(seconds=46)
        suspended, _ = await _window_representation(
            FakeAttestationConnection(attestations), row
        )
        self.assertEqual(suspended["effective_state"], "suspended")
        self.assertIn("heartbeat_stale:claude", suspended["suspension_reasons"])

    async def test_armed_window_requires_exact_assignee_attestor_set(self) -> None:
        from backend.validation import content_hash

        now = datetime(2026, 8, 1, tzinfo=timezone.utc)
        row = self._row(now)
        row["task_scope_sha256"] = content_hash(row["current_task_scope"])
        attestations = [
            self._attestation("codex", now),
            self._attestation("rogue-agent", now),
        ]
        result, _ = await _window_representation(
            FakeAttestationConnection(attestations), row
        )
        self.assertEqual(result["effective_state"], "suspended")
        self.assertIn("attestation_set_mismatch", result["suspension_reasons"])


class MigrationContractTests(unittest.TestCase):
    def test_migration_is_additive_and_keeps_event_hash_shape(self) -> None:
        path = (
            Path(__file__).resolve().parents[2]
            / "migrations"
            / "003_active_tool_windows.sql"
        )
        sql = path.read_text(encoding="utf-8")
        self.assertIn("collaboration_windows", sql)
        self.assertIn("collaboration_window_attestations", sql)
        self.assertIn("collaboration_attestations_are_immutable", sql)
        self.assertIn("collaboration_attestation_is_authorized", sql)
        self.assertIn("acceptance_proposal_version", sql)
        self.assertIn("collaboration_window_is_accepted", sql)
        self.assertIn("validate_collaboration_window", sql)
        self.assertIn("reset_transition.to_state", sql)
        self.assertIn("'proposed', 'needs_reconciliation'", sql)
        self.assertIn("valid_tool_classes", sql)
        self.assertIn("ARRAY['interactive']::text[]", sql)
        self.assertIn("ARRAY['dispatcher']::text[]", sql)
        self.assertIn("ALTER COLUMN scopes SET DEFAULT", sql)
        self.assertNotIn("ALTER TABLE agent_coordination.events", sql)
        window_table, attestation_table = sql.split(
            "CREATE TABLE IF NOT EXISTS agent_coordination.collaboration_window_attestations"
        )
        self.assertNotIn("authorization_sha256", window_table)
        self.assertIn("authorization_sha256", attestation_table)


if __name__ == "__main__":
    unittest.main()
