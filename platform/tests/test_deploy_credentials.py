from __future__ import annotations

import hashlib
import inspect
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, call, patch

from deploy import provision_scoped_tokens, rotate_agent_token


class ScopedCredentialDeploymentTests(unittest.TestCase):
    def test_interactive_and_dispatcher_vault_keys_are_distinct(self) -> None:
        for record in provision_scoped_tokens.AGENTS.values():
            self.assertNotEqual(
                record["interactive_vault_key"], record["dispatcher_vault_key"]
            )

    def test_provisioning_never_prints_or_returns_bearer_material(self) -> None:
        source = inspect.getsource(provision_scoped_tokens)
        self.assertNotIn("print(dispatcher_token", source)
        self.assertNotIn("print(interactive_token", source)
        self.assertIn('"secret_material_logged": False', source)
        self.assertIn("reconcile_vault_after_error", source)
        self.assertIn("async with connection.transaction()", source)

    def test_scopes_are_separate_and_combination_is_rejected(self) -> None:
        source = inspect.getsource(provision_scoped_tokens)
        self.assertIn("ARRAY['interactive']::text[]", source)
        self.assertIn("ARRAY['dispatcher']::text[]", source)
        self.assertIn(
            "one credential cannot combine interactive and dispatcher scopes", source
        )

    def test_provisioner_owns_only_the_dispatch_disable_marker_it_creates(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "runtime" / "DISPATCH_DISABLED"
            with patch.object(
                provision_scoped_tokens, "DISPATCH_DISABLE_MARKER", marker
            ):
                self.assertTrue(provision_scoped_tokens.suspend_dispatcher())
                self.assertTrue(marker.exists())
                provision_scoped_tokens.resume_dispatcher(True)
                self.assertFalse(marker.exists())

                marker.touch()
                self.assertFalse(provision_scoped_tokens.suspend_dispatcher())
                provision_scoped_tokens.resume_dispatcher(False)
                self.assertTrue(marker.exists())

    def test_provisioning_failure_leaves_dispatcher_disabled(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "runtime" / "DISPATCH_DISABLED"
            with (
                patch.object(
                    provision_scoped_tokens, "DISPATCH_DISABLE_MARKER", marker
                ),
                patch.object(
                    provision_scoped_tokens,
                    "build_parser",
                    return_value=MagicMock(
                        parse_args=MagicMock(return_value=MagicMock(agent="codex"))
                    ),
                ),
                patch.object(
                    provision_scoped_tokens,
                    "provision",
                    AsyncMock(side_effect=RuntimeError("synthetic failure")),
                ),
            ):
                with self.assertRaisesRegex(RuntimeError, "synthetic failure"):
                    provision_scoped_tokens.main()
                self.assertTrue(marker.exists())

    def test_rotation_orders_real_schema_column(self) -> None:
        source = inspect.getsource(rotate_agent_token)
        self.assertIn("ORDER BY created_at", source)
        self.assertNotIn("ORDER BY issued_at", source)

    def test_rotation_is_explicitly_scoped_and_preserves_peer_scope(self) -> None:
        source = inspect.getsource(rotate_agent_token)
        self.assertIn('choices=("interactive", "dispatcher")', source)
        self.assertIn("scopes = ARRAY[$2]::text[]", source)
        self.assertIn("WHERE token_id = ANY($1::uuid[])", source)
        self.assertNotIn(
            "WHERE agent_id = $1 AND token_id <> $2 AND active = true", source
        )
        self.assertIn('"scope": scope', source)

    def test_rotation_target_requires_exact_allowlisted_key(self) -> None:
        rotate_agent_token.validate_rotation_target(
            "codex", "interactive", "agent_coordination_codex"
        )
        with self.assertRaisesRegex(ValueError, "not_allowlisted"):
            rotate_agent_token.validate_rotation_target(
                "codex", "dispatcher", "agent_coordination_codex"
            )
        with self.assertRaisesRegex(ValueError, "not_allowlisted"):
            rotate_agent_token.validate_rotation_target(
                "unknown-agent", "interactive", "agent_coordination_unknown"
            )


class CommitOutcomeInspectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.token_id = uuid.UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
        self.connection = MagicMock()
        self.connection.close = AsyncMock()
        self.connect = AsyncMock(return_value=self.connection)
        self.configure = AsyncMock()
        self.patchers = [
            patch.object(rotate_agent_token.asyncpg, "connect", self.connect),
            patch.object(rotate_agent_token, "_configure_connection", self.configure),
        ]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    async def inspect(self) -> tuple[str, int | None, str | None]:
        return await rotate_agent_token.inspect_commit_outcome(
            "postgresql://unit-test",
            token_id=self.token_id,
            token_sha256="a" * 64,
            agent_id="codex",
            scope="interactive",
            event_type="AGENT_TOKEN_ROTATED",
            idempotency_key=f"token-rotation:codex:interactive:{self.token_id}",
            event_token_field="new_token_id",
            event_payload_extra={"scope": "interactive"},
        )

    async def test_committed_requires_exact_active_token_and_event(self) -> None:
        self.connection.fetchrow = AsyncMock(
            return_value={
                "token_exists": True,
                "exact_token_active": True,
                "event_id": 913,
            }
        )

        self.assertEqual(await self.inspect(), ("committed", 913, None))
        token_query = self.connection.fetchrow.await_args
        self.assertIn("token_sha256 = $3", token_query.args[0])
        self.assertIn("scopes = ARRAY[$4]::text[]", token_query.args[0])
        self.assertEqual(
            token_query.args[1:5],
            (self.token_id, "codex", "a" * 64, "interactive"),
        )
        audit_payload = token_query.args[7]
        self.assertEqual(
            audit_payload,
            {
                "agent_id": "codex",
                "new_token_id": str(self.token_id),
                "scope": "interactive",
            },
        )
        self.connection.close.assert_awaited_once()

    async def test_absent_requires_missing_token_id_and_event(self) -> None:
        self.connection.fetchrow = AsyncMock(
            return_value={
                "token_exists": False,
                "exact_token_active": False,
                "event_id": None,
            }
        )

        self.assertEqual(await self.inspect(), ("absent", None, None))
        self.connection.fetchrow.assert_awaited_once()

    async def test_partial_database_state_is_unknown(self) -> None:
        self.connection.fetchrow = AsyncMock(
            return_value={
                "token_exists": True,
                "exact_token_active": False,
                "event_id": None,
            }
        )

        self.assertEqual(await self.inspect(), ("unknown", None, None))

    async def test_reconciliation_failure_is_typed_without_error_text(self) -> None:
        self.connect.side_effect = RuntimeError("do-not-copy-this-diagnostic")

        result = await self.inspect()

        self.assertEqual(result, ("unknown", None, "RuntimeError"))
        self.assertNotIn("do-not-copy-this-diagnostic", repr(result))


class RotateAgentTokenBehaviorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.old_token = "old-rotation-test-token"
        self.old_hash = hashlib.sha256(self.old_token.encode("utf-8")).hexdigest()
        self.vault_key = "agent_coordination_codex"
        self.old_id = uuid.UUID("11111111-1111-4111-8111-111111111111")
        self.other_id = uuid.UUID("22222222-2222-4222-8222-222222222222")
        self.rows = [
            {
                "token_id": self.old_id,
                "token_sha256": self.old_hash,
                "scopes": ["interactive"],
            }
        ]

        self.transaction = MagicMock()
        self.transaction.__aenter__ = AsyncMock(return_value=None)
        self.transaction.__aexit__ = AsyncMock(return_value=False)
        self.connection = MagicMock()
        self.connection.transaction.return_value = self.transaction
        self.connection.fetch = AsyncMock(side_effect=lambda *_args: self.rows)
        self.connection.execute = AsyncMock(return_value="OK")
        self.connection.close = AsyncMock()

        self.connect = AsyncMock(return_value=self.connection)
        self.configure = AsyncMock()
        self.emit_event = AsyncMock(return_value={"event_id": 73})
        self.inspect_outcome = AsyncMock(return_value=("absent", None, None))
        self.vault_set = MagicMock()
        self.vault_remove = MagicMock()
        self.service_environment = MagicMock(
            return_value={"COORD_DATABASE_DSN": "postgresql://unit-test"}
        )

        patchers = [
            patch.object(
                rotate_agent_token,
                "service_environment",
                self.service_environment,
            ),
            patch.object(
                rotate_agent_token,
                "read_vault_secret",
                return_value=self.old_token,
            ),
            patch.object(rotate_agent_token.asyncpg, "connect", self.connect),
            patch.object(rotate_agent_token, "_configure_connection", self.configure),
            patch.object(rotate_agent_token, "emit_event", self.emit_event),
            patch.object(
                rotate_agent_token,
                "inspect_commit_outcome",
                self.inspect_outcome,
            ),
            patch.object(rotate_agent_token, "vault_set", self.vault_set),
            patch.object(rotate_agent_token, "vault_remove", self.vault_remove),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    async def test_success_rotates_only_matching_requested_scope(self) -> None:
        event_id = await rotate_agent_token.rotate(
            "codex", self.vault_key, "scheduled test rotation", "interactive"
        )

        self.assertEqual(event_id, 73)
        query_call = self.connection.fetch.await_args
        self.assertIn("scopes = ARRAY[$2]::text[]", query_call.args[0])
        self.assertEqual(query_call.args[1:], ("codex", "interactive"))
        self.assertEqual(self.connection.execute.await_count, 2)
        self.assertEqual(
            self.connection.execute.await_args_list[1].args[1], [self.old_id]
        )
        self.vault_set.assert_called_once()
        self.vault_remove.assert_not_called()
        self.inspect_outcome.assert_not_awaited()
        self.transaction.__aexit__.assert_awaited_once_with(None, None, None)
        self.connection.close.assert_awaited_once()

    async def test_rejects_wrong_scope_key_before_vault_or_database_access(
        self,
    ) -> None:
        with self.assertRaisesRegex(ValueError, "not_allowlisted"):
            await rotate_agent_token.rotate(
                "codex", self.vault_key, "wrong key", "dispatcher"
            )

        self.service_environment.assert_not_called()
        self.connect.assert_not_awaited()
        self.vault_set.assert_not_called()

    async def test_hash_mismatch_rolls_back_without_touching_vault(self) -> None:
        self.rows[0]["token_sha256"] = "f" * 64

        with self.assertRaisesRegex(RuntimeError, "does not match"):
            await rotate_agent_token.rotate(
                "codex", self.vault_key, "mismatch", "interactive"
            )

        self.connection.execute.assert_not_awaited()
        self.emit_event.assert_not_awaited()
        self.vault_set.assert_not_called()
        self.vault_remove.assert_not_called()
        self.inspect_outcome.assert_not_awaited()
        self.connection.close.assert_awaited_once()

    async def test_committed_outcome_reasserts_new_token_and_returns_event(
        self,
    ) -> None:
        self.transaction.__aexit__.side_effect = RuntimeError(
            "simulated commit acknowledgement failure"
        )
        self.inspect_outcome.return_value = ("committed", 901, None)

        event_id = await rotate_agent_token.rotate(
            "codex", self.vault_key, "commit reconciliation", "interactive"
        )

        self.assertEqual(event_id, 901)
        self.assertEqual(self.vault_set.call_count, 2)
        staged, reasserted = self.vault_set.call_args_list
        self.assertEqual(staged.args, reasserted.args)
        self.assertNotEqual(staged.args[1], self.old_token)
        self.vault_remove.assert_not_called()

    async def test_rolled_back_outcome_restores_previous_token(self) -> None:
        self.emit_event.side_effect = RuntimeError("simulated audit failure")
        self.inspect_outcome.return_value = ("absent", None, None)

        with self.assertRaisesRegex(RuntimeError, "simulated audit failure"):
            await rotate_agent_token.rotate(
                "codex", self.vault_key, "rollback", "interactive"
            )

        self.assertEqual(self.vault_set.call_count, 2)
        self.assertEqual(
            self.vault_set.call_args_list[-1], call(self.vault_key, self.old_token)
        )
        self.vault_remove.assert_not_called()

    async def test_ambiguous_outcome_retains_staged_token_and_raises_stable_error(
        self,
    ) -> None:
        self.emit_event.side_effect = RuntimeError("private-original-detail")
        self.inspect_outcome.return_value = ("unknown", None, "ConnectionError")

        with self.assertRaises(
            rotate_agent_token.CredentialCommitOutcomeAmbiguousError
        ) as captured:
            await rotate_agent_token.rotate(
                "codex", self.vault_key, "ambiguous", "interactive"
            )

        self.assertEqual(self.vault_set.call_count, 1)
        self.vault_remove.assert_not_called()
        message = str(captured.exception)
        self.assertIn(rotate_agent_token.COMMIT_OUTCOME_AMBIGUOUS, message)
        self.assertIn("original_error_type=RuntimeError", message)
        self.assertNotIn("private-original-detail", message)
        self.assertNotIn(self.old_token, message)

    async def test_compensation_failure_preserves_sanitized_error_contexts(
        self,
    ) -> None:
        self.emit_event.side_effect = RuntimeError("private-original-detail")
        self.inspect_outcome.return_value = ("absent", None, None)
        self.vault_set.side_effect = [None, OSError("private-compensation-detail")]

        with self.assertRaises(
            rotate_agent_token.CredentialCompensationError
        ) as caught:
            await rotate_agent_token.rotate(
                "codex", self.vault_key, "compensation failure", "interactive"
            )

        message = str(caught.exception)
        self.assertIn(rotate_agent_token.COMPENSATION_FAILED, message)
        self.assertIn("original_error_type=RuntimeError", message)
        self.assertIn("compensation_error_type=OSError", message)
        self.assertNotIn("private-original-detail", message)
        self.assertNotIn("private-compensation-detail", message)
        self.assertNotIn(self.old_token, message)

    async def test_recovery_revokes_all_rows_only_in_requested_scope(self) -> None:
        rotate_agent_token.read_vault_secret.side_effect = RuntimeError(
            "simulated missing key"
        )
        self.rows = [
            {
                "token_id": self.old_id,
                "token_sha256": "a" * 64,
                "scopes": ["dispatcher"],
            },
            {
                "token_id": self.other_id,
                "token_sha256": "b" * 64,
                "scopes": ["dispatcher"],
            },
        ]
        dispatcher_key = "agent_coordination_codex_dispatcher"

        event_id = await rotate_agent_token.rotate(
            "codex", dispatcher_key, "explicit recovery", "dispatcher", True
        )

        self.assertEqual(event_id, 73)
        self.assertEqual(
            self.connection.execute.await_args_list[1].args[1],
            [self.old_id, self.other_id],
        )
        self.assertEqual(self.connection.fetch.await_args.args[2], "dispatcher")


class ProvisionScopedTokenBehaviorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.interactive_token = "interactive-test-token"
        self.previous_dispatcher_token = "previous-dispatcher-test-token"
        self.interactive_id = uuid.UUID("33333333-3333-4333-8333-333333333333")
        self.previous_dispatcher_id = uuid.UUID("44444444-4444-4444-8444-444444444444")
        self.transaction = MagicMock()
        self.transaction.__aenter__ = AsyncMock(return_value=None)
        self.transaction.__aexit__ = AsyncMock(return_value=False)
        self.connection = MagicMock()
        self.connection.transaction.return_value = self.transaction
        self.connection.fetchrow = AsyncMock(
            return_value={
                "token_id": self.interactive_id,
                "scopes": ["interactive"],
            }
        )
        self.connection.fetch = AsyncMock(
            return_value=[{"token_id": self.previous_dispatcher_id}]
        )
        self.connection.execute = AsyncMock(return_value="OK")
        self.connection.close = AsyncMock()

        self.connect = AsyncMock(return_value=self.connection)
        self.configure = AsyncMock()
        self.emit_event = AsyncMock(return_value={"event_id": 81})
        self.inspect_outcome = AsyncMock(return_value=("absent", None, None))
        self.initial_vault_set = MagicMock()
        self.reconcile_vault_set = MagicMock()
        self.reconcile_vault_remove = MagicMock()

        def read_secret(key: str) -> str:
            if key == "agent_coordination_codex":
                return self.interactive_token
            if key == "agent_coordination_codex_dispatcher":
                return self.previous_dispatcher_token
            raise AssertionError(f"unexpected test vault key: {key}")

        patchers = [
            patch.object(
                provision_scoped_tokens,
                "service_environment",
                return_value={"COORD_DATABASE_DSN": "postgresql://unit-test"},
            ),
            patch.object(
                provision_scoped_tokens,
                "read_vault_secret",
                side_effect=read_secret,
            ),
            patch.object(provision_scoped_tokens.asyncpg, "connect", self.connect),
            patch.object(
                provision_scoped_tokens, "_configure_connection", self.configure
            ),
            patch.object(provision_scoped_tokens, "emit_event", self.emit_event),
            patch.object(provision_scoped_tokens, "vault_set", self.initial_vault_set),
            patch.object(
                rotate_agent_token,
                "inspect_commit_outcome",
                self.inspect_outcome,
            ),
            patch.object(rotate_agent_token, "vault_set", self.reconcile_vault_set),
            patch.object(
                rotate_agent_token, "vault_remove", self.reconcile_vault_remove
            ),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    async def test_committed_outcome_reasserts_dispatcher_token_and_returns_event(
        self,
    ) -> None:
        self.transaction.__aexit__.side_effect = RuntimeError(
            "simulated commit acknowledgement failure"
        )
        self.inspect_outcome.return_value = ("committed", 902, None)

        event_id = await provision_scoped_tokens.provision("codex")

        self.assertEqual(event_id, 902)
        self.initial_vault_set.assert_called_once()
        self.reconcile_vault_set.assert_called_once()
        self.assertEqual(
            self.initial_vault_set.call_args.args,
            self.reconcile_vault_set.call_args.args,
        )
        self.reconcile_vault_remove.assert_not_called()
        update_sql = self.connection.execute.await_args_list[-1].args[0]
        self.assertIn("'dispatcher' = ANY(scopes)", update_sql)

    async def test_rolled_back_outcome_restores_previous_dispatcher_token(self) -> None:
        self.emit_event.side_effect = RuntimeError("simulated audit failure")
        self.inspect_outcome.return_value = ("absent", None, None)

        with self.assertRaisesRegex(RuntimeError, "simulated audit failure"):
            await provision_scoped_tokens.provision("codex")

        self.initial_vault_set.assert_called_once()
        self.reconcile_vault_set.assert_called_once_with(
            "agent_coordination_codex_dispatcher",
            self.previous_dispatcher_token,
        )
        self.reconcile_vault_remove.assert_not_called()

    async def test_ambiguous_outcome_retains_staged_dispatcher_token(self) -> None:
        self.emit_event.side_effect = RuntimeError("private-original-detail")
        self.inspect_outcome.return_value = ("unknown", None, "ConnectionError")

        with self.assertRaises(
            rotate_agent_token.CredentialCommitOutcomeAmbiguousError
        ) as captured:
            await provision_scoped_tokens.provision("codex")

        self.initial_vault_set.assert_called_once()
        self.reconcile_vault_set.assert_not_called()
        self.reconcile_vault_remove.assert_not_called()
        message = str(captured.exception)
        self.assertIn(rotate_agent_token.COMMIT_OUTCOME_AMBIGUOUS, message)
        self.assertIn("operation=provision_scoped_token", message)
        self.assertNotIn("private-original-detail", message)
        self.assertNotIn(self.previous_dispatcher_token, message)

    async def test_compensation_failure_preserves_sanitized_error_contexts(
        self,
    ) -> None:
        self.emit_event.side_effect = RuntimeError("private-original-detail")
        self.inspect_outcome.return_value = ("absent", None, None)
        self.reconcile_vault_set.side_effect = OSError("private-compensation-detail")

        with self.assertRaises(
            rotate_agent_token.CredentialCompensationError
        ) as caught:
            await provision_scoped_tokens.provision("codex")

        message = str(caught.exception)
        self.assertIn(rotate_agent_token.COMPENSATION_FAILED, message)
        self.assertIn("original_error_type=RuntimeError", message)
        self.assertIn("compensation_error_type=OSError", message)
        self.assertNotIn("private-original-detail", message)
        self.assertNotIn("private-compensation-detail", message)
        self.assertNotIn(self.previous_dispatcher_token, message)


if __name__ == "__main__":
    unittest.main()
