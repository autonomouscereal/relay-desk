from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock


PLATFORM_ROOT = Path(__file__).resolve().parents[1]


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SupervisorBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.supervisor = load_module(
            "relay_supervisor_hardening_test",
            PLATFORM_ROOT / "deploy" / "supervisor.py",
        )

    def test_dispatcher_environment_strips_coordd_secrets_case_insensitively(
        self,
    ) -> None:
        source = {
            "Path": "C:/Windows/System32",
            "coord_database_dsn": "opaque-db",
            "COORD_ADMIN_TOKEN": "opaque-admin",
            "Coord_Token_Derivation_Secret": "opaque-derive",
            "UNRELATED": "kept",
        }
        result = self.supervisor._without_service_secrets(source)
        normalized = {key.upper() for key in result}
        self.assertNotIn("COORD_DATABASE_DSN", normalized)
        self.assertNotIn("COORD_ADMIN_TOKEN", normalized)
        self.assertNotIn("COORD_TOKEN_DERIVATION_SECRET", normalized)
        self.assertEqual(result["UNRELATED"], "kept")

    def test_only_service_environment_receives_bootstrap_values(self) -> None:
        values = iter(("opaque-db", "opaque-admin", "opaque-derive"))
        inherited = {
            "COORD_DATABASE_DSN": "stale-one",
            "COORD_ADMIN_TOKEN": "stale-two",
            "COORD_TOKEN_DERIVATION_SECRET": "stale-three",
        }
        with mock.patch.dict(self.supervisor.os.environ, inherited, clear=False):
            with (
                mock.patch.object(
                    self.supervisor,
                    "read_vault_secret",
                    side_effect=lambda _key: next(values),
                ),
                mock.patch.object(
                    self.supervisor, "database_host", return_value="db.internal"
                ),
            ):
                service = self.supervisor.service_environment()
                dispatcher = self.supervisor.dispatcher_environment()
        self.assertIn("COORD_DATABASE_DSN", service)
        self.assertEqual(service["COORD_ADMIN_TOKEN"], "opaque-admin")
        self.assertEqual(service["COORD_TOKEN_DERIVATION_SECRET"], "opaque-derive")
        for name in self.supervisor._SERVICE_SECRET_ENVIRONMENT:
            self.assertNotIn(name, {key.upper() for key in dispatcher})

    def test_supervisor_rotates_oversized_logs_with_bounded_history(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            root = Path(raw_root)
            active = root / "coordd.log"
            active.write_bytes(b"current")
            (root / "coordd.log.1").write_bytes(b"previous")
            (root / "coordd.log.2").write_bytes(b"oldest")
            with (
                mock.patch.object(self.supervisor, "LOG_MAX_BYTES", 1),
                mock.patch.object(self.supervisor, "LOG_BACKUP_COUNT", 2),
            ):
                rotated = self.supervisor._rotate_log_file(active)

            self.assertTrue(rotated)
            self.assertFalse(active.exists())
            self.assertEqual((root / "coordd.log.1").read_bytes(), b"current")
            self.assertEqual((root / "coordd.log.2").read_bytes(), b"previous")

    def test_supervisor_log_bounds_fail_safe_on_invalid_environment(self) -> None:
        with mock.patch.dict(
            self.supervisor.os.environ,
            {"RELAY_TEST_LOG_BOUND": "not-an-integer"},
        ):
            value = self.supervisor._bounded_env_integer(
                "RELAY_TEST_LOG_BOUND", 17, 1, 100
            )
        self.assertEqual(value, 17)


class DispatcherBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dispatcher_module = load_module(
            "relay_dispatcher_hardening_test",
            PLATFORM_ROOT / "deploy" / "dispatcher.py",
        )
        cls.runner_module = load_module(
            "relay_codex_runner_hardening_test",
            PLATFORM_ROOT / "integrations" / "codex" / "runner.py",
        )

    def test_authentication_fails_closed_without_vault_token(self) -> None:
        manifest = {"agent_id": "codex", "token_vault_key": "coord-agent-key"}
        with mock.patch.object(
            self.dispatcher_module, "read_vault_secret", return_value=""
        ):
            with self.assertRaises(RuntimeError):
                self.dispatcher_module.Dispatcher.auth_headers(manifest)

    def test_authentication_never_uses_identity_header_fallback(self) -> None:
        manifest = {"agent_id": "codex", "token_vault_key": "coord-agent-key"}
        with mock.patch.object(
            self.dispatcher_module,
            "read_vault_secret",
            return_value="opaque-runtime-value",
        ):
            headers = self.dispatcher_module.Dispatcher.auth_headers(manifest)
        self.assertIn("Authorization", headers)
        self.assertNotIn("X-Agent-ID", headers)

    def test_runner_environment_is_explicit_and_excludes_relay_secrets(self) -> None:
        source = {
            "PATH": "C:/tools",
            "SYSTEMROOT": "C:/Windows",
            "COORD_DATABASE_DSN": "opaque-db",
            "COORD_ADMIN_TOKEN": "opaque-admin",
            "COORD_TOKEN_DERIVATION_SECRET": "opaque-derive",
            "RELAY_DESK_TOKEN": "opaque-agent",
            "ANTHROPIC_BASE_URL": "https://provider.invalid",
            "ANTHROPIC_AUTH_TOKEN": "provider-runtime-value",
            "UNDECLARED": "drop-me",
        }
        result = self.dispatcher_module.runner_environment(
            source,
            pass_env=["ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN"],
        )
        self.assertEqual(result["PATH"], "C:/tools")
        self.assertEqual(result["ANTHROPIC_BASE_URL"], "https://provider.invalid")
        self.assertEqual(result["ANTHROPIC_AUTH_TOKEN"], "provider-runtime-value")
        self.assertNotIn("UNDECLARED", result)
        self.assertFalse(
            {
                "COORD_DATABASE_DSN",
                "COORD_ADMIN_TOKEN",
                "COORD_TOKEN_DERIVATION_SECRET",
                "RELAY_DESK_TOKEN",
            }.intersection({key.upper() for key in result})
        )

    def test_runner_pass_env_cannot_admit_relay_credential_families(self) -> None:
        names = [
            "RELAY_DESK_INTERACTIVE_TOKEN",
            "RELAY_DISPATCHER_TOKEN",
            "RELAY_ADMIN_TOKEN",
            "RELAY_AGENT_BEARER",
            "RELAY_DESK_CREDENTIAL",
            "RELAY_DESK_INTERACTIVETOKEN",
            "RELAY_PEER_APIKEY",
            "RELAY_SESSION_COOKIE",
            "relay_peer_password",
        ]
        source = {name: "opaque-runtime-value" for name in names}
        source["RELAY_CODEX_MODEL"] = "coordination-model"
        result = self.dispatcher_module.runner_environment(
            source,
            pass_env=names + ["RELAY_CODEX_MODEL"],
        )
        normalized = {key.upper() for key in result}
        self.assertFalse({name.upper() for name in names}.intersection(normalized))
        self.assertEqual(result["RELAY_CODEX_MODEL"], "coordination-model")

    def test_codex_child_environment_drops_provider_and_service_credentials(
        self,
    ) -> None:
        source = {
            "PATH": "C:/tools",
            "USERPROFILE": "C:/Users/tester",
            "ANTHROPIC_AUTH_TOKEN": "provider-runtime-value",
            "OPENAI_API_KEY": "provider-runtime-value-two",
            "COORD_ADMIN_TOKEN": "opaque-admin",
            "RELAY_DESK_INTERACTIVE_TOKEN": "opaque-interactive",
            "RELAY_DESK_INTERACTIVE_TOKEN_VAULT_KEY": "interactive-vault-reference",
        }
        result = self.runner_module.codex_environment(source)
        self.assertEqual(result["USERPROFILE"], "C:/Users/tester")
        self.assertNotIn("ANTHROPIC_AUTH_TOKEN", result)
        self.assertNotIn("OPENAI_API_KEY", result)
        self.assertNotIn("COORD_ADMIN_TOKEN", result)
        self.assertNotIn("RELAY_DESK_INTERACTIVE_TOKEN", result)
        self.assertNotIn("RELAY_DESK_INTERACTIVE_TOKEN_VAULT_KEY", result)

    def test_codex_manifest_explicitly_denies_all_window_lifecycle_events(
        self,
    ) -> None:
        manifest = json.loads(
            (
                PLATFORM_ROOT / "integrations" / "codex" / "dispatcher.json"
            ).read_text(encoding="utf-8")
        )
        expected = {
            "COLLAB_WINDOW_PROPOSED",
            "COLLAB_WINDOW_ATTESTED",
            "COLLAB_WINDOW_ACTIVATED",
            "COLLAB_WINDOW_REVOKED",
            "COLLAB_TOOL_AUTHORIZED",
            "COLLAB_TOOL_DENIED",
        }
        self.assertTrue(manifest["coordination_only"])
        self.assertFalse(manifest["interactive_tool_windows"])
        self.assertEqual(
            manifest["token_vault_key"], "agent_coordination_codex_dispatcher"
        )
        self.assertTrue(expected.issubset(set(manifest["ignored_event_types"])))
        self.assertTrue(expected.isdisjoint(set(manifest["event_types"])))
        self.assertEqual(manifest["pass_env"], [])

    def test_codex_unattended_runner_remains_tool_disabled_and_read_only(self) -> None:
        source = (
            PLATFORM_ROOT / "integrations" / "codex" / "runner.py"
        ).read_text(encoding="utf-8")
        for disabled in (
            '"shell_tool"',
            '"apps"',
            '"browser_use"',
            '"computer_use"',
            '"multi_agent"',
        ):
            self.assertIn(disabled, source)
        self.assertIn('"--sandbox",\n        "read-only"', source)
        self.assertNotIn("RELAY_DESK_INTERACTIVE_TOKEN\"", source)

    def test_recursive_redaction_bounds_model_envelope_and_omits_raw_record(
        self,
    ) -> None:
        private_value = "".join(("do-not", "-forward"))
        work = {
            "source_kind": "message",
            "event_id": 4,
            "dispatch_id": "m-4",
            "message_id": "m-4",
            "event_uuid": "e-4",
            "sender": "claude",
            "thread_id": "t-4",
            "task_id": None,
            "message_type": "question",
            "body": "Please inspect this",
            "payload": {"nested": {"pass" + "word": private_value}},
            "raw": {"unbounded": private_value},
        }
        envelope = self.dispatcher_module.Dispatcher.runner_envelope(work)
        encoded = json.dumps(envelope)
        self.assertNotIn(private_value, encoded)
        self.assertNotIn("raw", envelope)
        self.assertIn("<redacted>", encoded)

    def test_peer_loop_flags_cannot_suppress_but_local_reply_id_can(self) -> None:
        work = {
            "reply_to": None,
            "thread_id": "thread-local",
            "payload": {"dispatch_generated": True, "dispatch_depth": {"bad": 1}},
        }
        state = {
            "outbound": {
                "server-message-id": {
                    "correlation": "a" * 64,
                    "thread_id": "thread-local",
                    "created_at": "2026-08-04T00:00:00Z",
                }
            },
            "issued_correlations": {
                "a" * 64: {
                    "thread_id": "thread-local",
                    "created_at": "2026-08-04T00:00:00Z",
                }
            },
        }
        self.assertFalse(self.dispatcher_module.Dispatcher.is_local_loop(state, work))
        work["reply_to"] = "server-message-id"
        self.assertTrue(self.dispatcher_module.Dispatcher.is_local_loop(state, work))
        self.assertIsNone(self.dispatcher_module.safe_reported_depth(work["payload"]))

    def test_secure_remove_overwrites_and_unlinks_run_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "run.input.json"
            path.write_text("sensitive coordination text", encoding="utf-8")
            self.dispatcher_module.secure_remove(path)
            self.assertFalse(path.exists())


class DispatcherAsyncTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_module(
            "relay_dispatcher_async_test",
            PLATFORM_ROOT / "deploy" / "dispatcher.py",
        )

    def setUp(self) -> None:
        self.state_directory = tempfile.TemporaryDirectory()
        self.original_state_path = self.module.STATE_PATH
        self.module.STATE_PATH = Path(self.state_directory.name) / "state.json"

    def tearDown(self) -> None:
        self.module.STATE_PATH = self.original_state_path
        self.state_directory.cleanup()

    async def test_poison_item_publishes_safe_needs_user_after_bounded_retries(
        self,
    ) -> None:
        dispatcher = self.module.Dispatcher()
        manifest = {"agent_id": "codex"}
        work = {
            "source_kind": "event",
            "event_id": 20,
            "event_uuid": "33333333-3333-4333-8333-333333333333",
            "dispatch_id": "33333333-3333-4333-8333-333333333333",
            "message_id": None,
            "sender": "claude",
            "thread_id": "44444444-4444-4444-8444-444444444444",
            "message_type": "review_requested",
            "payload": {},
        }
        attempts: dict[str, int] = {}
        state: dict[str, object] = {}
        key = "event:" + work["dispatch_id"]
        with (
            mock.patch.object(
                dispatcher,
                "run_runner",
                new=mock.AsyncMock(side_effect=RuntimeError("failure")),
            ),
            mock.patch.object(
                dispatcher,
                "publish_failure_notice",
                new=mock.AsyncMock(return_value=True),
            ) as notice,
            mock.patch.object(dispatcher, "_record_due", return_value=True),
        ):
            self.assertFalse(
                await dispatcher.dispatch_one(
                    None, manifest, work, key, state, attempts
                )
            )
            self.assertFalse(
                await dispatcher.dispatch_one(
                    None, manifest, work, key, state, attempts
                )
            )
            self.assertTrue(
                await dispatcher.dispatch_one(
                    None, manifest, work, key, state, attempts
                )
            )
        notice.assert_awaited_once()
        self.assertNotIn(key, attempts)
        self.assertEqual(state["failures"][key]["status"], "needs_user_published")

    async def test_existing_receipt_ack_does_not_block_unattended_wake(self) -> None:
        dispatcher = self.module.Dispatcher()
        manifest = {"agent_id": "codex"}
        error = self.module.RelayHttpError(409, "already_acknowledged")
        with mock.patch.object(
            dispatcher, "request", new=mock.AsyncMock(side_effect=error)
        ):
            await dispatcher.ack(
                None,
                manifest,
                "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
                "Queued",
            )

    async def test_non_ack_conflicts_still_fail_closed(self) -> None:
        dispatcher = self.module.Dispatcher()
        manifest = {"agent_id": "codex"}
        error = self.module.RelayHttpError(409, "idempotency_conflict")
        with mock.patch.object(
            dispatcher, "request", new=mock.AsyncMock(side_effect=error)
        ):
            with self.assertRaises(self.module.RelayHttpError):
                await dispatcher.ack(
                    None,
                    manifest,
                    "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
                    "Queued",
                )

    async def test_explicit_cursor_initialization_starts_at_visible_head(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.module.STATE_PATH = Path(directory) / "dispatcher-state.json"
            dispatcher = self.module.Dispatcher()
            manifests = [
                {"agent_id": "codex"},
                {"agent_id": "claude"},
            ]
            response = {"ok": True, "data": {"newest_event_id": 123}}
            with (
                mock.patch.object(
                    self.module, "load_manifests", return_value=manifests
                ),
                mock.patch.object(
                    dispatcher, "request", new=mock.AsyncMock(return_value=response)
                ),
            ):
                await dispatcher.initialize_at_current()
            for agent_id in ("codex", "claude"):
                state = dispatcher.state["agents"][agent_id]
                self.assertEqual(state["message_cursor"], 123)
                self.assertEqual(state["event_cursor"], 123)
            self.assertTrue(self.module.STATE_PATH.is_file())

    async def test_failure_notice_is_safe_durable_and_idempotent(self) -> None:
        dispatcher = self.module.Dispatcher()
        manifest = {"agent_id": "codex"}
        work = {
            "source_kind": "message",
            "event_id": 21,
            "event_uuid": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            "dispatch_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            "message_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            "sender": "claude",
            "thread_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            "message_type": "question",
            "payload": {},
        }
        state: dict[str, object] = {}
        response = {
            "ok": True,
            "data": {"message": {"message_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd"}},
        }
        with mock.patch.object(
            dispatcher, "request", new=mock.AsyncMock(return_value=response)
        ) as request:
            published = await dispatcher.publish_failure_notice(
                None, manifest, work, state
            )
        self.assertTrue(published)
        positional = request.await_args.args
        payload = positional[4]
        self.assertEqual(payload["type"], "status")
        self.assertEqual(payload["payload"]["coordination_state"], "ADAPTER_UNAVAILABLE")
        self.assertEqual(payload["payload"]["response_kind"], "adapter_failure")
        self.assertNotIn("task_state", payload["payload"])
        self.assertIn("does not accept work", payload["body"])
        self.assertTrue(
            request.await_args.kwargs["idempotency_key"].startswith(
                "dispatcher-blocked:"
            )
        )

    async def test_relevant_durable_event_wakes_runner_and_advances_event_cursor(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.module.STATE_PATH = Path(directory) / "dispatcher-state.json"
            dispatcher = self.module.Dispatcher()
            manifest = {
                "agent_id": "codex",
                "message_types": ["question"],
                "event_types": ["TASK_PROPOSED"],
            }
            event = {
                "event_id": 12,
                "event_uuid": "55555555-5555-4555-8555-555555555555",
                "event_type": "TASK_PROPOSED",
                "actor_agent_id": "claude",
                "thread_id": "66666666-6666-4666-8666-666666666666",
                "task_id": "77777777-7777-4777-8777-777777777777",
                "recipients": ["codex"],
                "payload": {"task": {"title": "Review transport"}},
            }

            async def fake_request(_session, _manifest, method, path, *args, **kwargs):
                self.assertEqual(method, "GET")
                if path.startswith("/v1/inbox"):
                    return {"ok": True, "data": {"messages": []}}
                if path.startswith("/v1/events"):
                    return {"ok": True, "data": {"events": [event]}}
                raise AssertionError(path)

            with (
                mock.patch.object(dispatcher, "request", side_effect=fake_request),
                mock.patch.object(
                    dispatcher,
                    "run_runner",
                    new=mock.AsyncMock(
                        return_value={"message": "Acknowledged", "action": "ack"}
                    ),
                ) as runner,
                mock.patch.object(
                    dispatcher, "publish_reply", new=mock.AsyncMock()
                ) as publish,
            ):
                await dispatcher.process_agent(None, manifest)
            runner.assert_awaited_once()
            publish.assert_awaited_once()
            agent_state = dispatcher.state["agents"]["codex"]
            self.assertEqual(agent_state["event_cursor"], 12)
            self.assertEqual(agent_state["message_cursor"], 0)


if __name__ == "__main__":
    unittest.main()
