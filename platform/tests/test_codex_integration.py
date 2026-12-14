from __future__ import annotations

import importlib.util
import hashlib
import io
import json
import os
import tempfile
import unittest
import urllib.error
import urllib.parse
import uuid
from datetime import UTC, datetime, timedelta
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


class CodexHookTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.hook = load_module(
            "relay_hook_test",
            PLATFORM_ROOT / "integrations" / "codex" / "relay_hook.py",
        )

    def scoped_state(
        self, payload: dict[str, object], **context_values: object
    ) -> tuple[dict[str, object], dict[str, object]]:
        state: dict[str, object] = {
            "schema_version": self.hook.STATE_SCHEMA_VERSION,
            "contexts": {},
        }
        _key, context = self.hook.context_record(state, payload, create=True)
        self.assertIsNotNone(context)
        assert context is not None
        context.update(context_values)
        return state, context

    def bind_session(
        self,
        state: dict[str, object],
        payload: dict[str, object],
        relay_session_id: str,
        *,
        generation: int = 1,
        nonce: str = "77777777-7777-4777-8777-777777777777",
    ) -> str:
        context_key, context = self.hook.context_record(state, payload, create=True)
        self.assertIsNotNone(context)
        state["interactive_sessions"] = {
            context_key: {
                "relay_session_id": relay_session_id,
                "context_binding_sha256": context_key,
                "harness_session_sha256": context_key,
                "session_generation": generation,
                "creation_nonce": nonce,
            }
        }
        state["interactive_session_generations"] = {
            context_key: {"generation": generation, "creation_nonce": nonce}
        }
        return context_key

    def test_coordination_intent_is_specific(self) -> None:
        positives = [
            "Work with Claude and finish this.",
            "Review your memory and work with your counterpart on the reliability issues.",
            "Please coordinate with the other AI.",
            "I want both of you to review the plan.",
        ]
        negatives = [
            "Fix this local typo.",
            "Explain what a coordination protocol is.",
            "The word Claude appears in this historical quotation.",
        ]
        for value in positives:
            self.assertIsNotNone(self.hook.COORDINATION_PATTERN.search(value), value)
        for value in negatives:
            self.assertIsNone(self.hook.COORDINATION_PATTERN.search(value), value)

    def test_tool_window_intent_is_explicit_bounded_and_task_scoped(self) -> None:
        task_id = "44444444-4444-4444-8444-444444444444"
        generic = "Work with Claude and finish this difficult task."
        explicit = (
            "Open an active tool collaboration window with Claude for task "
            f"{task_id} for 10 minutes using filesystem and shell tools."
        )
        self.assertIsNone(self.hook.parse_tool_window_intent(generic, {}))
        intent = self.hook.parse_tool_window_intent(explicit, {})
        self.assertIsNotNone(intent)
        assert intent is not None
        self.assertTrue(intent["ready"])
        self.assertEqual(intent["task_id"], task_id)
        self.assertEqual(intent["duration_seconds"], 600)
        self.assertEqual(intent["tool_classes"], ["filesystem", "shell"])

        excessive = explicit.replace("10 minutes", "16 minutes")
        excessive_intent = self.hook.parse_tool_window_intent(excessive, {})
        self.assertIsNotNone(excessive_intent)
        assert excessive_intent is not None
        self.assertFalse(excessive_intent["ready"])
        self.assertIn("duration_exceeds_15_minutes", excessive_intent["errors"])

        unnamed_tools = (
            "Open an active tool collaboration window with Claude for task "
            f"{task_id} for 5 minutes, then inspect file notes.txt."
        )
        unnamed_intent = self.hook.parse_tool_window_intent(unnamed_tools, {})
        self.assertIsNotNone(unnamed_intent)
        assert unnamed_intent is not None
        self.assertFalse(unnamed_intent["ready"])
        self.assertIn("explicit_tool_classes_required", unnamed_intent["errors"])

    def test_interactive_headers_never_fall_back_to_dispatcher_token(self) -> None:
        session_id = "11111111-1111-4111-8111-111111111111"
        with (
            mock.patch.object(
                self.hook, "read_interactive_vault_secret", return_value=""
            ),
            mock.patch.object(
                self.hook,
                "read_vault_secret",
                return_value="opaque-coordination-token",
            ) as coordination_token,
        ):
            with self.assertRaises(RuntimeError):
                self.hook.headers(interactive=True, session_id=session_id)
        coordination_token.assert_not_called()

    def test_interactive_session_is_mapped_then_heartbeated(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        harness_id = "codex-harness-session-probe"
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state: dict[str, object] = {}

            def response(_method, path, _payload=None, **_kwargs):
                if path.endswith("/sessions"):
                    return {
                        "ok": True,
                        "data": {"session": {"session_id": relay_session_id}},
                    }
                if path.endswith("/heartbeat"):
                    return {"ok": True, "data": {}}
                raise AssertionError(path)

            with mock.patch.object(
                self.hook, "request_json", side_effect=response
            ) as request:
                created = self.hook.ensure_interactive_session(
                    {"session_id": harness_id, "turn_id": "turn-one"},
                    event="SessionStart",
                    state=state,
                )
                heartbeat = self.hook.ensure_interactive_session(
                    {"session_id": harness_id, "tool_use_id": "tool-one"},
                    event="PostToolUse",
                    state=state,
                )
            self.assertEqual(created, relay_session_id)
            self.assertEqual(heartbeat, relay_session_id)
            self.assertEqual(request.call_count, 2)
            self.assertEqual(request.call_args_list[0].args[1], "/v1/agents/codex/sessions")
            self.assertTrue(
                request.call_args_list[0].kwargs["idempotency_key"].startswith(
                    "codex-interactive-session-v6:"
                )
            )
            self.assertLessEqual(
                len(request.call_args_list[0].kwargs["idempotency_key"]), 128
            )
            self.assertEqual(
                request.call_args_list[1].args[1],
                f"/v1/sessions/{relay_session_id}/heartbeat",
            )
            self.assertTrue(request.call_args_list[1].kwargs["interactive"])
            persisted = self.hook.STATE_PATH.read_text(encoding="utf-8")
            self.assertNotIn(harness_id, persisted)

    def test_ambiguous_heartbeat_failure_does_not_create_replacement(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        harness_id = "existing-harness-session"
        payload = {"session_id": harness_id, "turn_id": "turn-two"}
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state: dict[str, object] = {}
            self.bind_session(state, payload, relay_session_id)
            with mock.patch.object(
                self.hook,
                "request_json",
                side_effect=RuntimeError("service unavailable"),
            ) as request:
                result = self.hook.ensure_interactive_session(
                    payload,
                    event="UserPromptSubmit",
                    state=state,
                )
            self.assertIsNone(result)
            request.assert_called_once()
            self.assertIn("/heartbeat", request.call_args.args[1])
            _key, context = self.hook.context_record(state, payload, create=False)
            self.assertEqual(context["interactive_transport"]["state"], "degraded")

    def test_definitive_legacy_session_rejection_rotates_and_replaces(self) -> None:
        legacy_session_id = "11111111-1111-4111-8111-111111111111"
        replacement_session_id = "22222222-2222-4222-8222-222222222222"
        harness_id = "legacy-unbound-harness-session"
        payload = {"session_id": harness_id, "turn_id": "replacement-turn"}
        context_key = self.hook.hook_context_key(payload)
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state: dict[str, object] = {}
            self.bind_session(state, payload, legacy_session_id)
            legacy_failure = urllib.error.HTTPError(
                "heartbeat", 409, "legacy", {}, None
            )

            def response(method, path, _payload=None, **_kwargs):
                if path.endswith("/heartbeat"):
                    raise legacy_failure
                if method == "POST" and path == "/v1/agents/codex/sessions":
                    return {
                        "ok": True,
                        "data": {
                            "session": {"session_id": replacement_session_id}
                        },
                    }
                raise AssertionError((method, path))

            with mock.patch.object(
                self.hook, "request_json", side_effect=response
            ) as request:
                result = self.hook.ensure_interactive_session(
                    payload,
                    event="UserPromptSubmit",
                    state=state,
                )
            self.assertEqual(result, replacement_session_id)
            self.assertEqual(request.call_count, 2)
            create_call = request.call_args_list[1]
            self.assertEqual(create_call.args[1], "/v1/agents/codex/sessions")
            creation_key = create_call.kwargs["idempotency_key"]
            self.assertTrue(creation_key.startswith("codex-interactive-session-v6:"))
            self.assertLessEqual(len(creation_key), 128)
            self.assertNotEqual(
                creation_key, f"codex-interactive-session:{context_key}"
            )
            generation = state["interactive_session_generations"][context_key]
            self.assertEqual(generation["generation"], 2)
            self.assertEqual(
                state["interactive_sessions"][context_key]["relay_session_id"],
                replacement_session_id,
            )
            legacy_failure.close()

    def test_http_503_heartbeat_does_not_rotate_or_replace(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        harness_id = "temporarily-offline-harness-session"
        payload = {"session_id": harness_id}
        context_key = self.hook.hook_context_key(payload)
        state: dict[str, object] = {}
        self.bind_session(state, payload, relay_session_id)
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            failure = urllib.error.HTTPError("heartbeat", 503, "down", {}, None)
            with mock.patch.object(
                self.hook, "request_json", side_effect=failure
            ) as request:
                result = self.hook.ensure_interactive_session(
                    payload,
                    event="PostToolUse",
                    state=state,
                )
            self.assertIsNone(result)
            request.assert_called_once()
            self.assertEqual(
                state["interactive_sessions"][context_key]["relay_session_id"],
                relay_session_id,
            )
            generation = state["interactive_session_generations"][context_key]
            self.assertEqual(generation["generation"], 1)
            self.assertEqual(
                generation["creation_nonce"],
                "77777777-7777-4777-8777-777777777777",
            )
            failure.close()

    def test_actual_session_end_closes_only_the_mapped_interactive_session(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        harness_id = "ending-harness-session"
        payload = {"session_id": harness_id}
        context_key = self.hook.hook_context_key(payload)
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state: dict[str, object] = {}
            self.bind_session(state, payload, relay_session_id)
            with mock.patch.object(
                self.hook, "request_json", return_value={"ok": True, "data": {}}
            ) as request:
                self.hook.end_interactive_session(
                    payload, state
                )
            request.assert_called_once()
            self.assertEqual(
                request.call_args.args[1],
                f"/v1/sessions/{relay_session_id}/end",
            )
            self.assertEqual(request.call_args.args[2]["reason"], "Codex harness session ended")
            self.assertNotIn(context_key, state["interactive_sessions"])

    def test_session_end_clears_only_its_context_window_intent(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        payload_a = {"session_id": "ending-context-a", "cwd": "C:/work"}
        payload_b = {"session_id": "remaining-context-b", "cwd": "C:/work"}
        context_key = self.hook.hook_context_key(payload_a)
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state, context_a = self.scoped_state(
                payload_a, tool_window_intent={"task_id": "task-a"}
            )
            _key_b, context_b = self.hook.context_record(
                state, payload_b, create=True
            )
            assert context_b is not None
            context_b["tool_window_intent"] = {"task_id": "task-b"}
            state["interactive_sessions"] = {
                context_key: {"relay_session_id": relay_session_id}
            }
            with mock.patch.object(
                self.hook, "request_json", return_value={"ok": True, "data": {}}
            ):
                self.hook.end_interactive_session(payload_a, state)
            self.assertNotIn("tool_window_intent", context_a)
            self.assertEqual(
                context_b["tool_window_intent"], {"task_id": "task-b"}
            )

    def test_direct_intent_proposes_when_no_compatible_peer_window_exists(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        window_id = "55555555-5555-4555-8555-555555555555"
        prompt = (
            "Create a bounded tool collaboration window with Claude for task "
            f"{task_id} for 5 minutes using git and filesystem tools."
        )
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            payload = {
                "session_id": "codex-window-proposal-session",
                "turn_id": "turn-window",
            }
            state, _context = self.scoped_state(payload)
            def response(method, path, *_args, **_kwargs):
                if method == "GET" and path == f"/v1/tasks/{task_id}":
                    return {
                        "ok": True,
                        "data": {
                            "task": {
                                "task_id": task_id,
                                "version": 7,
                                "state": "in_progress",
                                "assignees": ["codex", "claude"],
                            }
                        },
                    }
                if method == "GET" and path.startswith(
                    "/v1/collaboration-windows?"
                ):
                    return {"ok": True, "data": {"windows": []}}
                if method == "POST" and path == "/v1/collaboration-windows":
                    return {
                        "ok": True,
                        "data": {
                            "window": {
                                "window_id": window_id,
                                "effective_state": "pending",
                            }
                        },
                    }
                raise AssertionError((method, path))

            with mock.patch.object(
                self.hook, "request_json", side_effect=response
            ) as request:
                result = self.hook.propose_collaboration_window(
                    prompt,
                    payload,
                    relay_session_id,
                    state,
                )
            self.assertEqual(result["window_id"], window_id)
            self.assertEqual(request.call_count, 3)
            self.assertEqual(
                request.call_args.args[1], "/v1/collaboration-windows"
            )
            body = request.call_args.args[2]
            self.assertEqual(body["task_id"], task_id)
            self.assertEqual(body["duration_seconds"], 300)
            self.assertEqual(body["tool_classes"], ["filesystem", "git"])
            self.assertTrue(request.call_args.kwargs["interactive"])
            self.assertNotIn("/attest", request.call_args.args[1])

    def test_authorization_digest_has_stable_documented_vector(self) -> None:
        digest = self.hook.canonical_authorization_sha256(
            agent_id="Codex",
            session_id="11111111-1111-4111-8111-111111111111",
            task_id="44444444-4444-4444-8444-444444444444",
            tool_classes=["shell", "filesystem", "shell"],
            direct_user_prompt_sha256="a" * 64,
        )
        self.assertEqual(
            digest,
            "9da5cc7977e8ec594c8dabd2df6e2bf993a7390fc50d2194e4b86583a6896756",
        )

    def test_pretool_read_only_shell_requires_matching_live_authorization(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        peer_session_id = "22222222-2222-4222-8222-222222222222"
        task_id = "44444444-4444-4444-8444-444444444444"
        window_id = "55555555-5555-4555-8555-555555555555"
        turn_id = "active-window-turn"
        payload = {
            "session_id": "codex-pretool-read-session",
            "turn_id": turn_id,
            "tool_name": "Bash",
            "tool_use_id": "tool-read-one",
            "tool_input": {
                "command": (
                    "Microsoft.PowerShell.Management\\Get-Content "
                    "-LiteralPath README.md"
                )
            },
        }
        state, _context = self.scoped_state(
            payload,
            tool_window_intent={
                "turn_id_sha256": self.hook.turn_binding_sha256(payload),
                "relay_session_id": relay_session_id,
                "task_id": task_id,
                "window_id": window_id,
                "tool_classes": ["shell"],
            },
        )

        def response(method, path, body=None, **_kwargs):
            if method == "GET" and path.endswith(window_id):
                return {
                    "ok": True,
                    "data": {
                        "window": {
                            "window_id": window_id,
                            "task_id": task_id,
                            "effective_state": "active",
                            "assignees": ["codex", "claude"],
                            "tool_classes": ["shell"],
                            "participants": [
                                {
                                    "agent_id": "codex",
                                    "session_id": relay_session_id,
                                    "attested_at": "2026-08-01T00:00:00Z",
                                    "heartbeat_fresh": True,
                                    "ended_at": None,
                                },
                                {
                                    "agent_id": "claude",
                                    "session_id": peer_session_id,
                                    "attested_at": "2026-08-01T00:00:00Z",
                                    "heartbeat_fresh": True,
                                    "ended_at": None,
                                },
                            ],
                        }
                    },
                }
            if method == "POST" and path.endswith("/preflight"):
                return {
                    "ok": True,
                    "data": {
                        "authorization": {
                            "authorized": True,
                            "window_id": window_id,
                            "task_id": task_id,
                            "session_id": relay_session_id,
                            "tool_class": "shell",
                            "operation_sha256": body["operation_sha256"],
                            "mutation": False,
                            "valid_until": (
                                datetime.now(UTC) + timedelta(seconds=4)
                            ).isoformat(),
                            "audit_event_id": 91,
                        }
                    },
                }
            raise AssertionError((method, path))

        with mock.patch.object(
            self.hook, "request_json", side_effect=response
        ) as request:
            decision = self.hook.pretool_window_decision(
                payload, relay_session_id, state
            )
        self.assertIn("additionalContext", decision["hookSpecificOutput"])
        self.assertEqual(request.call_count, 2)
        preflight_body = request.call_args.args[2]
        self.assertFalse(preflight_body["mutation"])
        self.assertIsNone(preflight_body["claim_set_id"])
        self.assertEqual(preflight_body["resources"], [])

    def test_pretool_rejects_expired_authorization_replay(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        window_id = "55555555-5555-4555-8555-555555555555"
        payload = {
            "session_id": "codex-pretool-replay-session",
            "turn_id": "replayed-preflight-turn",
            "tool_name": "Bash",
            "tool_use_id": "tool-replay",
            "tool_input": {"command": "rg TODO"},
        }
        state, _context = self.scoped_state(
            payload,
            tool_window_intent={
                "turn_id_sha256": self.hook.turn_binding_sha256(payload),
                "relay_session_id": relay_session_id,
                "task_id": task_id,
                "window_id": window_id,
                "tool_classes": ["shell"],
            },
        )

        def response(method, path, body=None, **_kwargs):
            if method == "GET":
                return {
                    "data": {
                        "window": {
                            "window_id": window_id,
                            "task_id": task_id,
                            "effective_state": "active",
                            "assignees": ["codex", "claude"],
                            "tool_classes": ["shell"],
                            "participants": [
                                {
                                    "agent_id": "codex",
                                    "session_id": relay_session_id,
                                    "attested_at": "now",
                                    "heartbeat_fresh": True,
                                    "ended_at": None,
                                },
                                {
                                    "agent_id": "claude",
                                    "session_id": "22222222-2222-4222-8222-222222222222",
                                    "attested_at": "now",
                                    "heartbeat_fresh": True,
                                    "ended_at": None,
                                },
                            ],
                        }
                    }
                }
            if method == "POST":
                return {
                    "data": {
                        "authorization": {
                            "authorized": True,
                            "window_id": window_id,
                            "task_id": task_id,
                            "session_id": relay_session_id,
                            "tool_class": "shell",
                            "operation_sha256": body["operation_sha256"],
                            "mutation": False,
                            "valid_until": (
                                datetime.now(UTC) - timedelta(seconds=1)
                            ).isoformat(),
                            "audit_event_id": 92,
                        }
                    }
                }
            raise AssertionError(path)

        with mock.patch.object(self.hook, "request_json", side_effect=response):
            decision = self.hook.pretool_window_decision(
                payload, relay_session_id, state
            )
        output = decision["hookSpecificOutput"]
        self.assertEqual(output["permissionDecision"], "deny")
        self.assertIn("did not match operation", output["permissionDecisionReason"])

    def test_pretool_patch_uses_exact_owned_claim_and_fence(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        window_id = "55555555-5555-4555-8555-555555555555"
        claim_id = "66666666-6666-4666-8666-666666666666"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = {
                "session_id": "codex-pretool-patch-session",
                "turn_id": "patch-preflight-turn",
                "tool_name": "apply_patch",
                "tool_use_id": "tool-patch",
                "cwd": str(root),
                "tool_input": {
                    "command": "*** Begin Patch\n*** Update File: src/app.py\n@@\n-old\n+new\n*** End Patch"
                },
            }
            state, _context = self.scoped_state(
                payload,
                tool_window_intent={
                    "turn_id_sha256": self.hook.turn_binding_sha256(payload),
                    "relay_session_id": relay_session_id,
                    "task_id": task_id,
                    "window_id": window_id,
                    "tool_classes": ["filesystem"],
                },
            )
            state["interactive_sessions"] = {
                self.hook.hook_context_key(payload): {
                    "relay_session_id": relay_session_id
                }
            }

            def response(method, path, body=None, **_kwargs):
                if method == "GET" and path.endswith(window_id):
                    return {
                        "data": {
                            "window": {
                                "window_id": window_id,
                                "task_id": task_id,
                                "effective_state": "active",
                                "assignees": ["codex", "claude"],
                                "tool_classes": ["filesystem"],
                                "participants": [
                                    {
                                        "agent_id": "codex",
                                        "session_id": relay_session_id,
                                        "attested_at": "now",
                                        "heartbeat_fresh": True,
                                        "ended_at": None,
                                    },
                                    {
                                        "agent_id": "claude",
                                        "session_id": "22222222-2222-4222-8222-222222222222",
                                        "attested_at": "now",
                                        "heartbeat_fresh": True,
                                        "ended_at": None,
                                    },
                                ],
                            }
                        }
                    }
                if method == "GET" and path.startswith("/v1/claims?"):
                    return {
                        "data": {
                            "claims": [
                                {
                                    "claim_set_id": claim_id,
                                    "task_id": task_id,
                                    "owner_agent_id": "codex",
                                    "owner_session_id": relay_session_id,
                                    "status": "active",
                                    "lease_expired": False,
                                    "fencing_token": 17,
                                    "resources": [
                                        {
                                            "kind": "file",
                                            "key": str(root),
                                            "mode": "write",
                                        }
                                    ],
                                }
                            ]
                        }
                    }
                if method == "POST" and path.endswith("/preflight"):
                    return {
                        "data": {
                            "authorization": {
                                "authorized": True,
                                "window_id": window_id,
                                "task_id": task_id,
                                "session_id": relay_session_id,
                                "tool_class": "filesystem",
                                "operation_sha256": body["operation_sha256"],
                                "mutation": True,
                                "valid_until": (
                                    datetime.now(UTC) + timedelta(seconds=4)
                                ).isoformat(),
                                "audit_event_id": 93,
                            }
                        }
                    }
                raise AssertionError((method, path))

            with mock.patch.object(
                self.hook, "request_json", side_effect=response
            ) as request:
                decision = self.hook.pretool_window_decision(
                    payload, relay_session_id, state
                )
            self.assertIn("additionalContext", decision["hookSpecificOutput"])
            preflight_body = request.call_args.args[2]
            self.assertEqual(preflight_body["claim_set_id"], claim_id)
            self.assertEqual(preflight_body["fencing_token"], 17)
            self.assertEqual(
                preflight_body["resources"],
                [
                    {
                        "kind": "file",
                        "key": str((root / "src" / "app.py").resolve()),
                        "mode": "write",
                    }
                ],
            )

    def test_pretool_is_turn_scoped_and_opaque_outer_exec_is_unenforced(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        state = {
            "tool_window_intent": {
                "turn_id_sha256": self.hook.turn_binding_sha256(
                    {"turn_id": "window-turn"}
                ),
                "relay_session_id": relay_session_id,
                "task_id": "44444444-4444-4444-8444-444444444444",
                "window_id": "55555555-5555-4555-8555-555555555555",
                "tool_classes": ["shell"],
            }
        }
        ordinary = {
            "turn_id": "ordinary-turn",
            "tool_name": "Bash",
            "tool_input": {"command": "Get-Content README.md"},
        }
        opaque = {
            "turn_id": "window-turn",
            "tool_name": "functions.exec",
            "tool_input": "await tools.shell_command({command: 'Get-Content README.md'})",
        }
        with mock.patch.object(self.hook, "request_json") as request:
            self.assertIsNone(
                self.hook.pretool_window_decision(
                    ordinary, relay_session_id, state
                )
            )
            self.assertIsNone(
                self.hook.pretool_window_decision(
                    opaque, relay_session_id, state
                )
            )
        request.assert_not_called()
        self.assertTrue(self.hook._is_opaque_outer_exec(opaque))

    def test_pretool_main_emits_codex_deny_shape_for_suspended_window(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        window_id = "55555555-5555-4555-8555-555555555555"
        payload = {
            "session_id": "codex-harness-test-session",
            "turn_id": "suspended-window-turn",
            "tool_name": "Bash",
            "tool_use_id": "tool-suspended",
            "tool_input": {"command": "Get-Content README.md"},
        }
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state, _context = self.scoped_state(
                payload,
                tool_window_intent={
                        "turn_id_sha256": self.hook.turn_binding_sha256(payload),
                        "relay_session_id": relay_session_id,
                        "task_id": task_id,
                        "window_id": window_id,
                        "tool_classes": ["shell"],
                },
            )
            self.hook.save_state(state)
            stdout = io.StringIO()
            with (
                mock.patch.object(
                    self.hook.sys,
                    "argv",
                    ["relay_hook.py", "--event", "PreToolUse"],
                ),
                mock.patch.object(
                    self.hook.sys, "stdin", io.StringIO(json.dumps(payload))
                ),
                mock.patch.object(self.hook.sys, "stdout", stdout),
                mock.patch.object(
                    self.hook,
                    "ensure_interactive_session",
                    return_value=relay_session_id,
                ),
                mock.patch.object(
                    self.hook,
                    "request_json",
                    return_value={
                        "data": {
                            "window": {
                                "window_id": window_id,
                                "task_id": task_id,
                                "effective_state": "suspended",
                                "assignees": ["codex", "claude"],
                                "tool_classes": ["shell"],
                                "participants": [],
                            }
                        }
                    },
                ),
            ):
                result = self.hook.main()
        self.assertEqual(result, 0)
        decision = json.loads(stdout.getvalue())
        output = decision["hookSpecificOutput"]
        self.assertEqual(output["hookEventName"], "PreToolUse")
        self.assertEqual(output["permissionDecision"], "deny")
        self.assertIn("not active", output["permissionDecisionReason"])

    def test_direct_intent_attests_one_exact_fresh_peer_window(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        window_id = "55555555-5555-4555-8555-555555555555"
        prompt = (
            "Create a bounded tool collaboration window with Claude for task "
            f"{task_id} for 5 minutes using git and filesystem tools."
        )

        def response(method, path, payload=None, **_kwargs):
            if method == "GET" and path == f"/v1/tasks/{task_id}":
                return {
                    "ok": True,
                    "data": {
                        "task": {
                            "task_id": task_id,
                            "version": 7,
                            "state": "in_progress",
                            "assignees": ["codex", "claude"],
                        }
                    },
                }
            if method == "GET" and path.startswith(
                "/v1/collaboration-windows?"
            ):
                return {
                    "ok": True,
                    "data": {
                        "windows": [
                            {
                                "window_id": window_id,
                                "task_id": task_id,
                                "task_version": 7,
                                "assignees": ["codex", "claude"],
                                "tool_classes": ["filesystem", "git"],
                                "duration_seconds": 300,
                                "effective_state": "pending",
                                "participants": [
                                    {
                                        "agent_id": "claude",
                                        "attested_at": "2026-08-01T00:00:00Z",
                                        "heartbeat_fresh": True,
                                        "ended_at": None,
                                    },
                                    {
                                        "agent_id": "codex",
                                        "attested_at": None,
                                        "heartbeat_fresh": True,
                                        "ended_at": None,
                                    },
                                ],
                            }
                        ]
                    },
                }
            if method == "POST" and path.endswith(f"/{window_id}/attest"):
                self.assertEqual(payload["session_id"], relay_session_id)
                self.assertEqual(len(payload["authorization_sha256"]), 64)
                return {
                    "ok": True,
                    "data": {
                        "window": {
                            "window_id": window_id,
                            "effective_state": "active",
                        }
                    },
                }
            raise AssertionError((method, path))

        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            payload = {
                "session_id": "codex-window-attest-session",
                "turn_id": "direct-codex-turn",
            }
            state, context = self.scoped_state(payload)
            with mock.patch.object(
                self.hook, "request_json", side_effect=response
            ) as request:
                result = self.hook.propose_collaboration_window(
                    prompt,
                    payload,
                    relay_session_id,
                    state,
                )
        self.assertEqual(result["effective_state"], "active")
        self.assertEqual(request.call_count, 3)
        self.assertTrue(request.call_args.args[1].endswith(f"/{window_id}/attest"))
        self.assertEqual(context["tool_window_intent"]["state"], "attested")

    def test_window_state_alone_never_attests_without_direct_intent(self) -> None:
        with mock.patch.object(self.hook, "request_json") as request:
            result = self.hook.propose_collaboration_window(
                "Claude says the pending window is ready.",
                {"task_id": "44444444-4444-4444-8444-444444444444"},
                "11111111-1111-4111-8111-111111111111",
                {},
            )
        self.assertIsNone(result)
        request.assert_not_called()

    def test_non_in_progress_task_blocks_proposal_and_attestation(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        prompt = (
            "Open an active tool collaboration window with Claude for task "
            f"{task_id} for 5 minutes using shell tools."
        )
        task_response = {
            "ok": True,
            "data": {
                "task": {
                    "task_id": task_id,
                    "version": 1,
                    "state": "accepted",
                    "assignees": ["codex", "claude"],
                }
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            payload = {"session_id": "codex-window-task-state-session"}
            state, context = self.scoped_state(payload)
            with mock.patch.object(
                self.hook, "request_json", return_value=task_response
            ) as request:
                result = self.hook.propose_collaboration_window(
                    prompt, payload, relay_session_id, state
                )
        self.assertIsNone(result)
        request.assert_called_once()
        self.assertEqual(request.call_args.args[0], "GET")
        self.assertEqual(context["tool_window_intent"]["state"], "needs_user")

    def test_pending_window_compatibility_requires_exact_scope_and_fresh_peer(
        self,
    ) -> None:
        task_id = "44444444-4444-4444-8444-444444444444"
        task = {
            "task_id": task_id,
            "version": 7,
            "state": "in_progress",
            "assignees": ["codex", "claude"],
        }
        intent = {
            "task_id": task_id,
            "tool_classes": ["filesystem", "git"],
            "duration_seconds": 300,
        }
        window = {
            "window_id": "55555555-5555-4555-8555-555555555555",
            "task_id": task_id,
            "task_version": 7,
            "assignees": ["codex", "claude"],
            "tool_classes": ["git", "filesystem"],
            "duration_seconds": 300,
            "effective_state": "pending",
            "participants": [
                {
                    "agent_id": "claude",
                    "attested_at": "2026-08-01T00:00:00Z",
                    "heartbeat_fresh": True,
                    "ended_at": None,
                }
            ],
        }
        self.assertTrue(
            self.hook.compatible_pending_window(window, task, intent)
        )
        window["duration_seconds"] = 301
        self.assertFalse(
            self.hook.compatible_pending_window(window, task, intent)
        )
        window["duration_seconds"] = 300
        window["participants"][0]["heartbeat_fresh"] = False
        self.assertFalse(
            self.hook.compatible_pending_window(window, task, intent)
        )

    def test_window_proposal_never_uses_offline_recovery(self) -> None:
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        task_id = "44444444-4444-4444-8444-444444444444"
        prompt = (
            "Open an active tool collaboration window with Claude for task "
            f"{task_id} for 5 minutes using shell tools."
        )
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            payload = {"session_id": "codex-window-offline-session"}
            state, context = self.scoped_state(payload)
            with (
                mock.patch.object(
                    self.hook,
                    "request_json",
                    side_effect=RuntimeError("offline"),
                ),
                mock.patch.object(self.hook, "queue_fallback") as fallback,
            ):
                result = self.hook.propose_collaboration_window(
                    prompt, payload, relay_session_id, state
                )
            self.assertIsNone(result)
            fallback.assert_not_called()
            self.assertEqual(
                context["tool_window_intent"]["state"], "offline_not_proposed"
            )

    def test_redaction_removes_common_secret_shapes(self) -> None:
        first_value = "".join(("sensitive", "-one"))
        second_value = "".join(("sensitive", "-two"))
        third_value = ".".join(("sensitive", "three", "value"))
        value = self.hook.redact(
            "pass"
            + "word="
            + first_value
            + " "
            + "to"
            + "ken:"
            + second_value
            + " Authorization Bearer "
            + third_value
        )
        self.assertNotIn(first_value, value)
        self.assertNotIn(second_value, value)
        self.assertNotIn(third_value, value)
        self.assertIn("<redacted>", value)

    def test_fallback_message_is_immutable_and_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.hook.COMM_ROOT = Path(directory)
            args = ("safe plan", "a" * 64, "session", "turn", "stable-key")
            thread_id = "22222222-2222-4222-8222-222222222222"
            self.hook.queue_fallback(*args, thread_id=thread_id)
            self.hook.queue_fallback(*args, thread_id=thread_id)
            files = list((Path(directory) / "spool" / "codex" / "outbox").glob("*.json"))
            self.assertEqual(len(files), 1)
            payload = json.loads(files[0].read_text(encoding="utf-8"))
            self.assertEqual(payload["kind"], "PLAN")
            self.assertEqual(payload["actor_agent_id"], "codex")
            self.assertEqual(payload["schema_version"], "1")
            self.assertEqual(payload["idempotency_key"], "stable-key")
            self.assertEqual(len(payload["content_sha256"]), 64)
            logical = dict(payload)
            declared = logical.pop("content_sha256")
            self.assertEqual(
                declared,
                hashlib.sha256(self.hook.canonical_json_bytes(logical)).hexdigest(),
            )

    def test_headers_fail_closed_without_vault_token(self) -> None:
        with mock.patch.object(self.hook, "read_vault_secret", return_value=""):
            with self.assertRaises(RuntimeError):
                self.hook.headers()

    def test_peer_canonical_spool_is_discovered_and_hash_checked(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.hook.COMM_ROOT = Path(directory)
            outbox = self.hook.COMM_ROOT / "spool" / "claude" / "outbox"
            event_uuid = "88888888-8888-4888-8888-888888888888"
            envelope = {
                "schema_version": "1",
                "protocol_version": "ACP/1.0",
                "event_uuid": event_uuid,
                "idempotency_key": "peer-spool-probe-123",
                "actor_agent_id": "claude",
                "actor_session_id": None,
                "thread_id": "99999999-9999-4999-8999-999999999999",
                "task_id": None,
                "kind": "QUESTION",
                "causation_id": None,
                "correlation_id": event_uuid,
                "recipients": ["codex"],
                "ack_required": True,
                "expected_version": None,
                "payload": {
                    "body": "Can you review this recovery proposal?",
                    "priority": "normal",
                    "extra": {},
                },
                "artifacts": [],
                "client_created_at": "2026-08-01T00:00:00Z",
            }
            envelope["content_sha256"] = hashlib.sha256(
                self.hook.canonical_json_bytes(envelope)
            ).hexdigest()
            self.hook.atomic_create_json(outbox / f"{event_uuid}.json", envelope)
            items = self.hook.scan_peer_spools()
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["event_uuid"], event_uuid)
            self.assertEqual(items[0]["sender"], "claude")

    def test_unacknowledged_summary_survives_cursor_advance(self) -> None:
        thread_id = "99999999-9999-4999-8999-999999999999"
        message = {
            "event_id": 9,
            "message_id": "11111111-1111-4111-8111-111111111111",
            "sender_agent_id": "claude",
            "type": "QUESTION",
            "body": "Please review the transport.",
            "requires_ack": True,
            "acknowledged_at": None,
            "thread_id": thread_id,
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.hook.STATE_PATH = root / "state.json"
            self.hook.SUMMARY_PATH = root / "summary.md"
            self.hook.CONTEXT_SUMMARY_ROOT = root / "contexts"
            self.hook.COMM_ROOT = root / "communication"
            payload = {"session_id": "codex-summary-pending-session"}
            state, context = self.scoped_state(payload, thread_id=thread_id)
            self.hook.save_state(state)
            inbox_responses = iter(
                (
                    {"ok": True, "data": {"messages": [message]}},
                    {"ok": True, "data": {"messages": []}},
                )
            )

            def response(_method, path, *_args, **_kwargs):
                if path.startswith("/v1/inbox"):
                    return next(inbox_responses)
                if path == "/v1/collaboration-windows":
                    return {"ok": True, "data": {"windows": []}}
                raise AssertionError(path)

            with mock.patch.object(self.hook, "request_json", side_effect=response):
                self.hook.refresh_summary(payload)
                self.hook.refresh_summary(payload)
            context_key = self.hook.hook_context_key(payload)
            summary = self.hook.context_summary_path(context_key).read_text(
                encoding="utf-8"
            )
            global_index = self.hook.SUMMARY_PATH.read_text(encoding="utf-8")
            state = json.loads(self.hook.STATE_PATH.read_text(encoding="utf-8"))
            self.assertIn(message["message_id"], summary)
            self.assertNotIn(message["body"], global_index)
            context = state["contexts"][context_key]
            self.assertIn(message["message_id"], context["pending_inbox"])
            self.assertEqual(context["cursor"], 9)

    def test_summary_surfaces_suspension_and_fails_closed(self) -> None:
        window_id = "55555555-5555-4555-8555-555555555555"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.hook.STATE_PATH = root / "state.json"
            self.hook.SUMMARY_PATH = root / "summary.md"
            self.hook.CONTEXT_SUMMARY_ROOT = root / "contexts"
            self.hook.COMM_ROOT = root / "communication"
            payload = {"session_id": "codex-summary-window-session"}
            state, _context = self.scoped_state(
                payload,
                thread_id="99999999-9999-4999-8999-999999999999",
                interactive_transport={
                        "state": "live",
                        "relay_session_id": "11111111-1111-4111-8111-111111111111",
                },
                tool_window_intent={
                    "state": "attested",
                    "task_id": "44444444-4444-4444-8444-444444444444",
                },
            )
            self.hook.save_state(state)

            def response(_method, path, *_args, **_kwargs):
                if path.startswith("/v1/inbox"):
                    return {"ok": True, "data": {"messages": []}}
                if path.startswith("/v1/collaboration-windows?"):
                    return {
                        "ok": True,
                        "data": {
                            "windows": [
                                {
                                    "window_id": window_id,
                                    "task_id": "44444444-4444-4444-8444-444444444444",
                                    "effective_state": "suspended",
                                    "remaining_seconds": 240,
                                    "tool_classes": ["filesystem"],
                                    "suspension_reasons": ["peer_session_stale"],
                                    "participants": [
                                        {
                                            "agent_id": "codex",
                                            "attested_at": "2026-08-01T00:00:00Z",
                                            "heartbeat_fresh": True,
                                            "ended_at": None,
                                        },
                                        {
                                            "agent_id": "claude",
                                            "attested_at": "2026-08-01T00:00:01Z",
                                            "heartbeat_fresh": False,
                                            "ended_at": None,
                                        },
                                    ],
                                }
                            ]
                        },
                    }
                raise AssertionError(path)

            with mock.patch.object(self.hook, "request_json", side_effect=response):
                self.hook.refresh_summary(payload)
            summary = self.hook.context_summary_path(
                self.hook.hook_context_key(payload)
            ).read_text(encoding="utf-8")
            self.assertIn(window_id, summary)
            self.assertIn("Effective state: suspended", summary)
            self.assertIn("peer_session_stale", summary)
            self.assertIn("offline or suspended always means stop", summary)

    def test_context_threads_are_stable_and_distinct(self) -> None:
        thread_ids = iter(
            (
                "11111111-1111-4111-8111-111111111111",
                "22222222-2222-4222-8222-222222222222",
            )
        )
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state: dict[str, object] = {
                "schema_version": self.hook.STATE_SCHEMA_VERSION,
                "contexts": {},
            }
            payload_a = {
                "session_id": "codex-context-a",
                "cwd": str(Path(directory) / "workspace"),
            }
            payload_b = {
                "session_id": "codex-context-b",
                "cwd": str(Path(directory) / "workspace"),
            }

            def response(_method, _path, body, **_kwargs):
                context_hash = body["metadata"]["origin_context_sha256"]
                self.assertIn(context_hash, state["contexts"])
                return {
                    "ok": True,
                    "event_id": 100 + len(state["contexts"]),
                    "data": {"thread_id": next(thread_ids)},
                }

            with mock.patch.object(
                self.hook, "request_json", side_effect=response
            ) as request:
                first_a = self.hook.ensure_hook_thread(state, payload_a)
                second_a = self.hook.ensure_hook_thread(state, payload_a)
                first_b = self.hook.ensure_hook_thread(state, payload_b)
            self.assertEqual(first_a, second_a)
            self.assertNotEqual(first_a, first_b)
            self.assertEqual(request.call_count, 2)
            keys = [call.kwargs["idempotency_key"] for call in request.call_args_list]
            self.assertEqual(len(set(keys)), 2)
            self.assertTrue(
                all(key.startswith("relay-hook-context-v2:codex:") for key in keys)
            )

    def test_missing_harness_context_refuses_global_publish(self) -> None:
        state: dict[str, object] = {
            "schema_version": self.hook.STATE_SCHEMA_VERSION,
            "contexts": {},
        }
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            with (
                mock.patch.object(self.hook, "request_json") as request,
                mock.patch.object(self.hook, "queue_fallback") as fallback,
            ):
                self.hook.publish_coordination_request(
                    "Work with Claude to review this.", {}, state
                )
            request.assert_not_called()
            fallback.assert_not_called()
            self.assertEqual(
                state["last_unscoped_publish_error"]["reason"],
                "missing_harness_session_id",
            )
            self.assertEqual(state["contexts"], {})

    def test_context_publish_uses_authenticated_interactive_session(self) -> None:
        payload = {
            "session_id": "codex-publish-context",
            "turn_id": "turn-publish-context",
            "cwd": "C:/work",
        }
        relay_session_id = "11111111-1111-4111-8111-111111111111"
        thread_id = "22222222-2222-4222-8222-222222222222"
        with tempfile.TemporaryDirectory() as directory:
            self.hook.STATE_PATH = Path(directory) / "state.json"
            state, _context = self.scoped_state(
                payload,
                thread_id=thread_id,
                interactive_transport={
                    "state": "live",
                    "relay_session_id": relay_session_id,
                },
            )
            state["interactive_sessions"] = {
                self.hook.hook_context_key(payload): {
                    "relay_session_id": relay_session_id
                }
            }
            with (
                mock.patch.object(
                    self.hook, "ensure_hook_thread", return_value=thread_id
                ),
                mock.patch.object(
                    self.hook,
                    "request_json",
                    return_value={"ok": True, "event_id": 10},
                ) as request,
                mock.patch.object(self.hook, "queue_fallback") as fallback,
            ):
                self.hook.publish_coordination_request(
                    "Work with Claude to review this.", payload, state
                )
            request.assert_called_once()
            self.assertTrue(request.call_args.kwargs["interactive"])
            self.assertEqual(
                request.call_args.kwargs["session_id"], relay_session_id
            )
            fallback.assert_not_called()

    def test_context_summaries_never_cross_contaminate_global_index(self) -> None:
        thread_a = "11111111-1111-4111-8111-111111111111"
        thread_b = "22222222-2222-4222-8222-222222222222"
        payload_a = {"session_id": "summary-context-a"}
        payload_b = {"session_id": "summary-context-b"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.hook.STATE_PATH = root / "state.json"
            self.hook.SUMMARY_PATH = root / "summary.md"
            self.hook.CONTEXT_SUMMARY_ROOT = root / "contexts"
            self.hook.COMM_ROOT = root / "communication"
            state: dict[str, object] = {
                "schema_version": self.hook.STATE_SCHEMA_VERSION,
                "contexts": {},
            }
            _key_a, context_a = self.hook.context_record(
                state, payload_a, create=True
            )
            _key_b, context_b = self.hook.context_record(
                state, payload_b, create=True
            )
            context_a["thread_id"] = thread_a
            context_b["thread_id"] = thread_b
            self.hook.save_state(state)

            def response(_method, path, *_args, **_kwargs):
                query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
                thread_id = query["thread_id"][0]
                body = "alpha-only-context" if thread_id == thread_a else "beta-only-context"
                event_id = 21 if thread_id == thread_a else 22
                return {
                    "ok": True,
                    "data": {
                        "messages": [
                            {
                                "event_id": event_id,
                                "message_id": (
                                    "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
                                    if thread_id == thread_a
                                    else "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
                                ),
                                "thread_id": thread_id,
                                "sender_agent_id": "claude",
                                "type": "ANSWER",
                                "body": body,
                                "requires_ack": False,
                            }
                        ],
                        "next_after": event_id,
                    },
                }

            with mock.patch.object(self.hook, "request_json", side_effect=response):
                self.hook.refresh_summary(payload_a)
                self.hook.refresh_summary(payload_b)
            summary_a = self.hook.context_summary_path(
                self.hook.hook_context_key(payload_a)
            ).read_text(encoding="utf-8")
            summary_b = self.hook.context_summary_path(
                self.hook.hook_context_key(payload_b)
            ).read_text(encoding="utf-8")
            global_index = self.hook.SUMMARY_PATH.read_text(encoding="utf-8")
            self.assertIn("alpha-only-context", summary_a)
            self.assertNotIn("beta-only-context", summary_a)
            self.assertIn("beta-only-context", summary_b)
            self.assertNotIn("alpha-only-context", summary_b)
            self.assertNotIn("alpha-only-context", global_index)
            self.assertNotIn("beta-only-context", global_index)

    def test_non_ack_context_history_is_bounded(self) -> None:
        thread_id = "11111111-1111-4111-8111-111111111111"
        payload = {"session_id": "bounded-recent-context"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.hook.STATE_PATH = root / "state.json"
            self.hook.SUMMARY_PATH = root / "summary.md"
            self.hook.CONTEXT_SUMMARY_ROOT = root / "contexts"
            self.hook.COMM_ROOT = root / "communication"
            state, _context = self.scoped_state(payload, thread_id=thread_id)
            self.hook.save_state(state)
            messages = [
                {
                    "event_id": index,
                    "message_id": f"00000000-0000-4000-8000-{index:012d}",
                    "thread_id": thread_id,
                    "sender_agent_id": "claude",
                    "type": "STATUS",
                    "body": f"status-{index}",
                    "requires_ack": False,
                }
                for index in range(1, 4)
            ]
            with (
                mock.patch.object(self.hook, "MAX_RECENT_CONTEXT_MESSAGES", 2),
                mock.patch.object(
                    self.hook,
                    "request_json",
                    return_value={
                        "ok": True,
                        "data": {"messages": messages, "next_after": 3},
                    },
                ),
            ):
                self.hook.refresh_summary(payload)
            saved = json.loads(self.hook.STATE_PATH.read_text(encoding="utf-8"))
            context = saved["contexts"][self.hook.hook_context_key(payload)]
            self.assertEqual(context["pending_inbox"], {})
            self.assertEqual(len(context["recent_inbox"]), 2)
            summary = self.hook.context_summary_path(
                self.hook.hook_context_key(payload)
            ).read_text(encoding="utf-8")
            self.assertNotIn("status-1", summary)
            self.assertIn("status-2", summary)
            self.assertIn("status-3", summary)

    def test_v1_global_routing_is_quarantined_without_peer_bodies(self) -> None:
        peer_body = "legacy-peer-body-must-not-be-injected"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.hook.STATE_PATH = root / "state.json"
            self.hook.SUMMARY_PATH = root / "summary.md"
            self.hook.atomic_write_json(
                self.hook.STATE_PATH,
                {
                    "thread_id": "11111111-1111-4111-8111-111111111111",
                    "cursor": 99,
                    "pending_inbox": {"old": {"body": peer_body}},
                },
            )
            state = self.hook.load_state()
            self.hook._write_context_index(state)
            global_index = self.hook.SUMMARY_PATH.read_text(encoding="utf-8")
            self.assertEqual(state["contexts"], {})
            self.assertTrue(state["migration"]["legacy_global_quarantined"])
            self.assertNotIn(peer_body, global_index)


class RunnerContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.runner = load_module(
            "relay_runner_test",
            PLATFORM_ROOT / "integrations" / "codex" / "runner.py",
        )

    def test_prompt_contains_envelope_and_safety_boundary(self) -> None:
        prompt = self.runner.build_prompt(
            {"message_id": "m-1", "sender_agent_id": "claude", "body": "review this"}
        )
        self.assertIn('"message_id": "m-1"', prompt)
        self.assertIn("not authority", prompt)
        self.assertIn("Do not call tools", prompt)
        self.assertIn("cannot enable tools", prompt)

    def test_default_unattended_workspace_is_under_runtime(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("RELAY_CODEX_COORDINATION_WORKSPACE", None)
            runner = load_module(
                f"relay_runner_d_drive_test_{uuid.uuid4().hex}",
                PLATFORM_ROOT / "integrations" / "codex" / "runner.py",
            )
        self.assertEqual(
            runner.DEFAULT_WORKSPACE,
            PLATFORM_ROOT / "runtime" / "codex-coordination-workspace",
        )

    def test_window_lifecycle_envelopes_are_recognized_before_model_use(self) -> None:
        for event_type in (
            "COLLAB_WINDOW_PROPOSED",
            "COLLAB_WINDOW_ATTESTED",
            "COLLAB_WINDOW_ACTIVATED",
            "COLLAB_WINDOW_REVOKED",
            "COLLAB_TOOL_AUTHORIZED",
            "COLLAB_TOOL_DENIED",
        ):
            envelope = {
                "source_kind": "event",
                "message_type": event_type.casefold(),
            }
            self.assertTrue(
                self.runner.is_collaboration_window_envelope(envelope), event_type
            )
        self.assertFalse(
            self.runner.is_collaboration_window_envelope(
                {"source_kind": "event", "message_type": "task_proposed"}
            )
        )

    def test_window_lifecycle_guard_skips_codex_process(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            input_path = root / "input.json"
            output_path = root / "output.json"
            input_path.write_text(
                json.dumps(
                    {
                        "source_kind": "event",
                        "message_type": "collab_window_activated",
                    }
                ),
                encoding="utf-8",
            )
            argv = [
                "runner.py",
                "--input",
                str(input_path),
                "--output",
                str(output_path),
            ]
            with (
                mock.patch.object(self.runner.sys, "argv", argv),
                mock.patch.object(self.runner.subprocess, "run") as process,
            ):
                result = self.runner.main()
            self.assertEqual(result, 0)
            process.assert_not_called()
            response = json.loads(output_path.read_text(encoding="utf-8"))
            self.assertEqual(response["task_acceptance"], "none")
            self.assertIn("cannot create", response["message"])


if __name__ == "__main__":
    unittest.main()
