from __future__ import annotations

import hashlib
import io
import runpy
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from cli.agent_comm import (
    _body_from_args,
    _filter_channel_feed,
    _filter_inbox_thread,
    _normalize_global_json,
    _parse_resource,
    _safe_legacy_source,
    _sha256_field,
    _tool_classes,
    _with_client,
    build_parser,
    parse_legacy_ledger,
)
from cli.client import ApiError
from cli.common import CliError


class CliParsingTests(unittest.TestCase):
    def test_runpy_launcher_can_resolve_sibling_modules(self) -> None:
        cli_path = Path(__file__).resolve().parents[1] / "agent_comm.py"
        original_path = list(sys.path)
        try:
            sys.path[:] = [
                item
                for item in sys.path
                if Path(item or ".").resolve() != cli_path.parent
            ]
            with patch.object(sys, "argv", [str(cli_path), "--help"]):
                with self.assertRaises(SystemExit) as caught:
                    runpy.run_path(str(cli_path), run_name="__main__")
            self.assertEqual(caught.exception.code, 0)
        finally:
            sys.path[:] = original_path

    def test_all_required_command_groups_parse(self) -> None:
        parser = build_parser()
        examples = (
            ["doctor"],
            ["serve"],
            ["agent", "list"],
            ["session", "heartbeat", "session-1"],
            ["session", "end", "session-1", "--reason", "done"],
            ["thread", "list"],
            ["channel", "list"],
            ["send", "thread-1", "hello", "--recipient", "claude"],
            ["inbox"],
            ["watch", "--max-events", "1"],
            ["ack", "message-1"],
            ["task", "list"],
            ["window", "list"],
            ["window", "get", "window-1"],
            ["claim", "list"],
            ["artifact", "get", "artifact-1"],
            ["audit"],
            ["fallback", "status"],
            ["legacy-import", "--dry-run"],
        )
        for argv in examples:
            with self.subTest(argv=argv):
                args = parser.parse_args(argv)
                self.assertTrue(callable(args.handler))

    def test_json_flag_can_be_last(self) -> None:
        args = build_parser().parse_args(
            _normalize_global_json(["fallback", "status", "--json"])
        )
        self.assertTrue(args.json)

    def test_resource_parser_preserves_windows_colons(self) -> None:
        result = _parse_resource("file:C:/Work/Project", "exclusive")
        self.assertEqual(result["kind"], "file")
        self.assertEqual(result["key"], "C:/Work/Project")

    def test_hash_and_tool_class_normalization_is_deterministic(self) -> None:
        self.assertEqual(_sha256_field("A" * 64, "digest"), "a" * 64)
        self.assertEqual(
            _tool_classes(["Shell,filesystem", "shell", "Git"]),
            ["shell", "filesystem", "git"],
        )
        with self.assertRaises(CliError) as caught:
            _sha256_field("the raw user prompt", "digest")
        self.assertEqual(caught.exception.code, "invalid_hash")

    def test_body_from_stdin_strips_utf8_bom(self) -> None:
        args = SimpleNamespace(body_file=None, body="-")
        with patch.object(sys, "stdin", io.StringIO("\ufeffhello from PowerShell")):
            self.assertEqual(_body_from_args(args), "hello from PowerShell")

    def test_inbox_thread_filter_rejects_foreign_rows_from_old_server(self) -> None:
        target = "11111111-1111-4111-8111-111111111111"
        response = {
            "ok": True,
            "data": {
                "messages": [
                    {"message_id": "keep", "thread_id": target},
                    {
                        "message_id": "reject",
                        "thread_id": "22222222-2222-4222-8222-222222222222",
                    },
                    {"message_id": "reject-missing"},
                ],
                "next_after": 99,
            },
        }
        filtered = _filter_inbox_thread(response, target)
        self.assertEqual(
            filtered["data"]["messages"],
            [{"message_id": "keep", "thread_id": target}],
        )
        self.assertEqual(filtered["data"]["next_after"], 99)
        self.assertEqual(filtered["data"]["local_thread_filter"], target)
        self.assertEqual(len(response["data"]["messages"]), 3)

    def test_channel_feed_filter_rejects_foreign_channel_rows(self) -> None:
        target = "11111111-1111-4111-8111-111111111111"
        response = {
            "ok": True,
            "data": {
                "messages": [
                    {
                        "event_id": 1,
                        "channel": {"thread_id": target, "kind": "project"},
                    },
                    {
                        "event_id": 2,
                        "channel": {
                            "thread_id": "22222222-2222-4222-8222-222222222222",
                            "kind": "global",
                        },
                    },
                    {"event_id": 3, "message": {"body": "missing channel"}},
                ]
            },
        }
        exact = _filter_channel_feed(response, thread_id=target)
        project = _filter_channel_feed(response, kind="project")
        self.assertEqual([item["event_id"] for item in exact["data"]["messages"]], [1])
        self.assertEqual(
            [item["event_id"] for item in project["data"]["messages"]], [1]
        )

    def test_json_input_help_documents_inline_and_utf8_file_forms(self) -> None:
        for argv in (
            ["agent", "register", "--help"],
            ["task", "create", "--help"],
            ["task", "transition", "--help"],
            ["artifact", "register", "--help"],
            ["fallback", "send", "--help"],
        ):
            with self.subTest(argv=argv):
                output = io.StringIO()
                with redirect_stdout(output), self.assertRaises(SystemExit) as raised:
                    build_parser().parse_args(argv)
                self.assertEqual(raised.exception.code, 0)
                self.assertIn(
                    "Accepts inline JSON or @PATH to a UTF-8 JSON file.",
                    " ".join(output.getvalue().split()),
                )


class RecordingClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    async def request(self, method: str, path: str, **kwargs):
        call = {"method": method, "path": path, **kwargs}
        self.calls.append(call)
        return {
            "ok": True,
            "data": {"window": {"window_id": "11111111-1111-1111-1111-111111111111"}},
            "event_id": 99,
        }


class ContextRecordingClient(RecordingClient):
    async def __aenter__(self):
        return self

    async def __aexit__(self, _exc_type, _exc, _tb) -> None:
        return None


class AutoHeartbeatTests(unittest.IsolatedAsyncioTestCase):
    SESSION = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"

    @staticmethod
    def args(session_id: str) -> SimpleNamespace:
        return SimpleNamespace(
            url="http://127.0.0.1:27831",
            agent_id="codex",
            actor_session_id=session_id,
            session_id=session_id,
            timeout=1.0,
            retries=0,
        )

    async def test_session_stale_heartbeats_exact_session_and_retries_once(self) -> None:
        client = ContextRecordingClient()
        attempts = 0

        async def operation(_client):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ApiError(
                    "stale",
                    code="session_stale",
                    status=409,
                )
            return {"ok": True, "data": {"retried": True}}

        with patch("cli.agent_comm.RelayClient", return_value=client):
            result = await _with_client(self.args(self.SESSION), operation)

        self.assertEqual(result["data"], {"retried": True})
        self.assertEqual(attempts, 2)
        self.assertEqual(len(client.calls), 1)
        heartbeat = client.calls[0]
        self.assertEqual(
            heartbeat["path"], f"/v1/sessions/{self.SESSION}/heartbeat"
        )
        self.assertEqual(heartbeat["session_id"], self.SESSION)
        self.assertTrue(
            str(heartbeat["idempotency_key"]).startswith(
                f"cli-auto-heartbeat:{self.SESSION}:"
            )
        )

    async def test_non_stale_authority_error_never_heartbeats_or_retries(self) -> None:
        client = ContextRecordingClient()
        attempts = 0

        async def operation(_client):
            nonlocal attempts
            attempts += 1
            raise ApiError(
                "fence mismatch",
                code="fencing_mismatch",
                status=409,
            )

        with (
            patch("cli.agent_comm.RelayClient", return_value=client),
            self.assertRaises(ApiError) as caught,
        ):
            await _with_client(self.args(self.SESSION), operation)

        self.assertEqual(caught.exception.code, "fencing_mismatch")
        self.assertEqual(attempts, 1)
        self.assertEqual(client.calls, [])


class ActiveWindowCommandTests(unittest.IsolatedAsyncioTestCase):
    SESSION_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    SESSION_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    TASK = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    WINDOW = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    CLAIM = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    PROMPT_HASH = "1" * 64
    AUTH_HASH = "2" * 64
    OP_HASH = "3" * 64

    async def invoke(self, argv: list[str]) -> tuple[object, RecordingClient]:
        args = build_parser().parse_args(argv)
        client = RecordingClient()

        async def use_client(_args, operation):
            return await operation(client)

        with patch("cli.agent_comm._with_client", side_effect=use_client):
            result = await args.handler(args)
        return result, client

    async def test_inbox_can_be_scoped_to_exact_thread(self) -> None:
        _, client = await self.invoke(
            [
                "inbox",
                "--after",
                "7",
                "--limit",
                "9",
                "--thread-id",
                self.WINDOW,
            ]
        )
        self.assertEqual(
            client.calls,
            [
                {
                    "method": "GET",
                    "path": "/v1/inbox",
                    "query": {
                        "after": 7,
                        "limit": 9,
                        "thread_id": self.WINDOW,
                    },
                }
            ],
        )

    async def test_task_acceptance_repetitions_preserve_commas(self) -> None:
        criterion = "health, readiness, dispatcher, and hooks pass"
        _, client = await self.invoke(
            [
                "task",
                "create",
                "--thread-id",
                self.WINDOW,
                "--title",
                "Reliability task",
                "--goal",
                "Preserve complete acceptance criteria",
                "--assignee",
                "codex",
                "--acceptance",
                criterion,
                "--acceptance",
                "peer verification recorded",
            ]
        )
        self.assertEqual(
            client.calls[0]["body"]["acceptance_criteria"],
            [criterion, "peer verification recorded"],
        )

    async def test_global_channel_ensure_uses_server_managed_identity(self) -> None:
        _, client = await self.invoke(
            [
                "channel",
                "ensure",
                "--kind",
                "global",
                "--idempotency-key",
                "channel-global-test-0001",
            ]
        )
        self.assertEqual(
            client.calls[0],
            {
                "method": "POST",
                "path": "/v1/channels/ensure",
                "body": {"kind": "global", "channel_key": "lobby"},
                "idempotency_key": "channel-global-test-0001",
            },
        )

    async def test_project_channel_ensure_preserves_explicit_membership(self) -> None:
        _, client = await self.invoke(
            [
                "channel",
                "ensure",
                "--kind",
                "project",
                "--key",
                "Relay-Hardening",
                "--title",
                "Relay hardening",
                "--participant",
                "codex,claude",
            ]
        )
        self.assertEqual(
            client.calls[0]["body"],
            {
                "kind": "project",
                "channel_key": "relay-hardening",
                "title": "Relay hardening",
                "participants": ["codex", "claude"],
            },
        )

    async def test_channel_referral_carries_pointers_without_target_body(self) -> None:
        _, client = await self.invoke(
            [
                "channel",
                "refer",
                self.WINDOW,
                self.TASK,
                "Review this exact task thread.",
                "--target-task-id",
                self.CLAIM,
                "--idempotency-key",
                "channel-referral-test-0001",
            ]
        )
        self.assertEqual(
            client.calls[0],
            {
                "method": "POST",
                "path": f"/v1/channels/{self.WINDOW}/messages",
                "body": {
                    "type": "REFERRAL",
                    "body": "Review this exact task thread.",
                    "payload": {
                        "target_thread_id": self.TASK,
                        "target_task_id": self.CLAIM,
                    },
                },
                "idempotency_key": "channel-referral-test-0001",
            },
        )

    async def test_channel_post_rejects_sender_payload_fields_locally(self) -> None:
        with self.assertRaises(CliError) as caught:
            await self.invoke(
                [
                    "channel",
                    "post",
                    self.WINDOW,
                    "Status only.",
                    "--payload",
                    '{"approval":true}',
                ]
            )
        self.assertEqual(caught.exception.code, "channel_payload_forbidden")

    async def test_session_end_uses_bound_session_and_retry_key(self) -> None:
        _, client = await self.invoke(
            [
                "session",
                "end",
                self.SESSION_A,
                "--reason",
                "interactive task ended",
                "--idempotency-key",
                "session-end-test-0001",
            ]
        )
        self.assertEqual(
            client.calls,
            [
                {
                    "method": "POST",
                    "path": f"/v1/sessions/{self.SESSION_A}/end",
                    "body": {"reason": "interactive task ended"},
                    "idempotency_key": "session-end-test-0001",
                    "session_id": self.SESSION_A,
                }
            ],
        )

    async def test_create_sends_hash_only_and_exact_contract_fields(self) -> None:
        _, client = await self.invoke(
            [
                "window",
                "create",
                "--task-id",
                self.TASK,
                "--session-id",
                self.SESSION_A,
                "--duration-seconds",
                "600",
                "--tool-class",
                "Shell,filesystem",
                "--tool-class",
                "shell",
                "--direct-user-prompt-sha256",
                self.PROMPT_HASH.upper(),
                "--reason",
                "joint implementation",
                "--idempotency-key",
                "window-create-test-0001",
            ]
        )
        call = client.calls[0]
        self.assertEqual(call["path"], "/v1/collaboration-windows")
        self.assertEqual(call["session_id"], self.SESSION_A)
        self.assertEqual(call["idempotency_key"], "window-create-test-0001")
        self.assertEqual(
            call["body"],
            {
                "task_id": self.TASK,
                "session_id": self.SESSION_A,
                "duration_seconds": 600,
                "tool_classes": ["shell", "filesystem"],
                "direct_user_prompt_sha256": self.PROMPT_HASH,
                "reason": "joint implementation",
            },
        )
        self.assertNotIn("prompt", call["body"])

    async def test_attest_sends_both_hashes_and_session_header(self) -> None:
        _, client = await self.invoke(
            [
                "window",
                "attest",
                self.WINDOW,
                "--session-id",
                self.SESSION_B,
                "--authorization-sha256",
                self.AUTH_HASH,
                "--direct-user-prompt-sha256",
                self.PROMPT_HASH,
                "--idempotency-key",
                "window-attest-test-0001",
            ]
        )
        self.assertEqual(
            client.calls[0],
            {
                "method": "POST",
                "path": f"/v1/collaboration-windows/{self.WINDOW}/attest",
                "body": {
                    "session_id": self.SESSION_B,
                    "authorization_sha256": self.AUTH_HASH,
                    "direct_user_prompt_sha256": self.PROMPT_HASH,
                },
                "idempotency_key": "window-attest-test-0001",
                "session_id": self.SESSION_B,
            },
        )

    async def test_get_and_list_are_read_only_and_identity_scoped(self) -> None:
        _, get_client = await self.invoke(["window", "get", self.WINDOW])
        self.assertEqual(
            get_client.calls[0],
            {
                "method": "GET",
                "path": f"/v1/collaboration-windows/{self.WINDOW}",
            },
        )
        _, list_client = await self.invoke(
            [
                "window",
                "list",
                "--task-id",
                self.TASK,
                "--effective-state",
                "active",
            ]
        )
        self.assertEqual(
            list_client.calls[0],
            {
                "method": "GET",
                "path": "/v1/collaboration-windows",
                "query": {"task_id": self.TASK, "effective_state": "active"},
            },
        )

    async def test_preflight_supports_claim_fence_resources_and_mutation(self) -> None:
        _, client = await self.invoke(
            [
                "window",
                "preflight",
                self.WINDOW,
                "--session-id",
                self.SESSION_A,
                "--tool-class",
                "Shell",
                "--operation-sha256",
                self.OP_HASH,
                "--mutation",
                "--claim-set-id",
                self.CLAIM,
                "--fencing-token",
                "42",
                "--resource",
                "file:C:/Work/Project",
                "--mode",
                "write",
                "--idempotency-key",
                "window-preflight-test-0001",
            ]
        )
        self.assertEqual(
            client.calls[0],
            {
                "method": "POST",
                "path": f"/v1/collaboration-windows/{self.WINDOW}/preflight",
                "body": {
                    "session_id": self.SESSION_A,
                    "tool_class": "shell",
                    "operation_sha256": self.OP_HASH,
                    "mutation": True,
                    "claim_set_id": self.CLAIM,
                    "fencing_token": 42,
                    "resources": [
                        {
                            "kind": "file",
                            "key": "C:/Work/Project",
                            "mode": "write",
                        }
                    ],
                },
                "idempotency_key": "window-preflight-test-0001",
                "session_id": self.SESSION_A,
            },
        )

    async def test_preflight_keeps_claim_inputs_optional_but_paired(self) -> None:
        _, client = await self.invoke(
            [
                "window",
                "preflight",
                self.WINDOW,
                "--session-id",
                self.SESSION_A,
                "--tool-class",
                "browser",
                "--operation-sha256",
                self.OP_HASH,
            ]
        )
        body = client.calls[0]["body"]
        self.assertFalse(body["mutation"])
        self.assertIsNone(body["claim_set_id"])
        self.assertIsNone(body["fencing_token"])
        self.assertEqual(body["resources"], [])

        args = build_parser().parse_args(
            [
                "window",
                "preflight",
                self.WINDOW,
                "--session-id",
                self.SESSION_A,
                "--tool-class",
                "shell",
                "--operation-sha256",
                self.OP_HASH,
                "--claim-set-id",
                self.CLAIM,
            ]
        )
        with self.assertRaises(CliError) as caught:
            await args.handler(args)
        self.assertEqual(caught.exception.code, "incomplete_claim_fence")

        mutation_args = build_parser().parse_args(
            [
                "window",
                "preflight",
                self.WINDOW,
                "--session-id",
                self.SESSION_A,
                "--tool-class",
                "shell",
                "--operation-sha256",
                self.OP_HASH,
                "--mutation",
            ]
        )
        with self.assertRaises(CliError) as mutation_error:
            await mutation_args.handler(mutation_args)
        self.assertEqual(mutation_error.exception.code, "mutation_claim_required")

    async def test_participant_revoke_binds_session(self) -> None:
        _, client = await self.invoke(
            [
                "window",
                "revoke",
                self.WINDOW,
                "--session-id",
                self.SESSION_A,
                "--reason",
                "user stopped collaboration",
                "--idempotency-key",
                "window-revoke-test-0001",
            ]
        )
        self.assertEqual(client.calls[0]["session_id"], self.SESSION_A)
        self.assertEqual(client.calls[0]["admin"], False)
        self.assertEqual(
            client.calls[0]["body"],
            {
                "session_id": self.SESSION_A,
                "reason": "user stopped collaboration",
            },
        )

    async def test_admin_revoke_fails_without_admin_secret(self) -> None:
        args = build_parser().parse_args(
            [
                "window",
                "revoke",
                self.WINDOW,
                "--admin",
                "--reason",
                "operator revocation",
            ]
        )
        with patch.dict(os.environ, {"COORD_ADMIN_TOKEN": ""}, clear=False):
            with self.assertRaises(CliError) as caught:
                await args.handler(args)
        self.assertEqual(caught.exception.code, "missing_admin_token")


class LegacyImportTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.ledger = self.root / "codex.md"
        self.ledger.write_text(
            "# Ledger\n\n"
            "## MSG-20260801T010000Z-0001\n\n"
            "From: codex\nTo: claude\nType: PLAN\nThread: build\n\n"
            "First body.\n\n"
            "## MSG-20260801T010001Z-0002\n\n"
            "From: codex\nTo: claude\nType: STATUS\n\nSecond body.\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_parse_is_read_only_and_preserves_provenance(self) -> None:
        before = hashlib.sha256(self.ledger.read_bytes()).hexdigest()
        records = parse_legacy_ledger(self.ledger)
        after = hashlib.sha256(self.ledger.read_bytes()).hexdigest()
        self.assertEqual(before, after)
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["headers"]["from"], "codex")
        self.assertEqual(records[1]["body"], "Second body.")

    def test_source_cannot_escape_communication_root(self) -> None:
        with tempfile.NamedTemporaryFile(suffix=".md") as outside:
            with self.assertRaises(CliError) as caught:
                _safe_legacy_source(self.root, outside.name)
        self.assertEqual(caught.exception.code, "path_traversal")


if __name__ == "__main__":
    unittest.main()
