from __future__ import annotations

import importlib.util
import json
import tempfile
import time
import unittest
from collections import deque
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


class DispatcherReliabilityTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_module(
            "relay_dispatcher_reliability_test",
            PLATFORM_ROOT / "deploy" / "dispatcher.py",
        )

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.original_state_path = self.module.STATE_PATH
        self.original_disable_marker = self.module.DISABLE_MARKER
        self.module.STATE_PATH = Path(self.directory.name) / "state.json"
        self.module.DISABLE_MARKER = Path(self.directory.name) / "DISPATCH_DISABLED"

    def tearDown(self) -> None:
        self.module.STATE_PATH = self.original_state_path
        self.module.DISABLE_MARKER = self.original_disable_marker
        self.directory.cleanup()

    @staticmethod
    def manifest() -> dict[str, object]:
        return {
            "agent_id": "codex",
            "message_types": ["question", "message"],
            "event_types": ["TASK_PROPOSED"],
        }

    @staticmethod
    def agent_state() -> dict[str, object]:
        return {
            "message_cursor": 0,
            "event_cursor": 0,
            "handled": [],
            "attempts": {},
            "work_records": {},
        }

    @staticmethod
    def event_work(event_id: int, thread_id: str) -> dict[str, object]:
        event_uuid = f"00000000-0000-4000-8000-{event_id:012d}"
        return {
            "source_kind": "event",
            "event_id": event_id,
            "event_uuid": event_uuid,
            "dispatch_id": event_uuid,
            "message_id": None,
            "sender": "claude",
            "thread_id": thread_id,
            "task_id": None,
            "message_type": "task_proposed",
            "body": "Durable Relay Desk notification: TASK_PROPOSED.",
            "reply_to": None,
            "requires_ack": False,
            "recipients": ["codex"],
            "payload": {},
        }

    @staticmethod
    def message_work(
        event_id: int,
        thread_id: str,
        *,
        sender: str = "codex",
        message_type: str = "plan",
    ) -> dict[str, object]:
        message_id = f"10000000-0000-4000-8000-{event_id:012d}"
        return {
            "source_kind": "message",
            "event_id": event_id,
            "event_uuid": f"20000000-0000-4000-8000-{event_id:012d}",
            "dispatch_id": message_id,
            "message_id": message_id,
            "sender": sender,
            "thread_id": thread_id,
            "task_id": None,
            "message_type": message_type,
            "body": "Coordinate this work",
            "reply_to": None,
            "requires_ack": False,
            "payload": {},
        }

    def attach(
        self,
        dispatcher,
        state: dict[str, object] | None = None,
    ) -> dict[str, object]:
        agent_state = self.agent_state() if state is None else state
        dispatcher.state = {"agents": {"codex": agent_state}}
        return agent_state

    async def test_explicit_receipt_request_never_invokes_model(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        work = self.message_work(910, "11111111-1111-4111-8111-111111111111", sender="claude", message_type="question")
        work["requires_ack"] = True
        work["payload"] = {"relay_delivery": {"version": 1, "mode": "receipt_only"}}
        key = f"message:{work['message_id']}"
        with (
            mock.patch.object(dispatcher, "ack", new=mock.AsyncMock()) as ack,
            mock.patch.object(dispatcher, "run_runner", new=mock.AsyncMock(side_effect=AssertionError("model must not run"))) as runner,
            mock.patch.object(dispatcher, "_publish_frozen_record", new=mock.AsyncMock(return_value=True)),
        ):
            self.assertTrue(await dispatcher.dispatch_one(None, self.manifest(), work, key, state, state["attempts"]))
        ack.assert_awaited_once()
        runner.assert_not_awaited()
        record = state["work_records"][key]
        self.assertTrue(record["acked"])
        self.assertEqual(record["runner_attempts"], 0)
        payload = record["frozen_request"]["payload"]
        self.assertEqual(payload["reply_to"], work["message_id"])
        self.assertEqual(payload["payload"]["response_kind"], "receipt_only")
        self.assertEqual(payload["payload"]["actor_mode"], "unattended_dispatcher")
        self.assertEqual(payload["payload"]["task_acceptance"], "none")
        self.assertFalse(payload["requires_ack"])

    async def test_receipt_only_status_survives_intake_restart_and_lost_reply(self) -> None:
        """STATUS outside the model allowlist still has typed receipt semantics."""
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        work = self.message_work(919, "11111111-1111-4111-8111-111111111111", sender="claude", message_type="status")
        item = {"message_id": work["message_id"], "event_uuid": work["event_uuid"], "event_id": 919,
                "thread_id": work["thread_id"], "sender_agent_id": "claude", "type": "STATUS",
                "body": "Durable update for the offline peer", "requires_ack": True,
                "payload": {"relay_delivery": {"version": 1, "mode": "receipt_only"}}}
        handled = deque(maxlen=self.module.MAX_HANDLED)
        with mock.patch.object(dispatcher, "request", new=mock.AsyncMock(return_value={"data": {"messages": [item]}})):
            await dispatcher.process_messages(None, self.manifest(), state, handled, set(), state["attempts"])
        key = "message:" + work["message_id"]
        self.assertNotEqual(state["work_records"][key].get("mode"), "ack_only")
        reloaded = self.module.Dispatcher()
        rs = reloaded.state["agents"]["codex"]
        runner = mock.AsyncMock(side_effect=AssertionError("receipt must not consume quota"))
        first = mock.AsyncMock(side_effect=TimeoutError("receipt POST response lost"))
        ack = mock.AsyncMock()
        with mock.patch.object(reloaded, "ack", new=ack), mock.patch.object(reloaded, "run_runner", new=runner), mock.patch.object(reloaded, "request", new=first):
            self.assertFalse(await reloaded.dispatch_one(None, self.manifest(), rs["work_records"][key]["work"], key, rs, rs["attempts"]))
        ack.assert_awaited_once()
        runner.assert_not_awaited()
        original_payload = first.await_args.args[4]
        self.assertEqual(original_payload["reply_to"], item["message_id"])
        self.assertEqual(original_payload["thread_id"], item["thread_id"])
        self.assertEqual(original_payload["payload"]["response_kind"], "receipt_only")
        self.assertEqual(original_payload["payload"]["task_acceptance"], "none")
        again = self.module.Dispatcher()
        gs = again.state["agents"]["codex"]
        record = gs["work_records"][key]
        record["next_attempt_at"] = 0.0
        final = mock.AsyncMock(return_value={"data": {"message": {"message_id": "55555555-5555-4555-8555-555555555555"}}})
        with mock.patch.object(again, "ack", new=ack), mock.patch.object(again, "run_runner", new=runner), mock.patch.object(again, "request", new=final):
            self.assertTrue(await again.dispatch_one(None, self.manifest(), record["work"], key, gs, gs["attempts"]))
        self.assertEqual(final.await_args.args[4], original_payload)
        self.assertEqual(final.await_args.kwargs["idempotency_key"], first.await_args.kwargs["idempotency_key"])
        self.assertEqual(record["phase"], "published")
        self.assertEqual(record["runner_attempts"], 0)
        ack.assert_awaited_once()
        runner.assert_not_awaited()

    async def test_receipt_mode_does_not_bypass_loop_provenance_or_enable_model(self) -> None:
        for payload, persisted_outbound in (
            ({"relay_delivery": {"version": 1, "mode": "receipt_only", "extra": "not exact"}}, False),
            ({"relay_delivery": {"version": 1, "mode": "receipt_only"}}, True),
        ):
            with self.subTest(payload=payload):
                dispatcher = self.module.Dispatcher()
                state = self.attach(dispatcher)
                work = self.message_work(920, "11111111-1111-4111-8111-111111111111", sender="claude", message_type="status")
                if persisted_outbound:
                    sender_state = self.agent_state()
                    sender_state["outbound"] = {work["message_id"]: {"thread_id": work["thread_id"]}}
                    dispatcher.state["agents"]["claude"] = sender_state
                item = {"message_id": work["message_id"], "event_uuid": work["event_uuid"], "event_id": 920,
                        "thread_id": work["thread_id"], "sender_agent_id": "claude", "type": "STATUS",
                        "body": "Still no model request", "requires_ack": True, "payload": payload}
                handled = deque(maxlen=self.module.MAX_HANDLED)
                with mock.patch.object(dispatcher, "request", new=mock.AsyncMock(return_value={"data": {"messages": [item]}})):
                    await dispatcher.process_messages(None, self.manifest(), state, handled, set(), state["attempts"])
                record = state["work_records"]["message:" + work["message_id"]]
                self.assertEqual(record.get("mode"), "ack_only")

    async def test_receipt_ack_precedes_failed_model_without_accepting_work(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        work = self.message_work(911, "11111111-1111-4111-8111-111111111111", sender="claude", message_type="question")
        work["requires_ack"] = True
        key = f"message:{work['message_id']}"
        order = []
        async def ack(*args): order.append("receipt")
        async def runner(*args):
            order.append("model")
            raise self.module.RunnerFailure(1, "a" * 16)
        with mock.patch.object(dispatcher, "ack", new=ack), mock.patch.object(dispatcher, "run_runner", new=runner):
            self.assertFalse(await dispatcher.dispatch_one(None, self.manifest(), work, key, state, state["attempts"]))
        self.assertEqual(order, ["receipt", "model"])
        self.assertTrue(state["work_records"][key]["acked"])
        self.assertEqual(state["work_records"][key]["runner_last_error_code"], "runner_exit_1")
        self.assertEqual(state["work_records"][key]["runner_stderr_sha256"], "a" * 16)

    def test_adapter_failure_is_delivery_diagnostic_not_task_transition(self) -> None:
        payload = self.module.Dispatcher.failure_payload(self.manifest(), self.message_work(912, "11111111-1111-4111-8111-111111111111"))
        self.assertEqual(payload["payload"]["coordination_state"], "ADAPTER_UNAVAILABLE")
        self.assertEqual(payload["payload"]["response_kind"], "adapter_failure")
        self.assertNotIn("task_state", payload["payload"])
        self.assertNotIn("Direct user review is required", payload["body"])

    async def test_message_checkpoint_survives_later_event_poll_failure(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        message_id = "11111111-1111-4111-8111-111111111111"
        item = {
            "event_id": 10,
            "message_id": message_id,
            "event_uuid": "22222222-2222-4222-8222-222222222222",
            "sender_agent_id": "claude",
            "thread_id": "33333333-3333-4333-8333-333333333333",
            "type": "question",
            "body": "Plan this safely",
            "requires_ack": False,
            "payload": {},
        }
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        handled_set: set[str] = set()
        attempts: dict[str, object] = state["attempts"]  # type: ignore[assignment]

        with mock.patch.object(
            dispatcher,
            "request",
            new=mock.AsyncMock(return_value={"data": {"messages": [item]}}),
        ):
            await dispatcher.process_messages(
                None, manifest, state, handled, handled_set, attempts
            )

        runner = mock.AsyncMock(
            return_value={"message": "Frozen response", "action": "respond"}
        )
        with (
            mock.patch.object(dispatcher, "ack", new=mock.AsyncMock()),
            mock.patch.object(dispatcher, "run_runner", new=runner),
            mock.patch.object(
                dispatcher, "publish_reply", new=mock.AsyncMock(return_value={})
            ),
        ):
            await dispatcher.process_pending(
                None, manifest, state, handled, handled_set, attempts
            )
        runner.assert_awaited_once()
        self.assertEqual(state["message_cursor"], 10)
        self.assertIn(f"message:{message_id}", state["handled"])

        with mock.patch.object(
            dispatcher,
            "request",
            new=mock.AsyncMock(side_effect=RuntimeError("event poll failed")),
        ):
            with self.assertRaises(RuntimeError):
                await dispatcher.process_events(
                    None, manifest, state, handled, handled_set, attempts
                )

        reloaded = self.module.Dispatcher()
        reloaded_state = reloaded.state["agents"]["codex"]
        rerun = mock.AsyncMock(
            return_value={"message": "must not run", "action": "respond"}
        )
        with (
            mock.patch.object(
                reloaded,
                "request",
                new=mock.AsyncMock(return_value={"data": {"messages": [item]}}),
            ),
            mock.patch.object(reloaded, "run_runner", new=rerun),
        ):
            reloaded_handled = deque(
                reloaded_state["handled"], maxlen=self.module.MAX_HANDLED
            )
            await reloaded.process_messages(
                None,
                manifest,
                reloaded_state,
                reloaded_handled,
                set(reloaded_handled),
                reloaded_state["attempts"],
            )
        rerun.assert_not_awaited()

    async def test_ambiguous_post_retry_replays_exact_frozen_request(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        work = self.event_work(20, "44444444-4444-4444-8444-444444444444")
        key = f"event:{work['dispatch_id']}"
        runner = mock.AsyncMock(
            return_value={
                "message": "Stable model result",
                "action": "respond",
                "requests": ["one"],
            }
        )
        first_request = mock.AsyncMock(side_effect=TimeoutError("response lost"))
        with (
            mock.patch.object(dispatcher, "run_runner", new=runner),
            mock.patch.object(dispatcher, "request", new=first_request),
        ):
            completed = await dispatcher.dispatch_one(
                None, manifest, work, key, state, state["attempts"]
            )
        self.assertFalse(completed)
        runner.assert_awaited_once()
        first_call = first_request.await_args
        first_payload = json.dumps(
            first_call.args[4], sort_keys=True, separators=(",", ":")
        )
        first_key = first_call.kwargs["idempotency_key"]

        reloaded = self.module.Dispatcher()
        reloaded_state = reloaded.state["agents"]["codex"]
        record = reloaded_state["work_records"][key]
        record["next_attempt_at"] = 0.0
        second_request = mock.AsyncMock(
            return_value={
                "data": {
                    "message": {
                        "message_id": "55555555-5555-4555-8555-555555555555"
                    }
                }
            }
        )
        forbidden_rerun = mock.AsyncMock(side_effect=AssertionError("model reran"))
        with (
            mock.patch.object(reloaded, "run_runner", new=forbidden_rerun),
            mock.patch.object(reloaded, "request", new=second_request),
        ):
            completed = await reloaded.dispatch_one(
                None,
                manifest,
                record["work"],
                key,
                reloaded_state,
                reloaded_state["attempts"],
            )
        self.assertTrue(completed)
        forbidden_rerun.assert_not_awaited()
        second_call = second_request.await_args
        second_payload = json.dumps(
            second_call.args[4], sort_keys=True, separators=(",", ":")
        )
        self.assertEqual(second_payload, first_payload)
        self.assertEqual(second_call.kwargs["idempotency_key"], first_key)
        self.assertEqual(record["phase"], "published")
        self.assertEqual(record["publish_attempts"], 2)

    async def test_recipient_suppresses_commit_while_sender_response_is_lost(
        self,
    ) -> None:
        dispatcher = self.module.Dispatcher()
        sender_state = self.agent_state()
        recipient_state = self.agent_state()
        dispatcher.state = {
            "agents": {"claude": sender_state, "codex": recipient_state}
        }
        thread_id = "45454545-4545-4545-8545-454545454545"
        source = self.message_work(70, thread_id)
        source_key = f"message:{source['dispatch_id']}"
        sender_manifest = {
            "agent_id": "claude",
            "message_types": ["plan"],
            "event_types": [],
        }
        recipient_manifest = self.manifest()
        started = self.module.asyncio.Event()
        release = self.module.asyncio.Event()

        async def committed_but_lost(*_args, **_kwargs):
            started.set()
            await release.wait()
            raise TimeoutError("response lost after commit")

        runner = mock.AsyncMock(
            return_value={"message": "Durably generated reply", "action": "respond"}
        )
        with (
            mock.patch.object(dispatcher, "ack", new=mock.AsyncMock()),
            mock.patch.object(dispatcher, "run_runner", new=runner),
            mock.patch.object(
                dispatcher, "publish_reply", side_effect=committed_but_lost
            ),
        ):
            sender_task = self.module.asyncio.create_task(
                dispatcher.dispatch_one(
                    None,
                    sender_manifest,
                    source,
                    source_key,
                    sender_state,
                    sender_state["attempts"],
                )
            )
            await self.module.asyncio.wait_for(started.wait(), timeout=1)
            record = sender_state["work_records"][source_key]
            frozen_payload = record["frozen_request"]["payload"]
            committed_id = "56565656-5656-4565-8565-565656565656"
            item = {
                "event_id": 71,
                "message_id": committed_id,
                "sender_agent_id": "claude",
                "thread_id": frozen_payload["thread_id"],
                "type": frozen_payload["type"],
                "body": frozen_payload["body"],
                "reply_to": frozen_payload["reply_to"],
                "requires_ack": frozen_payload["requires_ack"],
                "payload": frozen_payload["payload"],
            }
            handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
            handled_set: set[str] = set()
            try:
                with mock.patch.object(
                    dispatcher,
                    "request",
                    new=mock.AsyncMock(
                        return_value={"data": {"messages": [item]}}
                    ),
                ):
                    await dispatcher.process_messages(
                        None,
                        recipient_manifest,
                        recipient_state,
                        handled,
                        handled_set,
                        recipient_state["attempts"],
                    )
            finally:
                release.set()
            self.assertTrue(await sender_task)

        runner.assert_awaited_once()
        self.assertIn(f"message:{committed_id}", handled)
        self.assertNotIn(
            f"message:{committed_id}", recipient_state["work_records"]
        )
        self.assertEqual(record["phase"], "published_observed")
        self.assertEqual(record["observed_message_id"], committed_id)
        self.assertIn(committed_id, sender_state["outbound"])

    async def test_loop_suppressed_ack_failure_is_durably_retried(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        thread_id = "67676767-6767-4767-8767-676767676767"
        outbound_id = "78787878-7878-4787-8787-787878787878"
        message_id = "89898989-8989-4989-8989-898989898989"
        dispatcher.remember_outbound(state, outbound_id, "a" * 64, thread_id)
        item = {
            "event_id": 80,
            "message_id": message_id,
            "sender_agent_id": "claude",
            "thread_id": thread_id,
            "type": "message",
            "body": "Generated reply requiring receipt",
            "reply_to": outbound_id,
            "requires_ack": True,
            "payload": {},
        }
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        handled_set: set[str] = set()
        with mock.patch.object(
            dispatcher,
            "request",
            new=mock.AsyncMock(return_value={"data": {"messages": [item]}}),
        ):
            await dispatcher.process_messages(
                None,
                self.manifest(),
                state,
                handled,
                handled_set,
                state["attempts"],
            )
        key = f"message:{message_id}"
        self.assertNotIn(key, handled)
        self.assertEqual(state["work_records"][key]["phase"], "ack_pending")
        self.assertEqual(state["message_cursor"], 80)

        with mock.patch.object(
            dispatcher,
            "ack",
            new=mock.AsyncMock(side_effect=TimeoutError("ack response lost")),
        ):
            await dispatcher.process_pending(
                None,
                self.manifest(),
                state,
                handled,
                handled_set,
                state["attempts"],
            )
        record = state["work_records"][key]
        self.assertNotIn(key, handled)
        self.assertEqual(record["phase"], "ack_pending")
        self.assertEqual(record["ack_attempts"], 1)
        self.assertGreater(record["next_attempt_at"], time.time())

        record["next_attempt_at"] = 0.0
        runner = mock.AsyncMock()
        with (
            mock.patch.object(dispatcher, "ack", new=mock.AsyncMock()) as ack,
            mock.patch.object(dispatcher, "run_runner", new=runner),
        ):
            await dispatcher.process_pending(
                None,
                self.manifest(),
                state,
                handled,
                handled_set,
                state["attempts"],
            )
        ack.assert_awaited_once()
        runner.assert_not_awaited()
        self.assertIn(key, handled)
        self.assertEqual(record["phase"], "suppressed")

    async def test_local_loop_suppression_requires_persisted_thread_match(
        self,
    ) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        persisted_thread = "11111111-aaaa-4111-8111-111111111111"
        inbound_thread = "22222222-bbbb-4222-8222-222222222222"
        outbound_id = "33333333-cccc-4333-8333-333333333333"
        message_id = "44444444-dddd-4444-8444-444444444444"
        dispatcher.remember_outbound(
            state, outbound_id, "c" * 64, persisted_thread
        )
        item = {
            "event_id": 82,
            "message_id": message_id,
            "sender_agent_id": "claude",
            "thread_id": inbound_thread,
            "type": "message",
            "body": "A legitimate turn in a different thread",
            "reply_to": outbound_id,
            "requires_ack": False,
            "payload": {},
        }
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        handled_set: set[str] = set()
        with mock.patch.object(
            dispatcher,
            "request",
            new=mock.AsyncMock(return_value={"data": {"messages": [item]}}),
        ):
            await dispatcher.process_messages(
                None,
                self.manifest(),
                state,
                handled,
                handled_set,
                state["attempts"],
            )
        key = f"message:{message_id}"
        self.assertNotIn(key, handled)
        self.assertIn(key, state["work_records"])
        self.assertEqual(state["work_records"][key]["phase"], "queued")

    async def test_unsupported_ack_required_message_queues_ack_only_work(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        message_id = "90909090-9090-4090-8090-909090909090"
        item = {
            "event_id": 81,
            "message_id": message_id,
            "sender_agent_id": "claude",
            "thread_id": "abababab-abab-4bab-8bab-abababababab",
            "type": "status",
            "body": "Needs receipt but no model turn",
            "requires_ack": True,
            "payload": {},
        }
        manifest = {
            "agent_id": "codex",
            "message_types": ["question"],
            "event_types": [],
        }
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        handled_set: set[str] = set()
        with mock.patch.object(
            dispatcher,
            "request",
            new=mock.AsyncMock(return_value={"data": {"messages": [item]}}),
        ):
            await dispatcher.process_messages(
                None,
                manifest,
                state,
                handled,
                handled_set,
                state["attempts"],
            )
        key = f"message:{message_id}"
        self.assertNotIn(key, handled)
        self.assertEqual(state["work_records"][key]["mode"], "ack_only")
        self.assertEqual(
            state["work_records"][key]["suppression_reason"],
            "unsupported_message_type",
        )

    async def test_idempotency_conflict_is_quarantined_without_failure_notice(
        self,
    ) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        work = self.event_work(21, "66666666-6666-4666-8666-666666666666")
        key = f"event:{work['dispatch_id']}"
        record = dispatcher.ensure_work_record(state, key, work)
        dispatcher.freeze_request(
            record,
            manifest,
            work,
            kind="reply",
            payload=dispatcher.reply_payload(
                manifest, work, {"message": "Already committed", "action": "respond"}
            ),
            idempotency_key=dispatcher.reply_idempotency_key("codex", work),
        )
        dispatcher.save()
        notice = mock.AsyncMock()
        with (
            mock.patch.object(
                dispatcher,
                "publish_reply",
                new=mock.AsyncMock(
                    side_effect=self.module.RelayHttpError(
                        409, "IDEMPOTENCY_CONFLICT"
                    )
                ),
            ),
            mock.patch.object(dispatcher, "publish_failure_notice", new=notice),
        ):
            completed = await dispatcher.dispatch_one(
                None, manifest, work, key, state, state["attempts"]
            )
        self.assertTrue(completed)
        notice.assert_not_awaited()
        self.assertEqual(record["phase"], "conflict_quarantined")
        self.assertEqual(
            state["failures"][key]["status"], "idempotency_conflict_quarantined"
        )
        self.assertEqual(state["publication_holds"][key]["status"], "pending")

    async def test_runner_backoff_survives_restart_and_prevents_hot_retry(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        work = self.event_work(22, "77777777-7777-4777-8777-777777777777")
        key = f"event:{work['dispatch_id']}"
        with mock.patch.object(
            dispatcher,
            "run_runner",
            new=mock.AsyncMock(side_effect=RuntimeError("runner unavailable")),
        ):
            self.assertFalse(
                await dispatcher.dispatch_one(
                    None, manifest, work, key, state, state["attempts"]
                )
            )
        deadline = state["work_records"][key]["next_attempt_at"]
        self.assertGreater(deadline, time.time())

        reloaded = self.module.Dispatcher()
        reloaded_state = reloaded.state["agents"]["codex"]
        retry_runner = mock.AsyncMock()
        with mock.patch.object(reloaded, "run_runner", new=retry_runner):
            self.assertFalse(
                await reloaded.dispatch_one(
                    None,
                    manifest,
                    reloaded_state["work_records"][key]["work"],
                    key,
                    reloaded_state,
                    reloaded_state["attempts"],
                )
            )
        retry_runner.assert_not_awaited()
        self.assertEqual(
            reloaded_state["work_records"][key]["last_error_class"], "runner"
        )

    async def test_failed_thread_does_not_block_another_thread(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        first = self.event_work(30, "88888888-8888-4888-8888-888888888888")
        second = self.event_work(31, "99999999-9999-4999-8999-999999999999")
        first_key = f"event:{first['dispatch_id']}"
        second_key = f"event:{second['dispatch_id']}"
        dispatcher.ensure_work_record(state, first_key, first)
        dispatcher.ensure_work_record(state, second_key, second)
        dispatcher.save()
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)

        async def run(_manifest, work):
            if work["event_id"] == 30:
                raise RuntimeError("thread A failed")
            return {"message": "thread B succeeded", "action": "respond"}

        publish = mock.AsyncMock(return_value={})
        with (
            mock.patch.object(dispatcher, "run_runner", side_effect=run) as runner,
            mock.patch.object(dispatcher, "publish_reply", new=publish),
        ):
            await dispatcher.process_pending(
                None,
                manifest,
                state,
                handled,
                set(),
                state["attempts"],
            )
        self.assertEqual(runner.await_count, 2)
        self.assertNotIn(first_key, handled)
        self.assertIn(second_key, handled)
        self.assertEqual(state["work_records"][first_key]["phase"], "queued")
        self.assertEqual(state["work_records"][second_key]["phase"], "published")

    async def test_cross_agent_loop_suppression_uses_persisted_message_id_only(
        self,
    ) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.agent_state()
        known_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        spoof_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        thread_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
        sender_state: dict[str, object] = {}
        dispatcher.remember_outbound(sender_state, known_id, "b" * 64, thread_id)
        dispatcher.state = {
            "agents": {
                "codex": state,
                "claude": sender_state,
            }
        }
        items = [
            {
                "event_id": 40,
                "message_id": known_id,
                "sender_agent_id": "claude",
                "thread_id": thread_id,
                "type": "message",
                "body": "locally known generated reply",
                "payload": {},
            },
            {
                "event_id": 41,
                "message_id": spoof_id,
                "sender_agent_id": "claude",
                "thread_id": thread_id,
                "type": "message",
                "body": "untrusted flag only",
                "payload": {"dispatch_generated": True, "dispatch_depth": 99},
            },
        ]
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        with mock.patch.object(
            dispatcher,
            "request",
            new=mock.AsyncMock(return_value={"data": {"messages": items}}),
        ):
            await dispatcher.process_messages(
                None,
                self.manifest(),
                state,
                handled,
                set(),
                state["attempts"],
            )
        self.assertIn(f"message:{known_id}", handled)
        self.assertNotIn(f"message:{known_id}", state["work_records"])
        self.assertIn(f"message:{spoof_id}", state["work_records"])
        self.assertEqual(state["message_cursor"], 41)

    async def test_thread_capacity_defers_without_fake_poison_notice(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        thread_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
        work = self.event_work(50, thread_id)
        key = f"event:{work['dispatch_id']}"
        dispatcher.ensure_work_record(state, key, work)
        state["thread_dispatches"] = {thread_id: [time.time()]}
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        runner = mock.AsyncMock()
        notice = mock.AsyncMock()
        with (
            mock.patch.object(self.module, "MAX_THREAD_REPLIES", 1),
            mock.patch.object(dispatcher, "run_runner", new=runner),
            mock.patch.object(dispatcher, "publish_failure_notice", new=notice),
        ):
            await dispatcher.process_pending(
                None,
                manifest,
                state,
                handled,
                set(),
                state["attempts"],
            )
        runner.assert_not_awaited()
        notice.assert_not_awaited()
        record = state["work_records"][key]
        self.assertEqual(record["phase"], "queued")
        self.assertEqual(record["runner_attempts"], 0)
        self.assertEqual(record["last_error_class"], "rate_limited")
        self.assertGreater(record["next_attempt_at"], time.time())

    async def test_tampered_frozen_request_is_quarantined(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        work = self.event_work(60, "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee")
        key = f"event:{work['dispatch_id']}"
        record = dispatcher.ensure_work_record(state, key, work)
        frozen = dispatcher.freeze_request(
            record,
            manifest,
            work,
            kind="reply",
            payload=dispatcher.reply_payload(
                manifest, work, {"message": "original", "action": "respond"}
            ),
            idempotency_key=dispatcher.reply_idempotency_key("codex", work),
        )
        frozen["payload"]["body"] = "tampered"
        request = mock.AsyncMock()
        with mock.patch.object(dispatcher, "request", new=request):
            self.assertTrue(
                await dispatcher.dispatch_one(
                    None, manifest, work, key, state, state["attempts"]
                )
            )
        request.assert_not_awaited()
        self.assertEqual(record["phase"], "quarantined")
        self.assertEqual(record["last_error_code"], "frozen_request_mismatch")

    async def test_legacy_attempt_without_frozen_payload_is_not_regenerated(
        self,
    ) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        work = self.event_work(61, "ffffffff-ffff-4fff-8fff-ffffffffffff")
        key = f"event:{work['dispatch_id']}"
        state["attempts"][key] = 1
        record = dispatcher.ensure_work_record(state, key, work)
        runner = mock.AsyncMock()
        with mock.patch.object(dispatcher, "run_runner", new=runner):
            self.assertTrue(
                await dispatcher.dispatch_one(
                    None, manifest, work, key, state, state["attempts"]
                )
            )
        runner.assert_not_awaited()
        self.assertEqual(record["phase"], "quarantined")
        self.assertEqual(record["last_error_class"], "legacy_ambiguous")

    async def test_hung_runner_does_not_block_another_thread(self) -> None:
        dispatcher = self.module.Dispatcher()
        dispatcher.runner_slots = self.module.asyncio.Semaphore(2)
        state = self.attach(dispatcher)
        manifest = self.manifest()
        first = self.event_work(90, "11112222-3333-4444-8555-666677778888")
        second = self.event_work(91, "99990000-aaaa-4bbb-8ccc-ddddeeeeffff")
        for work in (first, second):
            dispatcher.ensure_work_record(
                state, f"event:{work['dispatch_id']}", work
            )
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        handled_set: set[str] = set()
        started: set[int] = set()
        both_started = self.module.asyncio.Event()
        release = self.module.asyncio.Event()

        async def gated_runner(_manifest, work):
            started.add(work["event_id"])
            if len(started) == 2:
                both_started.set()
            await release.wait()
            return {"message": f"completed {work['event_id']}", "action": "respond"}

        with (
            mock.patch.object(self.module, "MAX_AGENT_WORKERS", 2),
            mock.patch.object(
                dispatcher,
                "run_runner",
                new=mock.AsyncMock(side_effect=gated_runner),
            ),
            mock.patch.object(
                dispatcher, "publish_reply", new=mock.AsyncMock(return_value={})
            ),
        ):
            task = self.module.asyncio.create_task(
                dispatcher.process_pending(
                    None,
                    manifest,
                    state,
                    handled,
                    handled_set,
                    state["attempts"],
                )
            )
            try:
                await self.module.asyncio.wait_for(both_started.wait(), timeout=1)
            finally:
                release.set()
            await task
        self.assertEqual(started, {90, 91})
        self.assertIn(f"event:{first['dispatch_id']}", handled)
        self.assertIn(f"event:{second['dispatch_id']}", handled)

    async def test_run_polls_agent_manifests_concurrently(self) -> None:
        dispatcher = self.module.Dispatcher(once=True)
        dispatcher.agent_slots = self.module.asyncio.Semaphore(2)
        manifests = [{"agent_id": "codex"}, {"agent_id": "claude"}]
        started: set[str] = set()
        both_started = self.module.asyncio.Event()
        release = self.module.asyncio.Event()

        async def gated_agent(_session, manifest):
            started.add(manifest["agent_id"])
            if len(started) == 2:
                both_started.set()
            await release.wait()

        with (
            mock.patch.object(self.module, "load_manifests", return_value=manifests),
            mock.patch.object(dispatcher, "process_agent", side_effect=gated_agent),
        ):
            task = self.module.asyncio.create_task(dispatcher.run())
            try:
                await self.module.asyncio.wait_for(both_started.wait(), timeout=1)
            finally:
                release.set()
            await task
        self.assertEqual(started, {"codex", "claude"})

    async def test_force_initialize_preserves_journal_and_provenance(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        state.update(
            {
                "message_cursor": 4,
                "event_cursor": 5,
                "handled": ["message:old"],
                "attempts": {"message:retry": 1},
                "work_records": {
                    "message:frozen": {
                        "phase": "reply_frozen",
                        "frozen_request": {"sha256": "local-proof"},
                    }
                },
                "outbound": {"server-id": {"thread_id": "thread-id"}},
                "publication_holds": {
                    "message:conflict": {"status": "pending"}
                },
                "failures": {"message:old": {"status": "quarantined"}},
            }
        )
        preserved = json.loads(json.dumps(state))
        with (
            mock.patch.object(
                self.module,
                "load_manifests",
                return_value=[{"agent_id": "codex"}],
            ),
            mock.patch.object(
                dispatcher,
                "request",
                new=mock.AsyncMock(
                    return_value={"data": {"newest_event_id": 999}}
                ),
            ),
        ):
            await dispatcher.initialize_at_current(force=True)
        self.assertEqual(state["message_cursor"], 999)
        self.assertEqual(state["cursor"], 999)
        self.assertEqual(state["event_cursor"], 999)
        for key in (
            "handled",
            "attempts",
            "work_records",
            "outbound",
            "publication_holds",
            "failures",
        ):
            self.assertEqual(state[key], preserved[key])

    async def test_existing_corrupt_state_fails_closed(self) -> None:
        self.module.STATE_PATH.write_text("{broken", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "invalid JSON"):
            self.module.Dispatcher()

    async def test_durable_state_corruption_matrix_fails_closed(self) -> None:
        dispatcher = self.module.Dispatcher()
        state = self.attach(dispatcher)
        manifest = self.manifest()
        work = self.event_work(120, "12121212-3434-4567-8899-121212121212")
        key = f"event:{work['dispatch_id']}"
        record = dispatcher.ensure_work_record(state, key, work)
        frozen = dispatcher.freeze_request(
            record,
            manifest,
            work,
            kind="reply",
            payload=dispatcher.reply_payload(
                manifest, work, {"message": "valid frozen body", "action": "respond"}
            ),
            idempotency_key=dispatcher.reply_idempotency_key("codex", work),
        )
        state.update(
            {
                "cursor": 1,
                "message_cursor": 2,
                "event_cursor": 3,
                "handled": ["message:handled"],
                "attempts": {},
                "poll_retries": {
                    "message": {"attempts": 1, "next_attempt_at": 2.0}
                },
            }
        )
        correlation = dispatcher.correlation_for("codex", work)
        outbound_id = "56565656-5656-4565-8565-565656565656"
        dispatcher.remember_outbound(
            state, outbound_id, correlation, str(work["thread_id"])
        )
        state["publication_holds"] = {
            key: {
                "status": "pending",
                "sender": "codex",
                "recipient": work["sender"],
                "thread_id": work["thread_id"],
                "source_kind": work["source_kind"],
                "source_message_id": work["message_id"],
                "source_event_uuid": work["event_uuid"],
                "expected_type": frozen["payload"]["type"],
                "correlation": correlation,
                "idempotency_key": frozen["idempotency_key"],
                "request_sha256": frozen["sha256"],
                "created_at": self.module.utc_now(),
            }
        }
        dispatcher.record_failure(
            state,
            key,
            work,
            "idempotency_conflict_quarantined",
            1,
        )
        baseline = json.loads(json.dumps(dispatcher.state))
        self.module.STATE_PATH.write_text(json.dumps(baseline), encoding="utf-8")
        self.module.Dispatcher()

        cases: list[tuple[str, dict[str, object]]] = []

        def corrupted(name, mutate) -> None:
            candidate = json.loads(json.dumps(baseline))
            mutate(candidate)
            cases.append((name, candidate))

        corrupted("agents-null", lambda value: value.__setitem__("agents", None))
        corrupted(
            "agent-not-dict",
            lambda value: value["agents"].__setitem__("codex", []),
        )
        for field, bad in (
            ("cursor", True),
            ("message_cursor", -1),
            ("event_cursor", "3"),
            ("handled", {}),
            ("handled", [1]),
        ):
            corrupted(
                f"{field}-{type(bad).__name__}",
                lambda value, field=field, bad=bad: value["agents"][
                    "codex"
                ].__setitem__(field, bad),
            )
        for field in self.module.DURABLE_AGENT_DICT_FIELDS:
            corrupted(
                f"{field}-not-dict",
                lambda value, field=field: value["agents"]["codex"].__setitem__(
                    field, []
                ),
            )
        corrupted(
            "attempt-count-bool",
            lambda value: value["agents"]["codex"]["attempts"].__setitem__(
                "message:bad", True
            ),
        )
        corrupted(
            "poll-retry-deadline-negative",
            lambda value: value["agents"]["codex"]["poll_retries"][
                "message"
            ].__setitem__("next_attempt_at", -1),
        )
        corrupted(
            "work-key-empty",
            lambda value: value["agents"]["codex"]["work_records"].__setitem__(
                "", value["agents"]["codex"]["work_records"].pop(key)
            ),
        )
        corrupted(
            "work-record-not-dict",
            lambda value: value["agents"]["codex"]["work_records"].__setitem__(
                key, []
            ),
        )
        corrupted(
            "work-payload-not-dict",
            lambda value: value["agents"]["codex"]["work_records"][
                key
            ].__setitem__("work", []),
        )
        corrupted(
            "work-phase-unknown",
            lambda value: value["agents"]["codex"]["work_records"][
                key
            ].__setitem__("phase", "invented"),
        )
        corrupted(
            "work-counter-bool",
            lambda value: value["agents"]["codex"]["work_records"][
                key
            ].__setitem__("publish_attempts", True),
        )
        corrupted(
            "work-counter-negative",
            lambda value: value["agents"]["codex"]["work_records"][
                key
            ].__setitem__("runner_attempts", -1),
        )
        corrupted(
            "frozen-phase-request-missing",
            lambda value: value["agents"]["codex"]["work_records"][key].pop(
                "frozen_request"
            ),
        )
        corrupted(
            "frozen-hash-mismatch",
            lambda value: value["agents"]["codex"]["work_records"][key][
                "frozen_request"
            ].__setitem__("sha256", "0" * 64),
        )
        corrupted(
            "frozen-provenance-agent-mismatch",
            lambda value: value["agents"]["codex"]["work_records"][key][
                "frozen_request"
            ]["provenance"].__setitem__("agent_id", "claude"),
        )
        corrupted(
            "thread-history-entry-bool",
            lambda value: value["agents"]["codex"]["thread_dispatches"].__setitem__(
                work["thread_id"], [True]
            ),
        )
        corrupted(
            "outbound-empty-record",
            lambda value: value["agents"]["codex"]["outbound"].__setitem__(
                outbound_id, {}
            ),
        )
        corrupted(
            "outbound-empty-thread",
            lambda value: value["agents"]["codex"]["outbound"][
                outbound_id
            ].__setitem__("thread_id", ""),
        )
        corrupted(
            "outbound-invalid-created-at",
            lambda value: value["agents"]["codex"]["outbound"][
                outbound_id
            ].__setitem__("created_at", "not-a-timestamp"),
        )
        corrupted(
            "outbound-orphan-correlation",
            lambda value: value["agents"]["codex"]["outbound"][
                outbound_id
            ].__setitem__("correlation", "f" * 64),
        )
        corrupted(
            "issued-correlation-empty-record",
            lambda value: value["agents"]["codex"][
                "issued_correlations"
            ].__setitem__(correlation, {}),
        )
        corrupted(
            "issued-correlation-thread-mismatch",
            lambda value: value["agents"]["codex"]["issued_correlations"][
                correlation
            ].__setitem__("thread_id", "different-thread"),
        )
        corrupted(
            "issued-correlation-invalid-key",
            lambda value: value["agents"]["codex"][
                "issued_correlations"
            ].__setitem__(
                "not-a-correlation",
                value["agents"]["codex"]["issued_correlations"].pop(
                    correlation
                ),
            ),
        )
        corrupted(
            "publication-hold-empty-record",
            lambda value: value["agents"]["codex"][
                "publication_holds"
            ].__setitem__(key, {}),
        )
        corrupted(
            "publication-hold-wrong-sender",
            lambda value: value["agents"]["codex"]["publication_holds"][
                key
            ].__setitem__("sender", "claude"),
        )
        corrupted(
            "publication-hold-observed-without-evidence",
            lambda value: value["agents"]["codex"]["publication_holds"][
                key
            ].__setitem__("status", "observed"),
        )
        corrupted(
            "publication-hold-invalid-correlation",
            lambda value: value["agents"]["codex"]["publication_holds"][
                key
            ].__setitem__("correlation", "0" * 64),
        )
        corrupted(
            "failure-empty-record",
            lambda value: value["agents"]["codex"]["failures"].__setitem__(
                key, {}
            ),
        )
        corrupted(
            "failure-invalid-status",
            lambda value: value["agents"]["codex"]["failures"][key].__setitem__(
                "status", "invented"
            ),
        )
        corrupted(
            "failure-attempt-count-bool",
            lambda value: value["agents"]["codex"]["failures"][key].__setitem__(
                "attempts", True
            ),
        )
        corrupted(
            "failure-work-key-mismatch",
            lambda value: value["agents"]["codex"]["failures"].__setitem__(
                "event:different",
                value["agents"]["codex"]["failures"].pop(key),
            ),
        )

        for name, candidate in cases:
            with self.subTest(name=name):
                self.module.STATE_PATH.write_text(
                    json.dumps(candidate), encoding="utf-8"
                )
                with self.assertRaises(RuntimeError):
                    self.module.Dispatcher()

    async def test_helpers_do_not_replace_malformed_durable_containers(self) -> None:
        dispatcher = self.module.Dispatcher()
        for field in self.module.DURABLE_AGENT_DICT_FIELDS:
            with self.subTest(field=field):
                malformed: list[object] = []
                state = {field: malformed}
                with self.assertRaises(RuntimeError):
                    dispatcher._durable_dict(state, field)
                self.assertIs(state[field], malformed)

    async def test_worker_failure_cancels_and_awaits_sibling(self) -> None:
        dispatcher = self.module.Dispatcher()
        dispatcher.runner_slots = self.module.asyncio.Semaphore(2)
        state = self.attach(dispatcher)
        manifest = self.manifest()
        first = self.event_work(130, "13131313-1313-4313-8313-131313131313")
        second = self.event_work(131, "14141414-1414-4414-8414-141414141414")
        first_key = f"event:{first['dispatch_id']}"
        second_key = f"event:{second['dispatch_id']}"
        dispatcher.ensure_work_record(state, first_key, first)
        dispatcher.ensure_work_record(state, second_key, second)
        handled: deque[str] = deque(maxlen=self.module.MAX_HANDLED)
        handled_set: set[str] = set()
        sibling_started = self.module.asyncio.Event()
        sibling_cancelled = self.module.asyncio.Event()
        never_release = self.module.asyncio.Event()

        async def dispatch(
            _session,
            _manifest,
            work,
            _work_key,
            _agent_state,
            _attempts,
        ):
            if work["event_id"] == 130:
                await sibling_started.wait()
                return True
            sibling_started.set()
            try:
                await never_release.wait()
            except self.module.asyncio.CancelledError:
                sibling_cancelled.set()
                raise
            raise AssertionError("cancelled sibling continued")

        def checkpoint(_state, current_handled, **_kwargs) -> None:
            if first_key in current_handled:
                raise RuntimeError("durable checkpoint failed")

        with (
            mock.patch.object(self.module, "MAX_AGENT_WORKERS", 2),
            mock.patch.object(dispatcher, "dispatch_one", side_effect=dispatch),
            mock.patch.object(
                dispatcher,
                "checkpoint_agent_async",
                new=mock.AsyncMock(side_effect=checkpoint),
            ),
        ):
            with self.assertRaises(Exception):
                await dispatcher.process_pending(
                    None,
                    manifest,
                    state,
                    handled,
                    handled_set,
                    state["attempts"],
                )
        self.assertTrue(sibling_started.is_set())
        self.assertTrue(sibling_cancelled.is_set())
        self.assertNotIn(second_key, handled)


class DispatcherPerfAndVaultTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_module(
            "relay_dispatcher_perf_vault_test",
            PLATFORM_ROOT / "deploy" / "dispatcher.py",
        )

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.original_state_path = self.module.STATE_PATH
        self.module.STATE_PATH = Path(self.directory.name) / "state.json"

    def tearDown(self) -> None:
        self.module.STATE_PATH = self.original_state_path
        self.directory.cleanup()

    async def test_token_cache_ttl_and_401_invalidation(self) -> None:
        dispatcher = self.module.Dispatcher()
        manifest = {"agent_id": "codex", "token_vault_key": "agent_key"}
        clock = [100.0]
        tokens = iter(("tok-1", "tok-2", "tok-3"))
        read_threads: list[int] = []

        def fake_read(key: str) -> str:
            self.assertEqual(key, "agent_key")
            import threading

            read_threads.append(threading.get_ident())
            return next(tokens)

        class FakeResponse:
            def __init__(self, status: int, payload: dict[str, object]) -> None:
                self.status = status
                self._payload = payload

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def text(self) -> str:
                return json.dumps(self._payload)

        seen_auth: list[str] = []
        statuses = iter((200, 200, 401, 200, 200))

        class FakeSession:
            def request(self, _method, _url, *, headers, **_kwargs):
                seen_auth.append(headers["Authorization"])
                status = next(statuses)
                return FakeResponse(status, {"ok": status < 400, "error": {"code": "unauthorized"}})

        import threading

        loop_thread = threading.get_ident()
        with (
            mock.patch.object(self.module, "TOKEN_CACHE_TTL_SECONDS", 120.0),
            mock.patch.object(self.module.time, "monotonic", side_effect=lambda: clock[0]),
            mock.patch.object(self.module, "read_vault_secret", side_effect=fake_read) as reader,
        ):
            session = FakeSession()
            await dispatcher.request(session, manifest, "GET", "/v1/inbox")
            clock[0] += 60.0
            await dispatcher.request(session, manifest, "GET", "/v1/inbox")
            self.assertEqual(reader.call_count, 1)

            with self.assertRaises(self.module.RelayHttpError) as raised:
                await dispatcher.request(session, manifest, "GET", "/v1/inbox")
            self.assertEqual(raised.exception.status, 401)
            # Immediate invalidation forces a refresh on the very next request.
            await dispatcher.request(session, manifest, "GET", "/v1/inbox")
            self.assertEqual(reader.call_count, 2)

            # Expiry triggers refresh after TTL elapses.
            clock[0] += 121.0
            await dispatcher.request(session, manifest, "GET", "/v1/inbox")
            self.assertEqual(reader.call_count, 3)

        self.assertEqual(
            seen_auth,
            ["Bearer tok-1", "Bearer tok-1", "Bearer tok-1", "Bearer tok-2", "Bearer tok-3"],
        )
        self.assertTrue(all(tid != loop_thread for tid in read_threads))

    async def test_stale_401_does_not_evict_refreshed_token(self) -> None:
        dispatcher = self.module.Dispatcher()
        dispatcher._token_cache["agent_key"] = ("tok-new", 9999.0)
        dispatcher._invalidate_cached_token("agent_key", expected="tok-old")
        self.assertEqual(dispatcher._token_cache["agent_key"][0], "tok-new")
        dispatcher._invalidate_cached_token("agent_key", expected="tok-new")
        self.assertNotIn("agent_key", dispatcher._token_cache)

    async def test_vault_failure_maps_to_vault_error_class(self) -> None:
        dispatcher = self.module.Dispatcher()
        manifest = {"agent_id": "codex", "token_vault_key": "agent_key"}
        with mock.patch.object(self.module, "read_vault_secret", return_value=""):
            with self.assertRaises(self.module.VaultUnavailableError) as missing:
                await dispatcher._get_cached_token("agent_key")
        self.assertEqual(dispatcher._error_details(missing.exception), ("vault", "VaultUnavailableError", True))

        with mock.patch.object(
            self.module, "read_vault_secret", side_effect=TimeoutError("credman timed out")
        ):
            with self.assertRaises(self.module.VaultUnavailableError) as timed_out:
                await dispatcher._get_cached_token(manifest["token_vault_key"])
        self.assertEqual(dispatcher._error_details(timed_out.exception), ("vault", "VaultUnavailableError", True))

    async def test_compact_json_and_save_async_writes_off_loop_with_coalescing(self) -> None:
        import threading

        dispatcher = self.module.Dispatcher()
        dispatcher.state = {"agents": {"codex": {"handled": [], "last_poll": "t0", "work_records": {}}}}
        write_threads: list[int] = []
        real_write = self.module._atomic_write_encoded

        def capture_write(path, encoded):
            write_threads.append(threading.get_ident())
            real_write(path, encoded)

        clock = [500.0]
        loop_thread = threading.get_ident()
        with (
            mock.patch.object(self.module, "_atomic_write_encoded", side_effect=capture_write),
            mock.patch.object(self.module.time, "monotonic", side_effect=lambda: clock[0]),
        ):
            await dispatcher.save_async()
            raw = self.module.STATE_PATH.read_text(encoding="utf-8")
            self.assertNotIn("\n  ", raw)
            self.assertEqual(raw.count("\n"), 1)

            clock[0] += 1.0
            dispatcher.state["agents"]["codex"]["last_poll"] = "t1"
            await dispatcher.save_async()
            self.assertEqual(len(write_threads), 1)

            dispatcher.state["agents"]["codex"]["handled"].append("message:1")
            await dispatcher.save_async()
            self.assertEqual(len(write_threads), 2)
        self.assertTrue(all(tid != loop_thread for tid in write_threads))

    def test_prune_work_records_caps_only_terminal_and_preserves_handled(self) -> None:
        dispatcher = self.module.Dispatcher()
        records: dict[str, dict[str, object]] = {}
        handled = []
        for i in range(15):
            key = f"message:active-{i}"
            records[key] = {"phase": "queued", "created_at": f"2026-01-01T00:00:{i:02d}Z"}
        for i in range(12):
            key = f"message:done-{i:02d}"
            records[key] = {
                "phase": "published",
                "completed_at": f"2026-01-01T01:{i:02d}:00Z",
            }
            handled.append(key)
        agent_state = {"work_records": records, "handled": handled}
        with mock.patch.object(self.module, "MAX_TERMINAL_WORK_RECORDS", 5):
            dispatcher._prune_work_records(agent_state)
        remaining = agent_state["work_records"]
        active_remaining = [k for k in remaining if k.startswith("message:active-")]
        done_remaining = sorted(k for k in remaining if k.startswith("message:done-"))
        self.assertEqual(len(active_remaining), 15)
        self.assertEqual(
            done_remaining,
            [f"message:done-{i:02d}" for i in range(7, 12)],
        )
        self.assertEqual(agent_state["handled"], handled)


if __name__ == "__main__":
    unittest.main()
