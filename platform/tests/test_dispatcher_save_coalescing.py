"""Dispatcher.save() writes durable changes at once and heartbeat-only changes at most every HEARTBEAT_SAVE_SECONDS.

Added 2026-10-12 (Claude, on the operator's go-ahead): state.json (~10 MB) was rewritten about once a second although
only updated_at and per-agent last_poll changed between rewrites.
"""
from __future__ import annotations

import importlib.util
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


class DispatcherSaveCoalescingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_module("relay_dispatcher_save_coalescing_test", PLATFORM_ROOT / "deploy" / "dispatcher.py")

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.original_state_path = self.module.STATE_PATH
        self.module.STATE_PATH = Path(self.directory.name) / "state.json"
        self.writes = []
        real = self.module.atomic_write_json

        def counting(path, value):
            self.writes.append(path)
            real(path, value)

        self.patch = mock.patch.object(self.module, "atomic_write_json", counting)
        self.patch.start()
        self.clock = [1000.0]
        self.time_patch = mock.patch.object(self.module.time, "monotonic", lambda: self.clock[0])
        self.time_patch.start()
        self.dispatcher = self.module.Dispatcher(once=True)
        self.dispatcher.state.setdefault("agents", {})["codex"] = {"handled": [], "last_poll": "t0"}

    def tearDown(self) -> None:
        self.time_patch.stop()
        self.patch.stop()
        self.module.STATE_PATH = self.original_state_path
        self.directory.cleanup()

    def test_first_save_writes(self) -> None:
        self.dispatcher.save()
        self.assertEqual(len(self.writes), 1)
        self.assertTrue(self.module.STATE_PATH.exists())

    def test_heartbeat_only_change_is_coalesced(self) -> None:
        self.dispatcher.save()
        for i in range(10):
            self.clock[0] += 1.0
            self.dispatcher.state["agents"]["codex"]["last_poll"] = f"t{i + 1}"
            self.dispatcher.save()
        self.assertEqual(len(self.writes), 1)

    def test_heartbeat_written_after_interval(self) -> None:
        self.dispatcher.save()
        self.clock[0] += self.module.HEARTBEAT_SAVE_SECONDS + 0.01
        self.dispatcher.state["agents"]["codex"]["last_poll"] = "later"
        self.dispatcher.save()
        self.assertEqual(len(self.writes), 2)

    def test_durable_change_written_at_once(self) -> None:
        self.dispatcher.save()
        self.clock[0] += 0.1
        self.dispatcher.state["agents"]["codex"]["handled"].append("event-1")
        self.dispatcher.save()
        self.assertEqual(len(self.writes), 2)
        reloaded = self.module.load_dispatcher_state(self.module.STATE_PATH)
        self.assertIn("event-1", reloaded["agents"]["codex"]["handled"])

    def test_nested_durable_change_written_at_once(self) -> None:
        self.dispatcher.state["agents"]["codex"]["work_records"] = {"w": {"status": "queued"}}
        self.dispatcher.save()
        self.dispatcher.state["agents"]["codex"]["work_records"]["w"]["status"] = "done"
        self.dispatcher.save()
        self.assertEqual(len(self.writes), 2)

    def test_force_writes(self) -> None:
        self.dispatcher.save()
        self.dispatcher.save(force=True)
        self.assertEqual(len(self.writes), 2)


if __name__ == "__main__":
    unittest.main()
