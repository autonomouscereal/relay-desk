from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from cli.common import CliError, canonical_json_bytes
from cli.fallback_spool import (
    build_envelope,
    fallback_status,
    list_quarantine,
    publish_envelope,
    quarantine_record,
    read_envelope,
    safe_child,
)


class FallbackSpoolTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def envelope(self, **changes):
        values = {
            "sender": "codex",
            "recipients": ["claude"],
            "kind": "PLAN",
            "body": "Split the work without overlapping paths.",
            "thread_id": "build-1",
            "event_uuid": "offline-message-1",
            "idempotency_key": "fallback-offline-message-1",
        }
        values.update(changes)
        return build_envelope(**values)

    def test_publish_is_immutable_and_identical_retry_is_idempotent(self) -> None:
        envelope = self.envelope()
        path, created = publish_envelope(self.root, envelope)
        self.assertTrue(created)
        self.assertTrue(path.exists())

        same_path, created_again = publish_envelope(self.root, envelope)
        self.assertEqual(path, same_path)
        self.assertFalse(created_again)
        self.assertEqual(read_envelope(path, root=self.root), envelope)

        collision = self.envelope(body="different content")
        with self.assertRaises(CliError) as caught:
            publish_envelope(self.root, collision)
        self.assertEqual(caught.exception.code, "immutable_collision")
        self.assertEqual(read_envelope(path, root=self.root), envelope)

    def test_hash_tamper_is_detected(self) -> None:
        envelope = self.envelope()
        path, _ = publish_envelope(self.root, envelope)
        value = json.loads(path.read_text(encoding="utf-8"))
        value["payload"]["body"] = "tampered"
        path.write_bytes(canonical_json_bytes(value) + b"\n")

        with self.assertRaises(CliError) as caught:
            read_envelope(path, root=self.root)
        self.assertEqual(caught.exception.code, "hash_mismatch")

    def test_authoritative_kinds_and_artifacts_fail_closed(self) -> None:
        for kind in ("CLAIM_REQUESTED", "APPROVAL_REQUESTED", "VERIFIED", "COMPLETE"):
            with self.subTest(kind=kind):
                with self.assertRaises(CliError) as caught:
                    self.envelope(kind=kind)
                self.assertEqual(caught.exception.code, "fallback_kind_forbidden")

        envelope = self.envelope()
        envelope["artifacts"] = ["artifact-1"]
        with self.assertRaises(CliError) as caught:
            publish_envelope(self.root, envelope)
        self.assertIn(
            caught.exception.code, {"fallback_artifact_forbidden", "hash_mismatch"}
        )

    def test_sender_and_path_traversal_are_rejected(self) -> None:
        with self.assertRaises(CliError):
            self.envelope(sender="../peer")
        with self.assertRaises(CliError):
            safe_child(self.root, "spool", "..", "outside")

    def test_status_reads_sender_outboxes_without_creating_inbox_copies(self) -> None:
        path, _ = publish_envelope(self.root, self.envelope())
        result = fallback_status(self.root, recipient="claude")
        data = result["data"]
        self.assertEqual(data["addressed"], 1)
        self.assertEqual(data["invalid"], 0)
        self.assertEqual(
            data["messages"][0]["body"], "Split the work without overlapping paths."
        )
        self.assertFalse(data["messages"][0]["authoritative"])
        self.assertFalse((self.root / "inbox").exists())
        self.assertTrue(path.exists())

    def test_quarantine_record_preserves_source(self) -> None:
        path, _ = publish_envelope(self.root, self.envelope())
        original = path.read_bytes()
        record = quarantine_record(
            self.root,
            owner="codex",
            envelope_path=path,
            reason_code="manual_review",
            reason="Review before replay",
        )
        self.assertTrue(record.exists())
        self.assertEqual(path.read_bytes(), original)
        records = list_quarantine(self.root, "codex")
        self.assertEqual(len(records), 1)
        self.assertTrue(records[0]["source_preserved"])

        # Re-recording the same condition is idempotent and still cannot touch
        # the sender's immutable source.
        again = quarantine_record(
            self.root,
            owner="codex",
            envelope_path=path,
            reason_code="manual_review",
            reason="Review before replay",
        )
        self.assertEqual(record, again)
        self.assertEqual(path.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
