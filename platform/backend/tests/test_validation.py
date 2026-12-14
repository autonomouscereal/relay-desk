from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from backend.errors import ApiError
from backend.validation import (
    canonical_resource,
    content_hash,
    modes_conflict,
    resources_overlap,
    validate_agent_id,
)


class ValidationTests(unittest.TestCase):
    def test_content_hash_is_order_independent_for_objects(self) -> None:
        self.assertEqual(content_hash({"b": 2, "a": 1}), content_hash({"a": 1, "b": 2}))

    def test_agent_ids_are_normalized_and_validated(self) -> None:
        self.assertEqual(validate_agent_id(" Codex.Worker-1 "), "codex.worker-1")
        with self.assertRaises(ApiError):
            validate_agent_id("../unsafe")

    def test_parent_file_claim_overlaps_descendant(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            parent = canonical_resource("file", temporary, "exclusive")
            child = canonical_resource(
                "file", str(Path(temporary) / "a" / "b.txt"), "write"
            )
            self.assertTrue(resources_overlap(parent, child))

    def test_sibling_file_claims_do_not_overlap(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            left = canonical_resource("file", str(Path(temporary) / "left"), "write")
            right = canonical_resource("file", str(Path(temporary) / "right"), "write")
            self.assertFalse(resources_overlap(left, right))

    def test_only_shared_read_modes_coexist(self) -> None:
        self.assertFalse(modes_conflict("read", "shared"))
        self.assertTrue(modes_conflict("write", "read"))
        self.assertTrue(modes_conflict("exclusive", "shared"))

    def test_tcp_resource_is_canonical(self) -> None:
        resource = canonical_resource("tcp", "LOCALHOST:27831", "exclusive")
        self.assertEqual(resource["key"], "tcp:localhost:27831")

    def test_loopback_aliases_share_one_tcp_claim_key(self) -> None:
        aliases = [
            "localhost:27831",
            "127.0.0.1:27831",
            "[::1]:27831",
            "[::ffff:127.0.0.1]:27831",
        ]
        keys = {
            canonical_resource("tcp", alias, "exclusive")["key"]
            for alias in aliases
        }
        self.assertEqual(keys, {"tcp:localhost:27831"})

    def test_windows_extended_path_aliases_are_rejected(self) -> None:
        with self.assertRaises(ApiError):
            canonical_resource("file", r"\\?\C:\work\relay", "exclusive")
        with self.assertRaises(ApiError):
            canonical_resource("git", r"\\?\C:\work\relay#main", "exclusive")

    @unittest.skipUnless(os.name == "nt", "Windows junction behavior")
    def test_windows_junction_aliases_share_one_file_claim_key(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            physical = root / "physical"
            alias = root / "alias"
            physical.mkdir()
            created = subprocess.run(
                ["cmd", "/d", "/c", "mklink", "/J", str(alias), str(physical)],
                capture_output=True,
                text=True,
                check=False,
            )
            if created.returncode != 0:
                self.skipTest(
                    f"junction creation unavailable: {created.stderr.strip()}"
                )
            try:
                physical_resource = canonical_resource(
                    "file", str(physical / "future" / "artifact.txt"), "write"
                )
                alias_resource = canonical_resource(
                    "file", str(alias / "future" / "artifact.txt"), "write"
                )
                self.assertEqual(physical_resource["key"], alias_resource["key"])
                self.assertTrue(resources_overlap(physical_resource, alias_resource))
            finally:
                alias.rmdir()


if __name__ == "__main__":
    unittest.main()
