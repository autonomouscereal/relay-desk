from __future__ import annotations

import io
import unittest
from contextlib import redirect_stdout

from cli.common import (
    CliError,
    canonical_json_bytes,
    concise,
    emit,
    redact,
    safe_json_tree,
)


class CommonSafetyTests(unittest.TestCase):
    def test_secret_fields_and_values_are_redacted(self) -> None:
        secret = "never-print-this-value"
        value = {
            "token": "server-issued-bearer-value",
            "fencing_token": 42,
            "access_token": secret,
            "message": f"server accidentally echoed {secret}",
        }
        cleaned = redact(value, secret_values=[secret])
        self.assertEqual(cleaned["token"], "[REDACTED]")
        self.assertEqual(cleaned["access_token"], "[REDACTED]")
        self.assertNotIn(secret, cleaned["message"])
        self.assertEqual(cleaned["fencing_token"], 42)

    def test_safe_json_rejects_non_finite_numbers_and_exotic_types(self) -> None:
        with self.assertRaises(CliError):
            safe_json_tree(float("nan"))
        with self.assertRaises(CliError):
            safe_json_tree({"value": object()})

    def test_canonical_json_is_stable(self) -> None:
        self.assertEqual(canonical_json_bytes({"b": 2, "a": 1}), b'{"a":1,"b":2}')

    def test_window_identity_has_concise_human_output(self) -> None:
        window_id = "11111111-1111-1111-1111-111111111111"
        response = {"ok": True, "data": {"window": {"window_id": window_id}}}
        self.assertEqual(concise(response), window_id)

    def test_json_and_human_output_never_echo_bearer_secret(self) -> None:
        secret = "unit-test-bearer-secret"
        response = {
            "ok": True,
            "data": {
                "window": {"window_id": "11111111-1111-1111-1111-111111111111"},
                "diagnostic": f"unexpected {secret}",
            },
        }
        for json_mode in (False, True):
            with self.subTest(json_mode=json_mode):
                stream = io.StringIO()
                with redirect_stdout(stream):
                    emit(response, json_mode=json_mode, secret_values=[secret])
                self.assertNotIn(secret, stream.getvalue())
                self.assertIn("11111111-1111-1111-1111-111111111111", stream.getvalue())


if __name__ == "__main__":
    unittest.main()
