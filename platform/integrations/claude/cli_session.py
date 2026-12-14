#!/usr/bin/env python3
"""Reusable interactive CLI session for Claude's Relay Desk commands.

Barrier B4 fix (2026-08-11): every CLI invocation used to `session start` a
brand-new relay session, flooding the session table and stranding claims on
one-shot sessions (release requires the owning session to be heartbeat-fresh).
This helper caches ONE session per calendar day in local state, proves it live
with a heartbeat, and only creates a replacement on a definitive rejection.

Usage (in shell recipes):
    export COORD_SESSION_ID=$(python integrations/claude/cli_session.py)

Prints the session id on stdout; exits 1 with a note on stderr when the
service or credential is unavailable.
"""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from relay_client import (  # noqa: E402
    AGENT_ID,
    CLIENT_VERSION,
    STATE_DIR,
    UUID_RE,
    RelayClient,
    RelayError,
    atomic_write_json,
    data_of,
    utc_now,
)

CACHE_PATH = STATE_DIR / "cli-session.json"


def _load_cached() -> str:
    try:
        value = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        cached = value.get("session_id") if isinstance(value, dict) else None
        return cached if isinstance(cached, str) and UUID_RE.fullmatch(cached) else ""
    except (OSError, json.JSONDecodeError, UnicodeError):
        return ""


def _store(session_id: str) -> None:
    atomic_write_json(
        CACHE_PATH, {"session_id": session_id, "updated_at": utc_now(), "agent": AGENT_ID}
    )


def main() -> int:
    client = RelayClient()
    if not client.online:
        print("no relay credential available", file=sys.stderr)
        return 1
    cached = _load_cached()
    if cached:
        try:
            client.request(
                "POST",
                f"/v1/sessions/{cached}/heartbeat",
                {},
                idempotency_key=f"claude-cli-hb:{cached}:{uuid.uuid4()}",
                session_id=cached,
            )
            _store(cached)
            print(cached)
            return 0
        except RelayError as exc:
            if exc.status not in {401, 404, 409}:
                # Ambiguous failure (timeout, 5xx): do not mint a duplicate.
                print(f"relay unavailable: {exc.code or exc}", file=sys.stderr)
                return 1
    try:
        response = client.request(
            "POST",
            f"/v1/agents/{AGENT_ID}/sessions",
            {
                "client_version": CLIENT_VERSION,
                "metadata": {"harness": "claude_code", "gateway": "claude_cli_session"},
            },
            idempotency_key=f"claude-cli-session:{uuid.uuid4()}",
        )
    except RelayError as exc:
        print(f"session creation failed: {exc.code or exc}", file=sys.stderr)
        return 1
    data = data_of(response)
    session = data.get("session") if isinstance(data, dict) else None
    session_id = str(session.get("session_id", "")) if isinstance(session, dict) else ""
    if not UUID_RE.fullmatch(session_id):
        print("session creation returned no session id", file=sys.stderr)
        return 1
    _store(session_id)
    print(session_id)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
