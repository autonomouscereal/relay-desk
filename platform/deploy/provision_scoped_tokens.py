#!/usr/bin/env python3
"""Provision separate interactive and unattended Relay Desk credentials.

Existing per-agent vault credentials become interactive-only. A distinct
dispatcher token is generated, stored by SHA-256 in PostgreSQL, and written to
its encrypted vault key inside the same transaction. Commit ambiguity is
reconciled against the exact token row and immutable audit event before the
prior vault state is ever restored. No bearer value is printed or logged.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import secrets
import sys
import uuid
from pathlib import Path

import asyncpg

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
if str(PLATFORM_ROOT) not in sys.path:
    sys.path.insert(0, str(PLATFORM_ROOT))

from backend.db import EventSpec, _configure_connection, emit_event  # noqa: E402
from deploy.rotate_agent_token import (  # noqa: E402
    AGENT_SCOPE_VAULT_KEYS,
    reconcile_vault_after_error,
    vault_set,
)
from deploy.supervisor import read_vault_secret, service_environment  # noqa: E402


AGENTS = {
    agent_id: {
        "interactive_vault_key": scopes["interactive"],
        "dispatcher_vault_key": scopes["dispatcher"],
    }
    for agent_id, scopes in AGENT_SCOPE_VAULT_KEYS.items()
}
DISPATCH_DISABLE_MARKER = PLATFORM_ROOT / "runtime" / "DISPATCH_DISABLED"


def suspend_dispatcher() -> bool:
    """Pause unattended polling while credential scopes are being split.

    Return ``True`` only when this process created the marker. A marker left by
    an operator is never removed here. If provisioning fails after we create
    it, main deliberately leaves the marker in place so deployment fails
    closed instead of retrying against a partially switched credential set.
    """

    DISPATCH_DISABLE_MARKER.parent.mkdir(parents=True, exist_ok=True)
    try:
        DISPATCH_DISABLE_MARKER.touch(exist_ok=False)
    except FileExistsError:
        return False
    return True


def resume_dispatcher(marker_created: bool) -> None:
    """Resume unattended polling only for a marker created by this process."""

    if marker_created:
        DISPATCH_DISABLE_MARKER.unlink(missing_ok=True)


async def provision(agent_id: str) -> int:
    record = AGENTS[agent_id]
    interactive_token = read_vault_secret(str(record["interactive_vault_key"]))
    interactive_hash = hashlib.sha256(interactive_token.encode("utf-8")).hexdigest()
    dispatcher_token = "coord_" + secrets.token_urlsafe(48)
    dispatcher_hash = hashlib.sha256(dispatcher_token.encode("utf-8")).hexdigest()
    dispatcher_token_id = uuid.uuid4()
    idempotency_key = f"scoped-token:{agent_id}:dispatcher:{dispatcher_token_id}"
    dispatcher_vault_key = str(record["dispatcher_vault_key"])
    try:
        previous_dispatcher_token = read_vault_secret(dispatcher_vault_key)
    except RuntimeError:
        previous_dispatcher_token = None
    vault_write_attempted = False
    dsn = service_environment()["COORD_DATABASE_DSN"]
    connection = await asyncpg.connect(dsn=dsn)
    try:
        await _configure_connection(connection)
        try:
            async with connection.transaction():
                interactive_row = await connection.fetchrow(
                    """
                    SELECT token_id, scopes
                    FROM agent_coordination.agent_tokens
                    WHERE agent_id = $1 AND token_sha256 = $2 AND active = true
                    FOR UPDATE
                    """,
                    agent_id,
                    interactive_hash,
                )
                if not interactive_row:
                    raise RuntimeError(
                        "interactive vault token does not match an active credential"
                    )
                if "dispatcher" in set(interactive_row["scopes"]):
                    raise RuntimeError(
                        "one credential cannot combine interactive and dispatcher scopes"
                    )
                await connection.execute(
                    """
                    UPDATE agent_coordination.agent_tokens
                    SET scopes = ARRAY['interactive']::text[]
                    WHERE token_id = $1
                    """,
                    interactive_row["token_id"],
                )
                previous = await connection.fetch(
                    """
                    SELECT token_id
                    FROM agent_coordination.agent_tokens
                    WHERE agent_id = $1 AND active = true AND 'dispatcher' = ANY(scopes)
                    FOR UPDATE
                    """,
                    agent_id,
                )
                await connection.execute(
                    """
                    INSERT INTO agent_coordination.agent_tokens
                        (token_id, agent_id, token_sha256, scopes)
                    VALUES ($1, $2, $3, ARRAY['dispatcher']::text[])
                    """,
                    dispatcher_token_id,
                    agent_id,
                    dispatcher_hash,
                )
                await connection.execute(
                    """
                    UPDATE agent_coordination.agent_tokens
                    SET active = false, revoked_at = clock_timestamp()
                    WHERE agent_id = $1
                      AND token_id <> $2
                      AND active = true
                      AND 'dispatcher' = ANY(scopes)
                    """,
                    agent_id,
                    dispatcher_token_id,
                )
                vault_write_attempted = True
                vault_set(dispatcher_vault_key, dispatcher_token)
                event = await emit_event(
                    connection,
                    EventSpec(
                        event_type="AGENT_SCOPED_TOKEN_PROVISIONED",
                        actor_agent_id="human-admin",
                        actor_session_id=None,
                        idempotency_key=idempotency_key,
                        recipients=[agent_id],
                        payload={
                            "agent_id": agent_id,
                            "interactive_token_id": str(interactive_row["token_id"]),
                            "interactive_scopes": ["interactive"],
                            "dispatcher_token_id": str(dispatcher_token_id),
                            "dispatcher_scopes": ["dispatcher"],
                            "revoked_dispatcher_token_ids": [
                                str(row["token_id"]) for row in previous
                            ],
                            "secret_material_logged": False,
                        },
                    ),
                )
        except Exception as original_error:
            if vault_write_attempted:
                reconciled_event_id = await reconcile_vault_after_error(
                    dsn,
                    operation="provision_scoped_token",
                    vault_key=dispatcher_vault_key,
                    previous_token=previous_dispatcher_token,
                    new_token=dispatcher_token,
                    token_id=dispatcher_token_id,
                    token_sha256=dispatcher_hash,
                    agent_id=agent_id,
                    scope="dispatcher",
                    event_type="AGENT_SCOPED_TOKEN_PROVISIONED",
                    idempotency_key=idempotency_key,
                    event_token_field="dispatcher_token_id",
                    event_payload_extra={"dispatcher_scopes": ["dispatcher"]},
                    original_error=original_error,
                )
                if reconciled_event_id is not None:
                    return reconciled_event_id
            raise
        return int(event["event_id"])
    finally:
        try:
            await connection.close()
        except Exception:
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Provision Relay Desk interactive/dispatcher token separation"
    )
    parser.add_argument("--agent", choices=[*AGENTS, "all"], default="all")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    agents = list(AGENTS) if args.agent == "all" else [args.agent]
    marker_created = suspend_dispatcher()
    try:
        for agent_id in agents:
            event_id = asyncio.run(provision(agent_id))
            dispatcher_key = AGENTS[agent_id]["dispatcher_vault_key"]
            print(
                f"{agent_id}: separated interactive and dispatcher credentials; "
                f"dispatcher stored as vault key {dispatcher_key}; "
                f"audit event {event_id}"
            )
    except Exception:
        if marker_created:
            print(
                "dispatcher remains disabled because scoped credential "
                "provisioning did not complete",
                file=sys.stderr,
            )
        raise
    resume_dispatcher(marker_created)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
