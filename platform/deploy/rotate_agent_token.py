#!/usr/bin/env python3
"""Rotate one Relay Desk bearer token without exposing it to output.

PostgreSQL and the encrypted vault cannot share one atomic transaction.  The
rotation therefore reconciles the exact new database row and audit event after
any error that follows a vault-write attempt.  It restores the prior vault
state only after proving that the database transaction rolled back.  Only
SHA-256 token hashes are stored in PostgreSQL.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import secrets
import subprocess
import sys
import uuid
from pathlib import Path

import asyncpg

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
if str(PLATFORM_ROOT) not in sys.path:
    sys.path.insert(0, str(PLATFORM_ROOT))

from backend.db import EventSpec, _configure_connection, emit_event  # noqa: E402
from backend.validation import validate_agent_id  # noqa: E402
from deploy.supervisor import (  # noqa: E402
    SERVER_MANAGER_DIR,
    read_vault_secret,
    service_environment,
)


AGENT_SCOPE_VAULT_KEYS = {
    "codex": {
        "interactive": "agent_coordination_codex",
        "dispatcher": "agent_coordination_codex_dispatcher",
    },
    "claude": {
        "interactive": "agent_coordination_claude",
        "dispatcher": "agent_coordination_claude_dispatcher",
    },
}

COMMIT_OUTCOME_AMBIGUOUS = "credential_commit_outcome_ambiguous"
COMPENSATION_FAILED = "credential_compensation_failed"


class CredentialCommitOutcomeAmbiguousError(RuntimeError):
    """The database outcome could not be proven; the staged secret is retained."""

    code = COMMIT_OUTCOME_AMBIGUOUS

    def __init__(
        self,
        operation: str,
        vault_key: str,
        original_error: BaseException,
        reconciliation_error_type: str | None,
    ) -> None:
        self.operation = operation
        self.vault_key = vault_key
        self.original_error_type = type(original_error).__name__
        self.reconciliation_error_type = reconciliation_error_type
        diagnostic = reconciliation_error_type or "inconsistent_database_state"
        super().__init__(
            f"{self.code}: operation={operation}; vault_key={vault_key}; "
            f"original_error_type={self.original_error_type}; "
            f"reconciliation_error_type={diagnostic}; staged credential retained"
        )


class CredentialCompensationError(RuntimeError):
    """A vault reassertion or rollback failed after a transaction error."""

    code = COMPENSATION_FAILED

    def __init__(
        self,
        operation: str,
        vault_key: str,
        original_error: BaseException,
        compensation_error: BaseException,
    ) -> None:
        self.operation = operation
        self.vault_key = vault_key
        self.original_error_type = type(original_error).__name__
        self.compensation_error_type = type(compensation_error).__name__
        super().__init__(
            f"{self.code}: operation={operation}; vault_key={vault_key}; "
            f"original_error_type={self.original_error_type}; "
            f"compensation_error_type={self.compensation_error_type}"
        )


def validate_rotation_target(agent_id: str, scope: str, vault_key: str) -> None:
    """Require the exact operator-approved vault key for an agent and scope."""

    validate_agent_id(agent_id)
    expected = AGENT_SCOPE_VAULT_KEYS.get(agent_id, {}).get(scope)
    if expected is None or not secrets.compare_digest(vault_key, expected):
        raise ValueError(
            "credential_rotation_target_not_allowlisted: "
            "vault key must exactly match the requested agent and scope"
        )


def vault_set(key: str, value: str) -> None:
    credman = Path(SERVER_MANAGER_DIR) / "credman.py"
    result = subprocess.run(
        [sys.executable, str(credman), "set", key, value],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"failed to store rotated vault key: {key}")


def vault_remove(key: str) -> None:
    """Remove a vault key without exposing credential-manager output."""

    credman = Path(SERVER_MANAGER_DIR) / "credman.py"
    result = subprocess.run(
        [sys.executable, str(credman), "rm", key],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"failed to remove rotated vault key: {key}")


async def inspect_commit_outcome(
    dsn: str,
    *,
    token_id: uuid.UUID,
    token_sha256: str,
    agent_id: str,
    scope: str,
    event_type: str,
    idempotency_key: str,
    event_token_field: str,
    event_payload_extra: dict[str, object] | None = None,
) -> tuple[str, int | None, str | None]:
    """Return ``committed``, ``absent``, or ``unknown`` from a fresh connection.

    A committed result requires the exact active token row *and* its immutable
    audit event.  Absence is proven only when neither the token ID nor matching
    event exists.  Any partial/inconsistent state remains unknown.
    """

    connection: asyncpg.Connection | None = None
    try:
        connection = await asyncpg.connect(dsn=dsn)
        await _configure_connection(connection)
        expected_payload: dict[str, object] = {
            "agent_id": agent_id,
            event_token_field: str(token_id),
        }
        if event_payload_extra:
            expected_payload.update(event_payload_extra)
        outcome_row = await connection.fetchrow(
            """
            SELECT
                EXISTS (
                    SELECT 1
                    FROM agent_coordination.agent_tokens
                    WHERE token_id = $1
                ) AS token_exists,
                EXISTS (
                    SELECT 1
                    FROM agent_coordination.agent_tokens
                    WHERE token_id = $1
                      AND agent_id = $2
                      AND token_sha256 = $3
                      AND scopes = ARRAY[$4]::text[]
                      AND active = true
                ) AS exact_token_active,
                (
                    SELECT event_id
                    FROM agent_coordination.events
                    WHERE event_type = $5
                      AND idempotency_key = $6
                      AND actor_agent_id = 'human-admin'
                      AND payload @> $7::jsonb
                    ORDER BY event_id DESC
                    LIMIT 1
                ) AS event_id
            """,
            token_id,
            agent_id,
            token_sha256,
            scope,
            event_type,
            idempotency_key,
            expected_payload,
        )
        event_id = outcome_row["event_id"]
        if bool(outcome_row["exact_token_active"]) and event_id is not None:
            return "committed", int(event_id), None
        if not bool(outcome_row["token_exists"]) and event_id is None:
            return "absent", None, None
        return "unknown", None, None
    except Exception as error:
        return "unknown", None, type(error).__name__
    finally:
        if connection is not None:
            try:
                await connection.close()
            except Exception:
                # Query completion determines the outcome; close errors carry no
                # additional authority and must not reverse that determination.
                pass


async def reconcile_vault_after_error(
    dsn: str,
    *,
    operation: str,
    vault_key: str,
    previous_token: str | None,
    new_token: str,
    token_id: uuid.UUID,
    token_sha256: str,
    agent_id: str,
    scope: str,
    event_type: str,
    idempotency_key: str,
    event_token_field: str,
    event_payload_extra: dict[str, object] | None = None,
    original_error: BaseException,
) -> int | None:
    """Reassert committed state or compensate only a proven rollback."""

    outcome, event_id, reconciliation_error_type = await inspect_commit_outcome(
        dsn,
        token_id=token_id,
        token_sha256=token_sha256,
        agent_id=agent_id,
        scope=scope,
        event_type=event_type,
        idempotency_key=idempotency_key,
        event_token_field=event_token_field,
        event_payload_extra=event_payload_extra,
    )
    if outcome == "committed":
        try:
            vault_set(vault_key, new_token)
        except Exception as compensation_error:
            raise CredentialCompensationError(
                "reassert_committed_credential",
                vault_key,
                original_error,
                compensation_error,
            ) from None
        return event_id
    if outcome == "absent":
        try:
            if previous_token is None:
                vault_remove(vault_key)
            else:
                vault_set(vault_key, previous_token)
        except Exception as compensation_error:
            raise CredentialCompensationError(
                "restore_rolled_back_credential",
                vault_key,
                original_error,
                compensation_error,
            ) from None
        return None
    raise CredentialCommitOutcomeAmbiguousError(
        operation,
        vault_key,
        original_error,
        reconciliation_error_type,
    ) from None


async def rotate(
    agent_id: str,
    vault_key: str,
    reason: str,
    scope: str,
    recover: bool = False,
) -> int:
    validate_rotation_target(agent_id, scope, vault_key)
    environment = service_environment()
    dsn = environment["COORD_DATABASE_DSN"]
    old_token: str | None = None
    old_hash: str | None = None
    try:
        old_token = read_vault_secret(vault_key)
        old_hash = hashlib.sha256(old_token.encode("utf-8")).hexdigest()
    except RuntimeError:
        if not recover:
            raise
    new_token = "coord_" + secrets.token_urlsafe(48)
    new_hash = hashlib.sha256(new_token.encode("utf-8")).hexdigest()
    new_token_id = uuid.uuid4()
    idempotency_key = f"token-rotation:{agent_id}:{scope}:{new_token_id}"
    connection = await asyncpg.connect(dsn=dsn)
    vault_write_attempted = False
    try:
        await _configure_connection(connection)
        try:
            async with connection.transaction():
                scoped_rows = await connection.fetch(
                    """
                    SELECT token_id, token_sha256, scopes
                    FROM agent_coordination.agent_tokens
                    WHERE agent_id = $1
                      AND active = true
                      AND scopes = ARRAY[$2]::text[]
                    ORDER BY created_at
                    FOR UPDATE
                    """,
                    agent_id,
                    scope,
                )
                if not scoped_rows:
                    raise RuntimeError(
                        f"agent has no active {scope} database credential"
                    )
                matching_row = next(
                    (row for row in scoped_rows if row["token_sha256"] == old_hash),
                    None,
                )
                if not recover and matching_row is None:
                    raise RuntimeError(
                        "vault token does not match an active credential for the requested scope"
                    )
                source_row = matching_row or scoped_rows[-1]
                revoked_rows = scoped_rows if recover else [source_row]
                revoked_ids = [row["token_id"] for row in revoked_rows]
                await connection.execute(
                    """
                    INSERT INTO agent_coordination.agent_tokens
                        (token_id, agent_id, token_sha256, scopes)
                    VALUES ($1, $2, $3, ARRAY[$4]::text[])
                    """,
                    new_token_id,
                    agent_id,
                    new_hash,
                    scope,
                )
                await connection.execute(
                    """
                    UPDATE agent_coordination.agent_tokens
                    SET active = false, revoked_at = clock_timestamp()
                    WHERE token_id = ANY($1::uuid[])
                    """,
                    revoked_ids,
                )
                vault_write_attempted = True
                vault_set(vault_key, new_token)
                event = await emit_event(
                    connection,
                    EventSpec(
                        event_type="AGENT_TOKEN_ROTATED",
                        actor_agent_id="human-admin",
                        actor_session_id=None,
                        idempotency_key=idempotency_key,
                        recipients=[agent_id],
                        payload={
                            "agent_id": agent_id,
                            "scope": scope,
                            "revoked_token_ids": [str(value) for value in revoked_ids],
                            "new_token_id": str(new_token_id),
                            "reason": reason,
                            "recovery": recover,
                            "secret_material_logged": False,
                        },
                    ),
                )
        except Exception as original_error:
            if vault_write_attempted:
                reconciled_event_id = await reconcile_vault_after_error(
                    dsn,
                    operation="rotate_agent_token",
                    vault_key=vault_key,
                    previous_token=old_token,
                    new_token=new_token,
                    token_id=new_token_id,
                    token_sha256=new_hash,
                    agent_id=agent_id,
                    scope=scope,
                    event_type="AGENT_TOKEN_ROTATED",
                    idempotency_key=idempotency_key,
                    event_token_field="new_token_id",
                    event_payload_extra={"scope": scope},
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
    parser = argparse.ArgumentParser(description="Rotate a Relay Desk agent token")
    parser.add_argument("agent_id")
    parser.add_argument("--vault-key", required=True)
    parser.add_argument("--scope", required=True, choices=("interactive", "dispatcher"))
    parser.add_argument("--reason", required=True)
    parser.add_argument(
        "--recover",
        action="store_true",
        help="replace all active credentials in the explicit scope when the vault token is unavailable",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    agent_id = validate_agent_id(args.agent_id)
    event_id = asyncio.run(
        rotate(agent_id, args.vault_key, args.reason, args.scope, args.recover)
    )
    print(
        f"{agent_id}: {args.scope} token rotated; stored in vault key {args.vault_key}; "
        f"audit event {event_id}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
