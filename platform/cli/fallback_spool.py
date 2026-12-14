"""Fail-closed filesystem recovery transport for ACP/1.0.

The spool is deliberately not a second database.  Sender files are immutable,
recipient clients read them in place, and successful replay only records local
state; it never deletes or moves an envelope.
"""

from __future__ import annotations

import json
import os
import re
import stat
import uuid
from pathlib import Path
from typing import Any, Iterable, Mapping

try:
    from .common import (
        CliError,
        PROTOCOL_VERSION,
        SCHEMA_VERSION,
        canonical_json_bytes,
        content_hash,
        safe_json_tree,
        utc_now,
        validate_agent_id,
        validate_idempotency_key,
        validate_identifier,
        validate_plain_text,
    )
except ImportError:  # direct execution support
    from common import (
        CliError,
        PROTOCOL_VERSION,
        SCHEMA_VERSION,
        canonical_json_bytes,
        content_hash,
        safe_json_tree,
        utc_now,
        validate_agent_id,
        validate_idempotency_key,
        validate_identifier,
        validate_plain_text,
    )


SAFE_FALLBACK_KINDS = frozenset(
    {
        "MESSAGE",
        "QUESTION",
        "ANSWER",
        "PLAN",
        "STATUS",
        "PING",
        "PONG",
        "TASK_PROPOSED",
        "RECOVERY_REQUESTED",
        "REVIEW_REQUESTED",
    }
)
FORBIDDEN_KIND_MARKERS = (
    "CLAIM_",
    "APPROVAL_",
    "VERIFICATION_",
    "TASK_ACCEPTED",
    "TASK_REJECTED",
    "CLAIMED",
    "IN_PROGRESS",
    "REVIEW_READY",
    "VERIFIED",
    "COMPLETE",
    "CANCELLED",
    "FAILED",
)
MAX_ENVELOPE_BYTES = 2 * 1024 * 1024
_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$")
_WINDOWS_DEVICE_RE = re.compile(
    r"^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\..*)?$", re.IGNORECASE
)


def default_communication_root() -> Path:
    return Path(__file__).resolve().parents[2]


def validate_component(value: str, field: str) -> str:
    validate_identifier(value, field)
    if not _COMPONENT_RE.fullmatch(value) or _WINDOWS_DEVICE_RE.fullmatch(value):
        raise CliError(f"Unsafe {field}", code="unsafe_path_component")
    return value


def secure_root(root: Path | str) -> Path:
    raw = os.path.abspath(os.fspath(Path(root).expanduser()))
    normalized = raw.replace("/", "\\")
    if normalized.startswith(("\\\\.\\", "\\\\?\\GLOBALROOT")):
        raise CliError("Device paths are forbidden", code="unsafe_path")
    return Path(raw).resolve(strict=False)


def safe_child(root: Path | str, *components: str) -> Path:
    base = secure_root(root)
    for index, item in enumerate(components):
        validate_component(item, f"path component {index + 1}")
    candidate = base.joinpath(*components)
    resolved = candidate.resolve(strict=False)
    try:
        common = os.path.commonpath((os.fspath(base), os.fspath(resolved)))
    except ValueError as exc:
        raise CliError("Path escapes the spool root", code="path_traversal") from exc
    if os.path.normcase(common) != os.path.normcase(os.fspath(base)):
        raise CliError("Path escapes the spool root", code="path_traversal")
    return candidate


def _ensure_safe_directory(path: Path, root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    relative = path.relative_to(root)
    current = root
    for part in relative.parts:
        current = current / part
        if current.exists():
            mode = current.lstat().st_mode
            if stat.S_ISLNK(mode):
                resolved = current.resolve(strict=True)
                try:
                    common = os.path.commonpath((os.fspath(root), os.fspath(resolved)))
                except ValueError as exc:
                    raise CliError(
                        "Spool link escapes root", code="path_traversal"
                    ) from exc
                if os.path.normcase(common) != os.path.normcase(os.fspath(root)):
                    raise CliError("Spool link escapes root", code="path_traversal")
            if not current.is_dir():
                raise CliError(f"Expected directory: {current}", code="unsafe_path")
        else:
            current.mkdir()


def _fsync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    descriptor: int | None = None
    try:
        descriptor = os.open(path, os.O_RDONLY)
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _write_all(descriptor: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(descriptor, view)
        if written <= 0:
            raise OSError("Short write while publishing recovery envelope")
        view = view[written:]


def immutable_publish(directory: Path, filename: str, data: bytes) -> tuple[Path, bool]:
    """Publish bytes atomically without replacing an existing immutable ID.

    Windows ``os.rename`` is an atomic no-replace operation. POSIX rename may
    replace, so the fallback uses an atomic hard-link publication there.
    """
    if len(data) > MAX_ENVELOPE_BYTES:
        raise CliError("Recovery envelope exceeds size limit", code="size_limit")
    validate_component(filename, "filename")
    if not filename.endswith(".json"):
        raise CliError("Recovery filename must end in .json", code="unsafe_filename")
    final = directory / filename
    temp = directory / f"{filename}.{uuid.uuid4().hex}.tmp"
    descriptor: int | None = None
    try:
        descriptor = os.open(
            temp,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
        _write_all(descriptor, data)
        os.fsync(descriptor)
        os.close(descriptor)
        descriptor = None
        if os.name == "nt":
            os.rename(temp, final)
        else:
            os.link(temp, final)
            os.unlink(temp)
        _fsync_directory(directory)
        return final, True
    except FileExistsError:
        try:
            existing = final.read_bytes()
        except OSError as exc:
            raise CliError(
                f"Envelope ID already exists and could not be compared: {filename}",
                code="immutable_collision",
            ) from exc
        if existing == data:
            return final, False
        raise CliError(
            f"Envelope ID already exists with different content: {filename}",
            code="immutable_collision",
            details={"filename": filename},
        )
    finally:
        if descriptor is not None:
            os.close(descriptor)
        try:
            if temp.exists():
                temp.unlink()
        except OSError:
            pass


def atomic_state_write(path: Path, value: Mapping[str, Any], root: Path) -> None:
    """Replace sender-owned mutable state; never use this for spool envelopes."""
    _ensure_safe_directory(path.parent, root)
    data = canonical_json_bytes(value) + b"\n"
    temp = path.parent / f"{path.name}.{uuid.uuid4().hex}.tmp"
    descriptor: int | None = None
    try:
        descriptor = os.open(
            temp,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
        _write_all(descriptor, data)
        os.fsync(descriptor)
        os.close(descriptor)
        descriptor = None
        os.replace(temp, path)
        _fsync_directory(path.parent)
    finally:
        if descriptor is not None:
            os.close(descriptor)
        try:
            if temp.exists():
                temp.unlink()
        except OSError:
            pass


def build_envelope(
    *,
    sender: str,
    recipients: Iterable[str],
    kind: str,
    body: str,
    thread_id: str,
    session_id: str | None = None,
    task_id: str | None = None,
    reply_to: str | None = None,
    correlation_id: str | None = None,
    ack_required: bool = False,
    priority: str = "normal",
    payload: Mapping[str, Any] | None = None,
    event_uuid: str | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    sender = validate_agent_id(sender, "sender")
    recipient_list: list[str] = []
    for recipient in recipients:
        recipient = validate_agent_id(recipient, "recipient")
        if recipient not in recipient_list:
            recipient_list.append(recipient)
    if not recipient_list:
        raise CliError("At least one recipient is required", code="missing_recipient")
    normalized_kind = kind.strip().upper()
    if normalized_kind not in SAFE_FALLBACK_KINDS or any(
        marker in normalized_kind for marker in FORBIDDEN_KIND_MARKERS
    ):
        raise CliError(
            f"{normalized_kind or kind} is not permitted in recovery mode",
            code="fallback_kind_forbidden",
            details={"allowed": sorted(SAFE_FALLBACK_KINDS)},
        )
    validate_plain_text(body, "body", maximum=1_000_000)
    validate_identifier(thread_id, "thread_id")
    if session_id:
        validate_identifier(session_id, "session_id")
    if task_id:
        validate_identifier(task_id, "task_id")
    if reply_to:
        validate_identifier(reply_to, "reply_to")
    if correlation_id:
        validate_identifier(correlation_id, "correlation_id")
    if priority not in {"low", "normal", "high", "urgent"}:
        raise CliError("Invalid priority", code="invalid_priority")
    extra = safe_json_tree(dict(payload or {}))
    if not isinstance(extra, dict):
        raise CliError("payload must be a JSON object", code="invalid_type")
    identifier = event_uuid or str(uuid.uuid4())
    validate_component(identifier, "event_uuid")
    idem = idempotency_key or f"fallback-{identifier}"
    validate_idempotency_key(idem)
    logical: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "protocol_version": PROTOCOL_VERSION,
        "event_uuid": identifier,
        "idempotency_key": idem,
        "actor_agent_id": sender,
        "actor_session_id": session_id,
        "thread_id": thread_id,
        "task_id": task_id,
        "kind": normalized_kind,
        "causation_id": reply_to,
        "correlation_id": correlation_id or identifier,
        "recipients": recipient_list,
        "ack_required": bool(ack_required),
        "expected_version": None,
        "payload": {"body": body, "priority": priority, "extra": extra},
        "artifacts": [],
        "client_created_at": utc_now(),
    }
    logical["content_sha256"] = content_hash(logical)
    return logical


def validate_envelope(
    value: Any, *, expected_sender: str | None = None
) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise CliError("Envelope must be a JSON object", code="invalid_envelope")
    safe_json_tree(value)
    required = {
        "schema_version",
        "protocol_version",
        "event_uuid",
        "idempotency_key",
        "actor_agent_id",
        "thread_id",
        "kind",
        "recipients",
        "ack_required",
        "payload",
        "artifacts",
        "content_sha256",
    }
    missing = sorted(required.difference(value))
    if missing:
        raise CliError(
            "Recovery envelope is missing required fields",
            code="invalid_envelope",
            details={"missing": missing},
        )
    if value.get("schema_version") != SCHEMA_VERSION:
        raise CliError("Unsupported recovery schema version", code="schema_mismatch")
    if value.get("protocol_version") != PROTOCOL_VERSION:
        raise CliError("Unsupported protocol version", code="protocol_mismatch")
    sender = validate_agent_id(str(value.get("actor_agent_id")), "actor_agent_id")
    if expected_sender is not None and sender != expected_sender:
        raise CliError(
            "Envelope sender does not match its outbox", code="sender_mismatch"
        )
    validate_component(str(value.get("event_uuid")), "event_uuid")
    validate_idempotency_key(str(value.get("idempotency_key")))
    validate_identifier(str(value.get("thread_id")), "thread_id")
    kind = str(value.get("kind", "")).upper()
    if kind not in SAFE_FALLBACK_KINDS:
        raise CliError(
            "Envelope contains a forbidden recovery kind",
            code="fallback_kind_forbidden",
        )
    recipients = value.get("recipients")
    if not isinstance(recipients, list) or not recipients:
        raise CliError(
            "Envelope recipients must be a non-empty array", code="invalid_envelope"
        )
    for recipient in recipients:
        validate_agent_id(str(recipient), "recipient")
    if not isinstance(value.get("ack_required"), bool):
        raise CliError("ack_required must be boolean", code="invalid_envelope")
    if value.get("expected_version") is not None:
        raise CliError(
            "Offline task transitions are forbidden",
            code="fallback_transition_forbidden",
        )
    if value.get("artifacts") != []:
        raise CliError(
            "Recovery envelopes may not register authoritative artifacts",
            code="fallback_artifact_forbidden",
        )
    payload = value.get("payload")
    if not isinstance(payload, dict) or not isinstance(payload.get("body"), str):
        raise CliError("Envelope payload.body must be text", code="invalid_envelope")
    declared = value.get("content_sha256")
    if not isinstance(declared, str) or not re.fullmatch(r"[0-9a-f]{64}", declared):
        raise CliError("Envelope hash is malformed", code="invalid_hash")
    logical = dict(value)
    logical.pop("content_sha256", None)
    actual = content_hash(logical)
    if actual != declared:
        raise CliError(
            "Envelope content hash does not match",
            code="hash_mismatch",
            details={"declared": declared, "actual": actual},
        )
    return dict(value)


def publish_envelope(
    root: Path | str, envelope: Mapping[str, Any]
) -> tuple[Path, bool]:
    base = secure_root(root)
    sender = validate_agent_id(str(envelope.get("actor_agent_id")), "sender")
    validated = validate_envelope(dict(envelope), expected_sender=sender)
    outbox = safe_child(base, "spool", sender, "outbox")
    _ensure_safe_directory(outbox, base)
    filename = f"{validated['event_uuid']}.json"
    data = canonical_json_bytes(validated) + b"\n"
    return immutable_publish(outbox, filename, data)


def read_envelope(
    path: Path, *, root: Path | str, expected_sender: str | None = None
) -> dict[str, Any]:
    base = secure_root(root)
    resolved = path.resolve(strict=True)
    try:
        common = os.path.commonpath((os.fspath(base), os.fspath(resolved)))
    except ValueError as exc:
        raise CliError(
            "Envelope path escapes spool root", code="path_traversal"
        ) from exc
    if os.path.normcase(common) != os.path.normcase(os.fspath(base)):
        raise CliError("Envelope path escapes spool root", code="path_traversal")
    if path.is_symlink() or not path.is_file():
        raise CliError("Envelope must be a regular file", code="unsafe_path")
    size = path.stat().st_size
    if size > MAX_ENVELOPE_BYTES:
        raise CliError("Recovery envelope exceeds size limit", code="size_limit")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CliError(
            f"Invalid recovery envelope: {exc}", code="invalid_envelope"
        ) from exc
    return validate_envelope(value, expected_sender=expected_sender)


def iter_sender_envelopes(
    root: Path | str, sender: str
) -> list[tuple[Path, dict[str, Any] | CliError]]:
    base = secure_root(root)
    sender = validate_agent_id(sender, "sender")
    outbox = safe_child(base, "spool", sender, "outbox")
    if not outbox.exists():
        return []
    result: list[tuple[Path, dict[str, Any] | CliError]] = []
    for path in sorted(outbox.glob("*.json"), key=lambda item: item.name.casefold()):
        try:
            validate_component(path.name, "envelope filename")
            result.append(
                (path, read_envelope(path, root=base, expected_sender=sender))
            )
        except CliError as exc:
            result.append((path, exc))
    return result


def discover_senders(root: Path | str) -> list[str]:
    base = secure_root(root)
    spool = safe_child(base, "spool")
    if not spool.exists():
        return []
    senders: list[str] = []
    for entry in spool.iterdir():
        try:
            validate_agent_id(entry.name, "sender")
            resolved = entry.resolve(strict=True)
            common = os.path.commonpath((os.fspath(base), os.fspath(resolved)))
            if os.path.normcase(common) != os.path.normcase(os.fspath(base)):
                continue
            if entry.is_dir() and not entry.is_symlink():
                senders.append(entry.name)
        except (CliError, OSError, ValueError):
            continue
    return sorted(senders, key=str.casefold)


def state_path(root: Path | str, owner: str, filename: str) -> Path:
    base = secure_root(root)
    owner = validate_agent_id(owner, "state owner")
    validate_component(filename, "state filename")
    return safe_child(base, "state", owner, filename)


def load_state(root: Path | str, owner: str, filename: str, default: Any) -> Any:
    path = state_path(root, owner, filename)
    if not path.exists():
        return default
    if path.is_symlink() or path.stat().st_size > MAX_ENVELOPE_BYTES:
        raise CliError("Unsafe recovery state file", code="unsafe_path")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CliError(f"Invalid recovery state: {exc}", code="invalid_state") from exc


def save_state(
    root: Path | str, owner: str, filename: str, value: Mapping[str, Any]
) -> Path:
    base = secure_root(root)
    path = state_path(base, owner, filename)
    atomic_state_write(path, value, base)
    return path


def quarantine_record(
    root: Path | str,
    *,
    owner: str,
    envelope_path: Path,
    reason_code: str,
    reason: str,
    observed_hash: str | None = None,
) -> Path:
    """Record a problem without moving, editing, or deleting the source envelope."""
    base = secure_root(root)
    owner = validate_agent_id(owner, "owner")
    try:
        relative = envelope_path.resolve(strict=False).relative_to(base)
    except ValueError as exc:
        raise CliError("Quarantine target escapes root", code="path_traversal") from exc
    record_id = content_hash(
        {
            "owner": owner,
            "path": relative.as_posix(),
            "reason_code": reason_code,
            "observed_hash": observed_hash,
        }
    )
    directory = safe_child(base, "state", owner, "quarantine")
    _ensure_safe_directory(directory, base)
    record = {
        "schema_version": SCHEMA_VERSION,
        "owner": owner,
        "source_path": relative.as_posix(),
        "reason_code": validate_plain_text(reason_code, "reason_code", maximum=256),
        "reason": validate_plain_text(reason, "reason", maximum=4096),
        "observed_hash": observed_hash,
        "recorded_at": utc_now(),
        "source_preserved": True,
    }
    filename = f"{record_id}.json"
    existing = directory / filename
    if existing.exists():
        if existing.is_symlink() or not existing.is_file():
            raise CliError("Unsafe quarantine record path", code="unsafe_path")
        return existing
    try:
        path, _ = immutable_publish(
            directory, filename, canonical_json_bytes(record) + b"\n"
        )
    except CliError as exc:
        # A concurrent owner-side recorder may have won publication. The
        # immutable winner is retained; the source envelope is still untouched.
        if (
            exc.code == "immutable_collision"
            and existing.is_file()
            and not existing.is_symlink()
        ):
            return existing
        raise
    return path


def list_quarantine(root: Path | str, owner: str) -> list[dict[str, Any]]:
    base = secure_root(root)
    directory = safe_child(
        base, "state", validate_agent_id(owner, "owner"), "quarantine"
    )
    if not directory.exists():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(directory.glob("*.json"), key=lambda item: item.name):
        try:
            if path.is_symlink() or path.stat().st_size > MAX_ENVELOPE_BYTES:
                continue
            value = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(value, dict):
                records.append(value)
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
    return records


def envelope_to_message(envelope: Mapping[str, Any]) -> dict[str, Any]:
    validated = validate_envelope(dict(envelope))
    payload = validated["payload"]
    extra = payload.get("extra") if isinstance(payload.get("extra"), dict) else {}
    return {
        "thread_id": validated["thread_id"],
        "recipients": list(validated["recipients"]),
        "type": validated["kind"],
        "body": payload["body"],
        "reply_to": validated.get("causation_id"),
        "requires_ack": validated["ack_required"],
        "priority": payload.get("priority", "normal"),
        "payload": {
            **extra,
            "recovery_envelope": {
                "event_uuid": validated["event_uuid"],
                "content_sha256": validated["content_sha256"],
                "client_created_at": validated.get("client_created_at"),
                "correlation_id": validated.get("correlation_id"),
                "task_id": validated.get("task_id"),
            },
        },
        "artifacts": [],
    }


def fallback_status(
    root: Path | str, *, recipient: str | None = None, limit: int = 100
) -> dict[str, Any]:
    base = secure_root(root)
    if recipient:
        recipient = validate_agent_id(recipient, "recipient")
    senders = discover_senders(base)
    valid = 0
    invalid = 0
    addressed = 0
    details: list[dict[str, Any]] = []
    messages: list[dict[str, Any]] = []
    for sender in senders:
        entries = iter_sender_envelopes(base, sender)
        sender_valid = 0
        sender_invalid = 0
        sender_addressed = 0
        for _path, item in entries:
            if isinstance(item, CliError):
                invalid += 1
                sender_invalid += 1
            else:
                valid += 1
                sender_valid += 1
                if recipient is None or recipient in item["recipients"]:
                    addressed += 1
                    sender_addressed += 1
                    if len(messages) < limit:
                        messages.append(
                            {
                                "message_id": item["event_uuid"],
                                "sender": sender,
                                "recipients": item["recipients"],
                                "thread_id": item["thread_id"],
                                "task_id": item.get("task_id"),
                                "type": item["kind"],
                                "body": item["payload"]["body"],
                                "client_created_at": item.get("client_created_at"),
                                "content_sha256": item["content_sha256"],
                                "authoritative": False,
                            }
                        )
        details.append(
            {
                "sender": sender,
                "valid": sender_valid,
                "invalid": sender_invalid,
                "addressed": sender_addressed,
            }
        )
    return {
        "ok": True,
        "data": {
            "mode": "filesystem_recovery",
            "authoritative": False,
            "root": str(base),
            "recipient": recipient,
            "senders": details,
            "valid": valid,
            "invalid": invalid,
            "addressed": addressed,
            "messages": messages,
            "messages_truncated": addressed > len(messages),
            "restrictions": [
                "no claims",
                "no approvals",
                "no verification or completion transitions",
                "source envelopes remain immutable after sync",
            ],
        },
    }
