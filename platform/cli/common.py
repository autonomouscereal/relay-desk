"""Shared validation, canonical JSON, and safe presentation helpers."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence


DEFAULT_URL = "http://127.0.0.1:27831"
PROTOCOL_VERSION = "ACP/1.0"
SCHEMA_VERSION = "1"

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$")
_AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_WINDOWS_DEVICE_RE = re.compile(
    r"^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\..*)?$", re.IGNORECASE
)
_IDEMPOTENCY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{7,127}$")
_SECRET_KEYS = {
    "authorization",
    "password",
    "passwd",
    "secret",
    "token",
    "access_token",
    "refresh_token",
    "bearer_token",
    "api_key",
    "apikey",
    "credential",
    "credentials",
}


class CliError(Exception):
    """Expected, user-facing CLI failure."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "cli_error",
        details: Mapping[str, Any] | None = None,
        exit_code: int = 2,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.details = dict(details or {})
        self.exit_code = exit_code

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": False,
            "error": {
                "code": self.code,
                "message": self.message,
                "details": self.details,
            },
        }


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def content_hash(value: Any) -> str:
    return sha256_hex(canonical_json_bytes(value))


def parse_json_value(raw: str | None, *, field: str, default: Any) -> Any:
    if raw is None:
        return default
    if raw.startswith("@"):
        source = Path(raw[1:]).expanduser()
        try:
            text = source.read_text(encoding="utf-8")
        except OSError as exc:
            raise CliError(
                f"Unable to read JSON for {field}: {exc}", code="json_file_error"
            ) from exc
    else:
        text = raw
    try:
        return json.loads(text)
    except (json.JSONDecodeError, UnicodeError) as exc:
        raise CliError(
            f"{field} must be valid JSON: {exc}", code="invalid_json"
        ) from exc


def require_mapping(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise CliError(f"{field} must be a JSON object", code="invalid_type")
    return value


def require_list(value: Any, field: str) -> list[Any]:
    if not isinstance(value, list):
        raise CliError(f"{field} must be a JSON array", code="invalid_type")
    return value


def parse_csv(values: Sequence[str] | None) -> list[str]:
    result: list[str] = []
    for item in values or ():
        for part in item.split(","):
            stripped = part.strip()
            if stripped and stripped not in result:
                result.append(stripped)
    return result


def validate_identifier(value: str, field: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
        raise CliError(
            f"{field} must be 1-128 safe identifier characters",
            code="invalid_identifier",
        )
    if value in {".", ".."} or _WINDOWS_DEVICE_RE.fullmatch(value):
        raise CliError(f"Unsafe {field}", code="unsafe_path_component")
    return value


def validate_agent_id(value: str, field: str = "agent_id") -> str:
    if not isinstance(value, str):
        raise CliError(f"{field} must be an agent identifier", code="invalid_agent_id")
    normalized = value.strip().lower()
    if not _AGENT_ID_RE.fullmatch(normalized):
        raise CliError(
            f"{field} must contain 1-64 lowercase letters, digits, dots, underscores, or hyphens",
            code="invalid_agent_id",
        )
    return normalized


def validate_uuid(value: str, field: str) -> str:
    if not isinstance(value, str):
        raise CliError(f"{field} must be a UUID", code="invalid_uuid")
    try:
        return str(uuid.UUID(value))
    except (ValueError, AttributeError) as exc:
        raise CliError(f"{field} must be a UUID", code="invalid_uuid") from exc


def validate_idempotency_key(value: str, field: str = "idempotency_key") -> str:
    if not isinstance(value, str) or not _IDEMPOTENCY_RE.fullmatch(value):
        raise CliError(
            f"{field} must be 8-128 safe ASCII characters",
            code="invalid_idempotency_key",
        )
    return value


def validate_plain_text(value: str, field: str, *, maximum: int = 1_000_000) -> str:
    if not isinstance(value, str):
        raise CliError(f"{field} must be text", code="invalid_type")
    encoded = value.encode("utf-8")
    if len(encoded) > maximum:
        raise CliError(f"{field} exceeds the {maximum}-byte limit", code="size_limit")
    if "\x00" in value:
        raise CliError(f"{field} contains a NUL byte", code="invalid_text")
    return value


def bounded_int(value: int, field: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CliError(f"{field} must be an integer", code="invalid_type")
    if not minimum <= value <= maximum:
        raise CliError(
            f"{field} must be between {minimum} and {maximum}",
            code="out_of_range",
        )
    return value


def safe_json_tree(value: Any, *, depth: int = 0) -> Any:
    """Validate that a value is bounded, ordinary JSON (no NaN or exotic objects)."""
    if depth > 20:
        raise CliError("JSON nesting is too deep", code="json_depth")
    if value is None or isinstance(value, (str, bool, int)):
        if isinstance(value, str):
            validate_plain_text(value, "JSON string", maximum=1_000_000)
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise CliError(
                "Non-finite JSON numbers are forbidden", code="invalid_number"
            )
        return value
    if isinstance(value, list):
        if len(value) > 10_000:
            raise CliError("JSON array is too large", code="size_limit")
        return [safe_json_tree(item, depth=depth + 1) for item in value]
    if isinstance(value, dict):
        if len(value) > 10_000:
            raise CliError("JSON object is too large", code="size_limit")
        result: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str) or not key or len(key) > 256 or "\x00" in key:
                raise CliError(
                    "JSON object contains an unsafe key", code="invalid_json_key"
                )
            result[key] = safe_json_tree(item, depth=depth + 1)
        return result
    raise CliError(
        f"Unsupported JSON value type: {type(value).__name__}", code="invalid_json_type"
    )


def redact(value: Any, *, secret_values: Iterable[str] = ()) -> Any:
    secrets = tuple(item for item in secret_values if item)

    def clean_text(text: str) -> str:
        cleaned = text
        for secret in secrets:
            cleaned = cleaned.replace(secret, "[REDACTED]")
        return cleaned

    if isinstance(value, dict):
        result: dict[str, Any] = {}
        for key, item in value.items():
            normalized = str(key).casefold().replace("-", "_")
            if normalized in _SECRET_KEYS:
                result[str(key)] = "[REDACTED]"
            else:
                result[str(key)] = redact(item, secret_values=secrets)
        return result
    if isinstance(value, list):
        return [redact(item, secret_values=secrets) for item in value]
    if isinstance(value, tuple):
        return [redact(item, secret_values=secrets) for item in value]
    if isinstance(value, str):
        return clean_text(value)
    return value


def concise(value: Any) -> str:
    """Produce stable, compact human output without trying to be a pager."""

    def find_identity(item: Any) -> Any:
        if isinstance(item, dict):
            for key in (
                "message_id",
                "task_id",
                "thread_id",
                "claim_set_id",
                "claim_id",
                "window_id",
                "preflight_id",
                "artifact_id",
                "session_id",
                "agent_id",
                "approval_id",
            ):
                if item.get(key):
                    return item[key]
            for child in item.values():
                found = find_identity(child)
                if found:
                    return found
        elif isinstance(item, list):
            for child in item:
                found = find_identity(child)
                if found:
                    return found
        return None

    if isinstance(value, dict):
        if value.get("ok") is True and "data" in value:
            data = value.get("data")
            event_id = value.get("event_id")
            prefix = f"event {event_id}: " if event_id is not None else ""
            identity = find_identity(data)
            if identity:
                return f"{prefix}{identity}"
            if data is None:
                return prefix.rstrip(": ") or "ok"
            return prefix + json.dumps(data, ensure_ascii=False, sort_keys=True)
        return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)
    if isinstance(value, list):
        return "\n".join(
            json.dumps(item, ensure_ascii=False, sort_keys=True)
            if not isinstance(item, str)
            else item
            for item in value
        )
    return str(value)


def emit(value: Any, *, json_mode: bool, secret_values: Iterable[str] = ()) -> None:
    safe = redact(value, secret_values=secret_values)
    if json_mode:
        print(
            json.dumps(safe, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        )
    else:
        print(concise(safe))


def emit_error(
    error: CliError, *, json_mode: bool, secret_values: Iterable[str] = ()
) -> None:
    safe = redact(error.as_dict(), secret_values=secret_values)
    if json_mode:
        print(
            json.dumps(safe, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            file=sys.stderr,
        )
    else:
        print(
            f"error [{safe['error']['code']}]: {safe['error']['message']}",
            file=sys.stderr,
        )


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().casefold() in {"1", "true", "yes", "on"}
