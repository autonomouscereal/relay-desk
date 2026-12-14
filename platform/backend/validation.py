"""Manual request validation and canonicalization helpers."""

from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import ntpath
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath
from typing import Any, Iterable

from aiohttp import web

from .errors import ApiError

AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
IDEMPOTENCY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{7,127}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )


def content_hash(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


async def json_body(request: web.Request, max_bytes: int) -> dict[str, Any]:
    if request.content_length is not None and request.content_length > max_bytes:
        raise ApiError(413, "request_too_large", "JSON request exceeds the size limit")
    raw = await request.read()
    if len(raw) > max_bytes:
        raise ApiError(413, "request_too_large", "JSON request exceeds the size limit")
    if not raw:
        raise ApiError(400, "malformed_json", "A JSON object is required")
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ApiError(
            400,
            "malformed_json",
            "Request body is not valid UTF-8 JSON",
            {"position": getattr(exc, "pos", None)},
        ) from exc
    if not isinstance(parsed, dict):
        raise ApiError(400, "malformed_json", "The JSON body must be an object")
    return parsed


def require_only(data: dict[str, Any], allowed: Iterable[str]) -> None:
    extras = sorted(set(data) - set(allowed))
    if extras:
        raise ApiError(
            422,
            "unknown_fields",
            "Request contains unsupported fields",
            {"fields": extras},
        )


def string_field(
    data: dict[str, Any],
    name: str,
    *,
    required: bool = True,
    default: str = "",
    minimum: int = 1,
    maximum: int = 1000,
    strip: bool = True,
) -> str:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return default
    value = data[name]
    if not isinstance(value, str):
        raise ApiError(
            422, "invalid_field", f"{name} must be a string", {"field": name}
        )
    value = value.strip() if strip else value
    if not minimum <= len(value) <= maximum:
        raise ApiError(
            422,
            "invalid_field",
            f"{name} must contain between {minimum} and {maximum} characters",
            {"field": name},
        )
    return value


def bool_field(data: dict[str, Any], name: str, default: bool = False) -> bool:
    value = data.get(name, default)
    if not isinstance(value, bool):
        raise ApiError(
            422, "invalid_field", f"{name} must be a boolean", {"field": name}
        )
    return value


def int_field(
    data: dict[str, Any],
    name: str,
    *,
    required: bool = True,
    default: int = 0,
    minimum: int = 0,
    maximum: int = 2_147_483_647,
) -> int:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return default
    value = data[name]
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not minimum <= value <= maximum
    ):
        raise ApiError(
            422,
            "invalid_field",
            f"{name} must be an integer between {minimum} and {maximum}",
            {"field": name},
        )
    return value


def enum_field(
    data: dict[str, Any],
    name: str,
    allowed: set[str],
    *,
    required: bool = True,
    default: str = "",
) -> str:
    value = string_field(
        data,
        name,
        required=required,
        default=default,
        maximum=80,
    ).lower()
    if value not in allowed:
        raise ApiError(
            422,
            "invalid_field",
            f"{name} has an unsupported value",
            {"field": name, "allowed": sorted(allowed)},
        )
    return value


def object_field(
    data: dict[str, Any], name: str, *, required: bool = False
) -> dict[str, Any]:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return {}
    value = data[name]
    if not isinstance(value, dict):
        raise ApiError(
            422, "invalid_field", f"{name} must be an object", {"field": name}
        )
    return value


def json_field(data: dict[str, Any], name: str, *, required: bool = True) -> Any:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return {}
    value = data[name]
    try:
        canonical_json(value)
    except (TypeError, ValueError) as exc:
        raise ApiError(422, "invalid_field", f"{name} must be JSON-compatible") from exc
    return value


def string_list_field(
    data: dict[str, Any],
    name: str,
    *,
    required: bool = True,
    maximum_items: int = 100,
    item_maximum: int = 128,
) -> list[str]:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return []
    value = data[name]
    if not isinstance(value, list) or not value or len(value) > maximum_items:
        raise ApiError(
            422,
            "invalid_field",
            f"{name} must be a non-empty list with at most {maximum_items} entries",
            {"field": name},
        )
    result: list[str] = []
    for item in value:
        if (
            not isinstance(item, str)
            or not item.strip()
            or len(item.strip()) > item_maximum
        ):
            raise ApiError(
                422,
                "invalid_field",
                f"Every {name} entry must be a non-empty string",
                {"field": name},
            )
        clean = item.strip()
        if clean not in result:
            result.append(clean)
    return result


def uuid_value(value: Any, field: str, *, nullable: bool = False) -> uuid.UUID | None:
    if value is None and nullable:
        return None
    if not isinstance(value, str):
        raise ApiError(
            422, "invalid_field", f"{field} must be a UUID", {"field": field}
        )
    try:
        return uuid.UUID(value)
    except ValueError as exc:
        raise ApiError(
            422, "invalid_field", f"{field} must be a UUID", {"field": field}
        ) from exc


def uuid_field(
    data: dict[str, Any], name: str, *, required: bool = True
) -> uuid.UUID | None:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return None
    return uuid_value(data[name], name, nullable=not required)


def uuid_list_field(
    data: dict[str, Any], name: str, *, required: bool = False, maximum_items: int = 50
) -> list[uuid.UUID]:
    if name not in data:
        if required:
            raise ApiError(422, "missing_field", f"{name} is required", {"field": name})
        return []
    value = data[name]
    if not isinstance(value, list) or len(value) > maximum_items:
        raise ApiError(422, "invalid_field", f"{name} must be a list", {"field": name})
    result = [uuid_value(item, name) for item in value]
    return list(dict.fromkeys(result))


def timestamp_field(data: dict[str, Any], name: str) -> datetime:
    raw = string_field(data, name, maximum=64)
    try:
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ApiError(
            422, "invalid_field", f"{name} must be ISO-8601", {"field": name}
        ) from exc
    if value.tzinfo is None:
        raise ApiError(
            422, "invalid_field", f"{name} must include a timezone", {"field": name}
        )
    return value.astimezone(timezone.utc)


def query_int(
    request: web.Request,
    name: str,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    raw = request.query.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ApiError(422, "invalid_query", f"{name} must be an integer") from exc
    if not minimum <= value <= maximum:
        raise ApiError(
            422,
            "invalid_query",
            f"{name} must be between {minimum} and {maximum}",
        )
    return value


def path_uuid(request: web.Request, name: str) -> uuid.UUID:
    return uuid_value(request.match_info[name], name)  # type: ignore[return-value]


def idempotency_key(request: web.Request) -> str:
    value = request.headers.get("Idempotency-Key", "").strip()
    if not value:
        raise ApiError(
            422,
            "idempotency_key_required",
            "Idempotency-Key is required for mutations",
        )
    if not IDEMPOTENCY_RE.fullmatch(value):
        raise ApiError(
            422,
            "invalid_idempotency_key",
            "Idempotency-Key must be 8-128 safe ASCII characters",
        )
    return value


def validate_agent_id(value: str, field: str = "agent_id") -> str:
    normalized = value.strip().lower()
    if not AGENT_ID_RE.fullmatch(normalized):
        raise ApiError(
            422,
            "invalid_field",
            f"{field} must match {AGENT_ID_RE.pattern}",
            {"field": field},
        )
    return normalized


def validate_sha256(value: str, field: str = "sha256") -> str:
    normalized = value.strip().lower()
    if not SHA256_RE.fullmatch(normalized):
        raise ApiError(422, "invalid_field", f"{field} must be a SHA-256 hex digest")
    return normalized


def _strip_prefix(value: str, prefix: str) -> str:
    return value[len(prefix) :] if value.lower().startswith(prefix) else value


def _reject_windows_device_path(value: str) -> None:
    normalized = value.replace("\\", "/").casefold()
    if normalized.startswith(("//?/", "//./", "/??/")) or "globalroot" in normalized:
        raise ApiError(422, "invalid_resource", "Windows device paths are forbidden")


def _portable_resource_path(raw: str) -> str:
    """Keep Windows resource IDs portable without accessing remote filesystems.

    Native callers should resolve local junctions/symlinks before sending. Native
    server paths retain existing resolution behavior; foreign Windows paths are
    normalized lexically and preserve the established lowercase/slash keys.
    """
    if os.name != 'nt' and PureWindowsPath(raw).is_absolute():
        return ntpath.normcase(ntpath.normpath(raw)).replace('\\', '/').casefold()
    path = Path(raw).expanduser()
    if not path.is_absolute():
        raise ApiError(422, 'invalid_resource', 'Resource paths must be absolute')
    return os.path.normcase(str(path.resolve(strict=False))).replace('\\', '/').casefold()


def canonical_resource(kind: str, key: str, mode: str) -> dict[str, str]:
    kind = kind.strip().lower()
    mode = mode.strip().lower()
    if kind not in {"file", "tcp", "docker", "git"}:
        raise ApiError(
            422, "invalid_resource", "Unsupported resource kind", {"kind": kind}
        )
    if mode not in {"exclusive", "shared", "read", "write"}:
        raise ApiError(
            422, "invalid_resource", "Unsupported claim mode", {"mode": mode}
        )
    key = key.strip()
    if not key or "\x00" in key or len(key) > 2048:
        raise ApiError(422, "invalid_resource", "Resource key is invalid")

    if kind == "file":
        raw = _strip_prefix(key, "file:")
        _reject_windows_device_path(raw)
        resolved = _portable_resource_path(raw)
        match_key = resolved.rstrip("/") or "/"
        canonical = f"file:{match_key}"
    elif kind == "tcp":
        raw = _strip_prefix(key, "tcp:")
        host, separator, port_raw = raw.rpartition(":")
        if not separator or not host:
            raise ApiError(422, "invalid_resource", "TCP keys must be host:port")
        try:
            port = int(port_raw)
        except ValueError as exc:
            raise ApiError(422, "invalid_resource", "TCP port must be numeric") from exc
        if not 1 <= port <= 65535:
            raise ApiError(422, "invalid_resource", "TCP port is outside 1-65535")
        host = host.strip("[]").lower()
        try:
            address = ipaddress.ip_address(host)
            mapped = getattr(address, "ipv4_mapped", None)
            loopback = address.is_loopback or bool(mapped and mapped.is_loopback)
            host = "localhost" if loopback else address.compressed
        except ValueError:
            if not re.fullmatch(r"[a-z0-9.-]+", host):
                raise ApiError(422, "invalid_resource", "TCP host is invalid")
            if host.rstrip(".") == "localhost":
                host = "localhost"
        match_key = f"{host}:{port}"
        canonical = f"tcp:{match_key}"
    elif kind == "docker":
        raw = _strip_prefix(key, "docker:").replace("\\", "/").strip("/").casefold()
        if "/" not in raw or ".." in raw.split("/"):
            raise ApiError(422, "invalid_resource", "Docker keys must be host/service")
        match_key = raw
        canonical = f"docker:{raw}"
    else:
        raw = _strip_prefix(key, "git:").replace("\\", "/")
        repo, separator, worktree = raw.partition("#")
        if not separator or not worktree.strip():
            raise ApiError(
                422,
                "invalid_resource",
                "Git keys must be absolute-repo#worktree-or-branch",
            )
        _reject_windows_device_path(repo)
        repo_key = _portable_resource_path(repo)
        match_key = f"{repo_key.rstrip('/')}#{worktree.strip().casefold()}"
        canonical = f"git:{match_key}"
    return {"kind": kind, "key": canonical, "match_key": match_key, "mode": mode}


def resources_overlap(left: dict[str, str], right: dict[str, str]) -> bool:
    if left["kind"] != right["kind"]:
        return False
    if left["kind"] != "file":
        return left["match_key"] == right["match_key"]
    a = left["match_key"].rstrip("/") or "/"
    b = right["match_key"].rstrip("/") or "/"
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


def modes_conflict(left: str, right: str) -> bool:
    shared = {"shared", "read"}
    return not (left in shared and right in shared)
