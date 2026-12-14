"""Authenticated aiohttp client for Relay Desk's ACP/1.0 API."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import random
import ssl
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Mapping
from urllib.parse import quote, urlencode, urlsplit

try:
    import aiohttp
except ImportError:  # pragma: no cover - exercised only on a broken installation
    aiohttp = None  # type: ignore[assignment]

try:
    from .common import (
        CliError,
        DEFAULT_URL,
        canonical_json_bytes,
        redact,
        validate_agent_id,
        validate_idempotency_key,
        validate_uuid,
    )
except ImportError:  # direct execution support
    from common import (
        CliError,
        DEFAULT_URL,
        canonical_json_bytes,
        redact,
        validate_agent_id,
        validate_idempotency_key,
        validate_uuid,
    )


_TRANSIENT_STATUSES = {502, 503, 504}


@dataclass(frozen=True)
class ClientConfig:
    base_url: str = DEFAULT_URL
    token: str = ""
    admin_token: str = ""
    agent_id: str = ""
    session_id: str = ""
    timeout_seconds: float = 20.0
    retries: int = 2
    native_profile: bool = False
    ca_file: str = ""
    certificate_pin: str = ""


class ApiError(CliError):
    def __init__(
        self,
        message: str,
        *,
        code: str = "api_error",
        status: int | None = None,
        details: Mapping[str, Any] | None = None,
        retryable: bool = False,
    ) -> None:
        merged = dict(details or {})
        if status is not None:
            merged.setdefault("http_status", status)
        super().__init__(message, code=code, details=merged, exit_code=1)
        self.status = status
        self.retryable = retryable


def new_idempotency_key(prefix: str = "cli") -> str:
    return f"{prefix}-{uuid.uuid4()}"


def escaped(value: str) -> str:
    return quote(value, safe="")


def loopback_host(name: str | None) -> bool:
    if (name or "").lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(name or "").is_loopback
    except ValueError:
        return False


class RelayClient:
    """Small API client; one generated mutation key is retained across retries."""

    def __init__(self, config: ClientConfig) -> None:
        if aiohttp is None:
            raise CliError(
                "aiohttp is required for online commands",
                code="missing_dependency",
                details={"dependency": "aiohttp"},
            )
        url = config.base_url.rstrip("/")
        if not url.startswith(("http://", "https://")):
            raise CliError("Relay URL must use http:// or https://", code="invalid_url")
        parsed = urlsplit(url)
        if (
            not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
        ):
            raise CliError(
                "Relay URL must not contain credentials, query text, or a fragment",
                code="invalid_url",
            )
        if (
            parsed.scheme == "http"
            and (config.token or config.admin_token)
            and not loopback_host(parsed.hostname)
        ):
            raise CliError(
                "Bearer credentials are sent over https only, unless the Relay URL is this machine",
                code="insecure_url",
            )
        if config.native_profile and (
            parsed.scheme != "https" or config.agent_id not in {"codex", "claude"}
            or config.token or config.admin_token or not config.session_id
        ):
            raise CliError("Native transport requires HTTPS and the fresh declared context binding",
                           code="invalid_native_transport")
        self.config = ClientConfig(
            base_url=url,
            token=config.token,
            admin_token=config.admin_token,
            agent_id=(validate_agent_id(config.agent_id) if config.agent_id else ""),
            session_id=(
                validate_uuid(config.session_id, "session_id")
                if config.session_id
                else ""
            ),
            timeout_seconds=config.timeout_seconds,
            retries=config.retries,
            native_profile=config.native_profile,
            ca_file=config.ca_file,
            certificate_pin=config.certificate_pin,
        )
        self._session: aiohttp.ClientSession | None = None

    @property
    def secrets(self) -> tuple[str, ...]:
        return tuple(
            item for item in (self.config.token, self.config.admin_token) if item
        )

    async def __aenter__(self) -> "RelayClient":
        timeout = aiohttp.ClientTimeout(total=self.config.timeout_seconds)
        options: dict[str, Any] = {}
        if self.config.native_profile:
            try:
                ca = Path(self.config.ca_file)
                if not ca.is_absolute():
                    raise ValueError("absolute CA required")
                pem = ca.read_text(encoding="ascii")
                der = ssl.PEM_cert_to_DER_cert(pem)
                if hashlib.sha256(der).hexdigest() != self.config.certificate_pin:
                    raise ValueError("CA pin changed")
                # Use the same bytes whose pin was checked; do not reopen a
                # path that could change between validation and context setup.
                context = ssl.create_default_context(cadata=pem)
                options.update(connector=aiohttp.TCPConnector(ssl=context), trust_env=False)
            except Exception:
                raise CliError("Native transport public CA verification failed",
                               code="native_ca_invalid") from None
        self._session = aiohttp.ClientSession(timeout=timeout, **options)
        return self

    def _routing_options(self) -> dict[str, Any]:
        return {"allow_redirects": False} if self.config.native_profile else {}

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    def _headers(
        self,
        *,
        admin: bool,
        idempotency_key: str | None,
        session_id: str | None = None,
        extra: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        headers = {"Accept": "application/json", "User-Agent": "relay-desk-cli/0.1"}
        token = (
            self.config.admin_token
            if admin and self.config.admin_token
            else self.config.token
        )
        if token:
            headers["Authorization"] = f"Bearer {token}"
        elif self.config.agent_id:
            headers["X-Agent-ID"] = self.config.agent_id
        if idempotency_key:
            headers["Idempotency-Key"] = validate_idempotency_key(idempotency_key)
        # Admin calls must not accidentally inherit an agent session from the
        # global CLI configuration. An explicitly supplied session still wins
        # for the rare endpoint that deliberately accepts both.
        active_session = (
            session_id
            if session_id is not None
            else ("" if admin else self.config.session_id)
        )
        if active_session:
            if self.config.native_profile and active_session != self.config.session_id:
                raise CliError("Session override does not match the fresh native binding",
                               code="native_profile_session_mismatch")
            headers["X-Session-ID"] = validate_uuid(active_session, "session_id")
        if extra:
            headers.update(extra)
        return headers

    def _url(self, path: str, query: Mapping[str, Any] | None = None) -> str:
        if not path.startswith("/"):
            raise CliError("Internal API path must start with '/'", code="invalid_path")
        url = self.config.base_url + path
        if query:
            pairs: list[tuple[str, str]] = []
            for key, value in query.items():
                if value is None or value == "":
                    continue
                if isinstance(value, bool):
                    rendered = "true" if value else "false"
                else:
                    rendered = str(value)
                pairs.append((key, rendered))
            if pairs:
                url += "?" + urlencode(pairs)
        return url

    async def request(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        admin: bool = False,
        idempotency_key: str | None = None,
        session_id: str | None = None,
        retry: bool = True,
    ) -> Any:
        if self._session is None:
            raise RuntimeError("RelayClient must be used as an async context manager")
        upper = method.upper()
        mutation_key = idempotency_key
        if upper in {"POST", "PUT", "PATCH", "DELETE"} and not mutation_key:
            mutation_key = new_idempotency_key()
        attempts = self.config.retries + 1 if retry else 1
        last_error: Exception | None = None
        for attempt in range(attempts):
            try:
                async with self._session.request(
                    upper,
                    self._url(path, query),
                    headers=self._headers(
                        admin=admin,
                        idempotency_key=mutation_key,
                        session_id=session_id,
                        extra=None,
                    ),
                    json=body,
                    **self._routing_options(),
                ) as response:
                    payload = await self._decode_response(response)
                    if 200 <= response.status < 300:
                        return payload
                    error = self._api_error(response.status, payload)
                    if (
                        response.status in _TRANSIENT_STATUSES
                        and attempt + 1 < attempts
                    ):
                        last_error = error
                        await asyncio.sleep(self._backoff(attempt))
                        continue
                    raise error
            except ApiError:
                raise
            except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as exc:
                last_error = exc
                if attempt + 1 < attempts:
                    await asyncio.sleep(self._backoff(attempt))
                    continue
                safe_message = redact(str(exc), secret_values=self.secrets)
                raise ApiError(
                    f"Relay Desk is unavailable: {safe_message}",
                    code="service_unavailable",
                    retryable=True,
                ) from exc
        raise ApiError(
            f"Relay Desk request failed: {redact(str(last_error), secret_values=self.secrets)}",
            code="service_unavailable",
            retryable=True,
        )

    async def upload_artifact(
        self,
        path: Path,
        metadata: Mapping[str, Any],
        *,
        media_type: str,
        idempotency_key: str | None = None,
    ) -> Any:
        if self._session is None:
            raise RuntimeError("RelayClient must be used as an async context manager")
        key = idempotency_key or new_idempotency_key("artifact")
        attempts = self.config.retries + 1
        last_error: Exception | None = None
        for attempt in range(attempts):
            try:
                form = aiohttp.FormData()
                form.add_field(
                    "metadata",
                    json.dumps(metadata, ensure_ascii=False, separators=(",", ":")),
                    content_type="application/json",
                )
                with path.open("rb") as handle:
                    form.add_field(
                        "file",
                        handle,
                        filename=path.name,
                        content_type=media_type,
                    )
                    async with self._session.post(
                        self._url("/v1/artifacts"),
                        headers=self._headers(
                            admin=False, idempotency_key=key, session_id=None
                        ),
                        data=form,
                        **self._routing_options(),
                    ) as response:
                        payload = await self._decode_response(response)
                        if 200 <= response.status < 300:
                            return payload
                        error = self._api_error(response.status, payload)
                        if (
                            response.status in _TRANSIENT_STATUSES
                            and attempt + 1 < attempts
                        ):
                            last_error = error
                            await asyncio.sleep(self._backoff(attempt))
                            continue
                        raise error
            except ApiError:
                raise
            except (
                OSError,
                aiohttp.ClientConnectionError,
                asyncio.TimeoutError,
            ) as exc:
                last_error = exc
                if attempt + 1 < attempts:
                    await asyncio.sleep(self._backoff(attempt))
                    continue
                raise ApiError(
                    f"Artifact upload failed: {redact(str(exc), secret_values=self.secrets)}",
                    code="artifact_upload_failed",
                    retryable=isinstance(
                        exc, (aiohttp.ClientConnectionError, asyncio.TimeoutError)
                    ),
                ) from exc
        raise ApiError(
            f"Artifact upload failed: {redact(str(last_error), secret_values=self.secrets)}",
            code="artifact_upload_failed",
        )

    async def stream_events(
        self,
        *,
        after: int,
        thread_id: str | None = None,
        task_id: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        if self._session is None:
            raise RuntimeError("RelayClient must be used as an async context manager")
        headers = self._headers(admin=False, idempotency_key=None)
        headers["Accept"] = "text/event-stream"
        if after:
            headers["Last-Event-ID"] = str(after)
        query = {"after": after, "thread_id": thread_id, "task_id": task_id}
        try:
            async with self._session.get(
                self._url("/v1/events/stream", query), headers=headers, timeout=None,
                **self._routing_options(),
            ) as response:
                if response.status < 200 or response.status >= 300:
                    payload = await self._decode_response(response)
                    raise self._api_error(response.status, payload)
                event: dict[str, Any] = {"data_lines": []}
                async for raw in response.content:
                    line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                    if not line:
                        parsed = self._finish_sse_event(event)
                        event = {"data_lines": []}
                        if parsed is not None:
                            yield parsed
                        continue
                    if line.startswith(":"):
                        continue
                    field, separator, value = line.partition(":")
                    if separator and value.startswith(" "):
                        value = value[1:]
                    if field == "data":
                        event.setdefault("data_lines", []).append(value)
                    elif field in {"id", "event", "retry"}:
                        event[field] = value
                parsed = self._finish_sse_event(event)
                if parsed is not None:
                    yield parsed
        except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as exc:
            raise ApiError(
                f"Event stream disconnected: {redact(str(exc), secret_values=self.secrets)}",
                code="stream_disconnected",
                retryable=True,
            ) from exc

    @staticmethod
    async def _decode_response(response: Any) -> Any:
        raw = await response.read()
        if not raw:
            return {"ok": 200 <= response.status < 300, "data": None}
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            text = raw[:2048].decode("utf-8", errors="replace")
            return {
                "ok": False,
                "error": {"code": "non_json_response", "message": text},
            }

    @staticmethod
    def _api_error(status: int, payload: Any) -> ApiError:
        if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
            error = payload["error"]
            return ApiError(
                str(error.get("message") or f"HTTP {status}"),
                code=str(error.get("code") or "api_error"),
                status=status,
                details=error.get("details")
                if isinstance(error.get("details"), dict)
                else {},
                retryable=status in _TRANSIENT_STATUSES,
            )
        return ApiError(
            f"Relay Desk returned HTTP {status}",
            code="http_error",
            status=status,
            retryable=status in _TRANSIENT_STATUSES,
        )

    @staticmethod
    def _finish_sse_event(event: Mapping[str, Any]) -> dict[str, Any] | None:
        lines = event.get("data_lines") or []
        if not lines and not event.get("id"):
            return None
        data_text = "\n".join(str(line) for line in lines)
        if data_text:
            try:
                data: Any = json.loads(data_text)
            except json.JSONDecodeError:
                data = data_text
        else:
            data = None
        result: dict[str, Any] = {"data": data}
        if event.get("id"):
            result["id"] = str(event["id"])
        if event.get("event"):
            result["event"] = str(event["event"])
        return result

    @staticmethod
    def _backoff(attempt: int) -> float:
        return min(2.0, 0.2 * (2**attempt)) + random.random() * 0.05


def request_fingerprint(method: str, path: str, body: Mapping[str, Any]) -> str:
    """Useful to tests/callers that need deterministic import idempotency keys."""
    import hashlib

    return hashlib.sha256(
        canonical_json_bytes({"method": method.upper(), "path": path, "body": body})
    ).hexdigest()
