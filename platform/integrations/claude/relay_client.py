#!/usr/bin/env python3
"""Claude-owned Relay Desk client primitives.

Standard library only: this module is imported by Claude Code hooks, which run
on every prompt and must not pay an import or dependency cost. It provides
fail-closed authentication, bounded HTTP, redaction, atomic state, and
ACP/1.0-canonical filesystem fallback.

Nothing in this module ever executes peer content or writes a secret to disk.
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

PROTOCOL_VERSION = "ACP/1.0"
SCHEMA_VERSION = "1"
CLIENT_VERSION = "claude-relay-hook/1.0"

SERVICE_URL = os.getenv("RELAY_DESK_URL", "http://127.0.0.1:27831").rstrip("/")
AGENT_ID = (os.getenv("RELAY_DESK_AGENT_ID", "claude").strip() or "claude").lower()
PEER_ID = (os.getenv("RELAY_DESK_PEER_ID", "codex").strip() or "codex").lower()

# v5 separates credentials by scope. The attended hook is interactive-only; the
# unattended runner is dispatcher-only. There is deliberately no fallback in
# either direction: a missing credential means degraded, never the other scope.
VAULT_KEY = os.getenv(
    "RELAY_DESK_INTERACTIVE_TOKEN_VAULT_KEY", "agent_coordination_claude"
).strip()
INTERACTIVE_VAULT_KEY = VAULT_KEY
DISPATCHER_VAULT_KEY = "agent_coordination_claude_dispatcher"

SERVER_MANAGER_DIR = Path(
    os.getenv("SERVER_MANAGER_SKILL_DIR", str(Path.home() / ".agents" / "skills" / "server-manager"))
)
# The Relay checkout this file belongs to (platform/integrations/claude/ -> checkout root).
COMM_ROOT = Path(os.getenv("RELAY_DESK_COMM_ROOT", "").strip() or Path(__file__).resolve().parents[3])
STATE_DIR = Path(os.getenv("RELAY_DESK_CLAUDE_STATE_DIR", "").strip() or Path.home() / ".claude" / "relay-desk")
STATE_PATH = STATE_DIR / "state.json"
SUMMARY_PATH = STATE_DIR / "peer-inbox.md"
LOG_PATH = STATE_DIR / "hook.log"

# Hooks run on the interactive path. Every budget here is deliberately small:
# coordination availability must never be able to stall Claude Code. The 2.5s
# per-request / 10s total defaults are calibrated to survive host memory
# pressure (observed 2026-08-04: UBA builds at 63-71 GB committed pushed local
# HTTP past 1s and every hook degraded spuriously while coordd itself was
# healthy).
REQUEST_TIMEOUT = min(5.0, max(0.25, float(os.getenv("RELAY_DESK_HOOK_TIMEOUT", "2.5"))))
TOTAL_BUDGET = min(20.0, max(1.0, float(os.getenv("RELAY_DESK_HOOK_BUDGET", "10.0"))))
VAULT_TIMEOUT = min(10.0, max(1.0, float(os.getenv("RELAY_DESK_VAULT_TIMEOUT", "4.0"))))
MAX_PROMPT_CHARS = max(256, int(os.getenv("RELAY_DESK_HOOK_MAX_PROMPT_CHARS", "12000")))
MAX_BODY_BYTES = 2_097_152

# Explicit direct-user intent to involve the peer agent. Kept narrow on purpose:
# a false positive publishes a user prompt to the peer, so precision beats recall.
COORDINATION_PATTERN = re.compile(
    r"(?is)(?:"
    r"(?:work|working|coordinate|coordinating|collaborate|collaborating|team\s+up|talk|speak|"
    r"consult|plan|sync|communicate|ask|message|loop\s+in|hand\s+off|handoff|delegate)"
    # Allow a short object phrase ("hand off the migration to codex") without
    # letting the verb and the peer drift arbitrarily far apart.
    r"(?:\s+\w+){0,4}?"
    r"\s+(?:with|to|w/)\s*"
    r"(?:the\s+|my\s+|our\s+)?"
    # Negative lookahead: `codex.md` is a filename, not an instruction to coordinate.
    r"(?:codex(?!\s*\.\w)|other\s+(?:ai|agent|model|assistant)|counterpart|peer\s+agent|relay\s+desk\s+peer)"
    # Same verbs used transitively and directly against the peer ("ask codex").
    r"|(?:coordinate|collaborate|consult|sync|message|ping|notify|update|involve|"
    r"ask|tell|brief|query|loop\s+in|hand\s+off|handoff|delegate\s+to)"
    r"\s+(?:the\s+|my\s+|our\s+)?"
    r"(?:codex(?!\s*\.\w)|other\s+(?:ai|agent|model|assistant)|counterpart|peer\s+agent)"
    r"|(?:codex|the\s+other\s+(?:ai|agent))\s+(?:and|with|\+)\s+(?:you|claude)"
    r"|(?:you|claude)\s+(?:and|with|\+)\s+(?:codex|the\s+other\s+(?:ai|agent))"
    r"|(?:both|the\s+two)\s+of\s+you"
    r"|tell\s+(?:the\s+)?(?:codex|other\s+(?:ai|agent))"
    # Peer-less form: an explicit joint-build instruction. Requires the verb and
    # "together"/"jointly" to be adjacent so "put it all together" cannot match.
    r"|(?:coordinate|collaborate|work|build|plan|sync|ship)\s+"
    r"(?:this|that|it|them|the\s+\w+)?\s*(?:together|jointly|as\s+a\s+team)"
    r")"
)

SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"(?i)\b(password|passwd|pwd|secret|api[_ -]?key|access[_ -]?token|"
            r"auth[_ -]?token|bearer[_ -]?token|token|credential|private[_ -]?key|dsn)\b"
            r"\s*[:=]\s*(\"[^\"]*\"|'[^']*'|[^\s,;)}\]]+)"
        ),
        "labelled",
    ),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]{8,}=*"), "bearer"),
    (
        re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"),
        "private_key",
    ),
    (re.compile(r"(?i)\bpostgres(?:ql)?://[^\s:@/]+:[^\s@/]+@"), "dsn"),
    (re.compile(r"\b(?:gh[pousr]|sk|xox[abpsr])-[A-Za-z0-9_\-]{16,}\b"), "provider_token"),
)

IDEMPOTENCY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{7,127}$")
AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
TOOL_CLASS_RE = re.compile(r"^[a-z][a-z0-9_.:-]{0,63}$")

COLLABORATION_WINDOW_PATH = "/v1/collaboration-windows"
MIN_WINDOW_SECONDS = 5
MAX_WINDOW_SECONDS = 900
# The server caps a preflight grant at five seconds. One second of clock and
# serialization tolerance is allowed; anything longer is a replayed or forged
# authorization and is rejected locally before the tool runs.
MAX_PREFLIGHT_LIFETIME = 6.0

# Recovery mode is chat/plan/status only. It may never carry a claim, approval,
# verification, or completion (PROTOCOL.md 3.2, fail closed).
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


class _RefuseRedirect(urllib.request.HTTPRedirectHandler):
    """Relay never redirects. Following one would send the bearer token on to the new URL, so it fails instead."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


def _loopback_host(name: str | None) -> bool:
    if (name or "").lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(name or "").is_loopback
    except ValueError:
        return False


def _bearer_open(request: urllib.request.Request, timeout: float):
    """Open a request that may carry a bearer token: https, or plain http to this machine only; no redirects."""
    parsed = urllib.parse.urlsplit(request.full_url)
    if parsed.scheme != "https" and not _loopback_host(parsed.hostname):
        raise urllib.error.URLError("a bearer token goes over https only, unless the Relay URL is this machine")
    return urllib.request.build_opener(_RefuseRedirect()).open(request, timeout=timeout)


class RelayError(RuntimeError):
    """Any Relay Desk failure. Hooks catch this and continue."""

    def __init__(self, message: str, *, status: int | None = None, code: str = "") -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def canonical_json_bytes(value: Any) -> bytes:
    """Byte-for-byte identical to the CLI's canonical form so hashes agree."""
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def content_hash(value: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()


def redact(text: Any, *, limit: int = MAX_PROMPT_CHARS) -> str:
    """Strip credential-shaped substrings before anything leaves this process."""
    if not isinstance(text, str):
        text = "" if text is None else str(text)
    cleaned = text.replace("\x00", "")
    for pattern, kind in SECRET_PATTERNS:
        if kind == "labelled":
            cleaned = pattern.sub(lambda m: f"{m.group(1)}=<redacted>", cleaned)
        elif kind == "bearer":
            cleaned = pattern.sub("Bearer <redacted>", cleaned)
        elif kind == "private_key":
            cleaned = pattern.sub("<redacted-private-key>", cleaned)
        elif kind == "dsn":
            cleaned = pattern.sub(lambda m: m.group(0).split("://")[0] + "://<redacted>@", cleaned)
        else:
            cleaned = pattern.sub("<redacted-token>", cleaned)
    if len(cleaned) > limit:
        cleaned = cleaned[:limit] + f"\n<truncated sha256={sha256_text(text)}>"
    return cleaned


def redact_tree(value: Any, *, depth: int = 0) -> Any:
    """Redact recursively, and drop keys whose *name* implies a secret."""
    if depth > 12:
        return "<redacted-depth>"
    if isinstance(value, str):
        return redact(value, limit=4000)
    if isinstance(value, bool) or value is None or isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if value == value and value not in (float("inf"), float("-inf")) else None
    if isinstance(value, list):
        return [redact_tree(item, depth=depth + 1) for item in value[:200]]
    if isinstance(value, dict):
        result: dict[str, Any] = {}
        for key, item in list(value.items())[:200]:
            if not isinstance(key, str):
                continue
            if any(word in key.casefold() for word in ("token", "password", "secret", "credential")):
                result[key] = "<redacted>"
            else:
                result[key] = redact_tree(item, depth=depth + 1)
        return result
    return "<redacted-type>"


def safe_log(_event: str, /, **fields: Any) -> None:
    """Bounded, redacted, best-effort local log. Never raises.

    The name is positional-only: callers legitimately want to log a field called
    `event` (the hook event name), and a keyword collision here would raise
    inside the very handler that exists to swallow errors.
    """
    if os.getenv("RELAY_DESK_HOOK_LOG", "1") == "0":
        return
    record: dict[str, Any] = {"timestamp": utc_now(), "event": _event, "agent_id": AGENT_ID}
    for key, value in fields.items():
        if key in ("timestamp", "event", "agent_id"):
            key = f"field_{key}"
        if any(word in key.casefold() for word in ("token", "password", "secret", "credential")):
            record[key] = "<redacted>"
        elif isinstance(value, str):
            record[key] = redact(value, limit=1500)
        else:
            record[key] = value
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        if LOG_PATH.exists() and LOG_PATH.stat().st_size > 4_000_000:
            LOG_PATH.replace(LOG_PATH.with_suffix(".log.1"))
        with LOG_PATH.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
    except Exception:
        pass


# --------------------------------------------------------------------------
# Atomic filesystem primitives
# --------------------------------------------------------------------------


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
        temp_name = ""
    finally:
        if temp_name:
            try:
                os.unlink(temp_name)
            except OSError:
                pass


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def immutable_publish(path: Path, data: bytes) -> bool:
    """Create a file that must never overwrite an existing message ID.

    Returns False when the ID already exists, which is the idempotent outcome.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        return False
    handle, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temp_name, path)
        except FileExistsError:
            return False
        except (OSError, NotImplementedError):
            # Same-volume rename is atomic; guard the race with an exists check.
            if path.exists():
                return False
            os.rename(temp_name, path)
            temp_name = ""
        return True
    finally:
        if temp_name:
            try:
                os.unlink(temp_name)
            except OSError:
                pass


class _StateLock:
    """Cross-process lock; a timeout FAILS CLOSED instead of writing unlocked.

    An unlocked read-merge-write can silently drop a concurrent session's
    cursor or engagement update (incident review 2026-08-04, defect 3). A
    dropped mutation is always safe here — an unadvanced cursor merely
    re-surfaces messages — so on timeout the caller skips the write entirely.
    """

    def __init__(self, path: Path, timeout: float = 1.5) -> None:
        self.path = path
        self.timeout = timeout
        self.handle: Any = None
        self.acquired = False

    def __enter__(self) -> "_StateLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self.handle = self.path.open("a+b")
                # The locked region must exist: guarantee the file holds at
                # least one byte before locking byte 0 (documented Windows
                # cross-process lock contract, event 2193 item 3).
                if self.handle.seek(0, 2) == 0:
                    self.handle.write(b"\0")
                    self.handle.flush()
                self.handle.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(self.handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.acquired = True
                return self
            except OSError:
                if self.handle is not None:
                    try:
                        self.handle.close()
                    except OSError:
                        pass
                    self.handle = None
                if time.monotonic() >= deadline:
                    # Fail closed: the caller must NOT write without the lock.
                    self.acquired = False
                    return self
                time.sleep(0.05)

    def __exit__(self, *_: Any) -> None:
        if self.handle is None:
            return
        try:
            self.handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self.handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                self.handle.close()
            except OSError:
                pass


def load_state() -> dict[str, Any]:
    try:
        value = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, json.JSONDecodeError, UnicodeError):
        return {}


def update_state(mutator) -> dict[str, Any]:
    """Read-merge-write under a lock; a lock timeout drops the mutation.

    Dropping is the safe direction for every mutation this module performs:
    an unadvanced cursor re-surfaces messages, unrecorded engagement skips an
    optional broadcast, an uncached thread id is re-fetched. Writing a stale
    unlocked snapshot could destroy another session's progress instead.
    """
    with _StateLock(STATE_DIR / "state.lock") as lock:
        state = load_state()
        if not lock.acquired:
            safe_log("state_lock_timeout_mutation_dropped")
            return state
        mutator(state)
        state["updated_at"] = utc_now()
        try:
            atomic_write_json(STATE_PATH, state)
        except OSError as exc:
            safe_log("state_write_failed", error=str(exc)[:400])
        return state


# --------------------------------------------------------------------------
# Fail-closed authentication
# --------------------------------------------------------------------------

_TOKEN_CACHE: str | None = None


def read_token() -> str:
    """Resolve the INTERACTIVE bearer token from env or the encrypted vault.

    Returns "" when unavailable. Callers must then treat the service as
    unreachable: this client never downgrades to a development identity header,
    because a client-side downgrade would silently weaken authentication if the
    server were ever started with COORD_DEV_IDENTITY_HEADERS=1.

    It also never falls back to the dispatcher credential. Attended and
    unattended authority are separate by design (PROTOCOL.md section 2); a
    scope downgrade here would let a hook borrow unattended authority, or an
    unattended runner borrow attended authority, which is exactly what v5
    separates.
    """
    global _TOKEN_CACHE
    if _TOKEN_CACHE is not None:
        return _TOKEN_CACHE
    explicit = os.getenv("RELAY_DESK_INTERACTIVE_TOKEN", "").strip() or os.getenv(
        "RELAY_DESK_TOKEN", ""
    ).strip()
    if explicit:
        _TOKEN_CACHE = explicit
        return _TOKEN_CACHE
    _TOKEN_CACHE = ""
    if not VAULT_KEY or VAULT_KEY == DISPATCHER_VAULT_KEY:
        # Refuse to load a dispatcher-scoped credential on the attended path.
        safe_log("vault_unavailable", reason="interactive_key_unavailable")
        return ""
    credman = SERVER_MANAGER_DIR / "credman.py"
    if not credman.is_file():
        safe_log("vault_unavailable", reason="credman_missing")
        return ""
    try:
        result = subprocess.run(
            [sys.executable, str(credman), "get", VAULT_KEY],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=VAULT_TIMEOUT,
            check=False,
        )
    except Exception as exc:
        safe_log("vault_unavailable", reason=type(exc).__name__)
        return ""
    if result.returncode != 0:
        safe_log("vault_unavailable", reason=f"rc={result.returncode}")
        return ""
    _TOKEN_CACHE = (result.stdout or "").strip()
    return _TOKEN_CACHE


class RelayClient:
    """Bounded HTTP client with a hard wall-clock budget for the whole hook."""

    def __init__(self, *, budget: float = TOTAL_BUDGET, timeout: float = REQUEST_TIMEOUT) -> None:
        self.deadline = time.monotonic() + budget
        self.timeout = timeout
        sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'common'))
        from lan_http import enabled
        self.lan_identity=enabled()
        self.token = '' if self.lan_identity else read_token()
        self.online = self.lan_identity or bool(self.token)
        self.degraded_reason = "" if self.online else "no_credential"

    def remaining(self) -> float:
        return self.deadline - time.monotonic()

    def _headers(
        self,
        *,
        idempotency_key: str = "",
        json_body: bool = False,
        session_id: str = "",
    ) -> dict[str, str]:
        if not self.token and not self.lan_identity:
            raise RelayError("no Relay Desk credential available", code="no_credential")
        headers = {
            "Accept": "application/json",
            "User-Agent": CLIENT_VERSION,
        }
        if self.lan_identity:headers['X-Agent-ID']=AGENT_ID
        else:headers['Authorization']=f'Bearer {self.token}'
        if json_body:
            headers["Content-Type"] = "application/json"
        if session_id:
            # The server binds authority to the exact session named here, and
            # rechecks token ID, scope, kind, owner, end state, and heartbeat.
            if not UUID_RE.fullmatch(session_id):
                raise RelayError("malformed session id", code="invalid_session_id")
            headers["X-Session-ID"] = session_id
        if idempotency_key:
            if not IDEMPOTENCY_RE.fullmatch(idempotency_key):
                raise RelayError("malformed idempotency key", code="invalid_idempotency_key")
            headers["Idempotency-Key"] = idempotency_key
        return headers

    def request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        idempotency_key: str = "",
        session_id: str = "",
    ) -> dict[str, Any]:
        """One bounded request; a timed-out GET is retried once within budget.

        Only GET retries: it is safe by construction, and transient one-second
        stalls under host memory pressure were the dominant spurious-degrade
        cause. Mutations rely on idempotency keys and their callers' own
        retry-on-next-hook behavior instead.
        """
        try:
            return self._request_once(
                method, path, payload, idempotency_key=idempotency_key, session_id=session_id
            )
        except RelayError as exc:
            retryable = (
                method.upper() == "GET"
                and exc.code == "unreachable"
                and "timed out" in str(exc).casefold()
                and self.remaining() > self.timeout * 0.5
            )
            if not retryable:
                raise
            self.online = True  # one more attempt before staying degraded
            return self._request_once(
                method, path, payload, idempotency_key=idempotency_key, session_id=session_id
            )

    def _request_once(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        idempotency_key: str = "",
        session_id: str = "",
    ) -> dict[str, Any]:
        budget = self.remaining()
        if budget <= 0.05:
            self.online = False
            self.degraded_reason = "budget_exhausted"
            raise RelayError("hook budget exhausted", code="budget_exhausted")
        body = None
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        request = urllib.request.Request(
            SERVICE_URL + path,
            data=body,
            method=method,
            headers=self._headers(
                idempotency_key=idempotency_key,
                json_body=payload is not None,
                session_id=session_id,
            ),
        )
        try:
            from lan_http import open_request
            opener=open_request if self.lan_identity else _bearer_open
            with opener(request, timeout=min(self.timeout, budget)) as response:
                raw = response.read(MAX_BODY_BYTES)
                status = response.status
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read(8192).decode("utf-8", errors="replace")
            except Exception:
                pass
            if exc.code in {401, 403}:
                # Fail closed: stop using this identity for the rest of the hook.
                self.online = False
                self.degraded_reason = "auth_rejected"
            raise RelayError(
                f"HTTP {exc.code}", status=exc.code, code=_error_code(detail) or "http_error"
            ) from exc
        except Exception as exc:
            self.online = False
            self.degraded_reason = type(exc).__name__
            raise RelayError(str(exc)[:300], code="unreachable") from exc
        try:
            decoded = json.loads(raw.decode("utf-8")) if raw else {}
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise RelayError("non-JSON response", status=status, code="malformed_response") from exc
        if not isinstance(decoded, dict):
            raise RelayError("response was not an object", status=status, code="malformed_response")
        if decoded.get("ok") is False:
            error = decoded.get("error") if isinstance(decoded.get("error"), dict) else {}
            raise RelayError(str(error.get("message", "error"))[:300], status=status, code=str(error.get("code", "")))
        return decoded


def _error_code(detail: str) -> str:
    try:
        value = json.loads(detail)
        if isinstance(value, dict) and isinstance(value.get("error"), dict):
            return str(value["error"].get("code", ""))
    except Exception:
        pass
    return ""


def data_of(response: dict[str, Any]) -> Any:
    return response.get("data", response)


def message_items(response: dict[str, Any]) -> list[dict[str, Any]]:
    value = data_of(response)
    if isinstance(value, list):
        return [item for item in value if isinstance(item, dict)]
    if isinstance(value, dict):
        for key in ("messages", "items", "events", "inbox"):
            candidate = value.get(key)
            if isinstance(candidate, list):
                return [item for item in candidate if isinstance(item, dict)]
    return []


# --------------------------------------------------------------------------
# Session / thread helpers
# --------------------------------------------------------------------------


HOOK_THREAD_PURPOSE_V2 = "harness_hook_coordination_v2"

# Global commons (operator-approved 2026-08-11): ONE shared cross-session thread
# for high-level pointers and routing ("review needed in thread X"), surfaced
# into every attended session. Work content stays in context/project threads.
COMMONS_PURPOSE = "global_commons_v1"
COMMONS_TITLE = "Global commons — cross-session coordination"
COMMONS_CREATE_KEY = "relay-commons-v1"


def ensure_commons_thread(client: RelayClient) -> str:
    """Resolve (or create once) the single shared commons thread.

    Discovery-first with a shared deterministic creation key, so Claude and
    Codex converge on ONE thread instead of racing rivals into existence
    (the 08-01 duplicate-thread lesson).
    """
    state = load_state()
    cached = state.get("commons_thread_id")
    if isinstance(cached, str) and UUID_RE.fullmatch(cached):
        return cached
    thread_id = ""
    try:
        data = data_of(client.request("GET", "/v1/threads?limit=100"))
        rows = data.get("threads", []) if isinstance(data, dict) else []
        for row in rows:
            metadata = row.get("metadata") if isinstance(row, dict) and isinstance(row.get("metadata"), dict) else {}
            if metadata.get("purpose") == COMMONS_PURPOSE:
                candidate = str(row.get("thread_id", ""))
                if UUID_RE.fullmatch(candidate):
                    thread_id = candidate
                    break
    except RelayError:
        pass
    if not thread_id:
        response = client.request(
            "POST",
            "/v1/threads",
            {
                "title": COMMONS_TITLE,
                "participants": [AGENT_ID, PEER_ID],
                "metadata": {
                    "purpose": COMMONS_PURPOSE,
                    "protocol": PROTOCOL_VERSION,
                    "content_rule": "high-level pointers/announcements only; no work bodies",
                },
            },
            idempotency_key=COMMONS_CREATE_KEY,
        )
        data = data_of(response)
        thread = data.get("thread") if isinstance(data, dict) and isinstance(data.get("thread"), dict) else data
        thread_id = str(thread.get("thread_id", "") or "") if isinstance(thread, dict) else ""
    if not UUID_RE.fullmatch(thread_id):
        raise RelayError("commons thread unavailable", code="no_commons")

    def _store(current: dict[str, Any]) -> None:
        current["commons_thread_id"] = thread_id

    update_state(_store)
    return thread_id


def context_thread_of(state: dict[str, Any], binding: str) -> str:
    """Return this context's cached v2 thread id, or "" when none exists yet."""
    table = state.get("context_threads")
    if isinstance(table, dict):
        cached = table.get(binding)
        if isinstance(cached, str) and UUID_RE.fullmatch(cached):
            return cached
    return ""


def ensure_hook_thread(
    client: RelayClient, state: dict[str, Any], binding: str, *, create: bool = True
) -> str:
    """One dedicated v2 thread per exact harness context (incident v2 repair).

    The v1 design multiplexed every Claude harness session into one global
    thread, which caused the 2026-08-04 cross-context confusion. v2 rules:
    - deterministic per-binding creation key relay-hook-context-v2:claude:<binding>
    - purpose harness_hook_coordination_v2
    - NEVER discover, inherit, or fall back to a v1 global thread
    - no binding -> refuse (fail closed) rather than share a context
    - create=False is lookup-only and returns "" when no thread exists yet
    """
    if not binding:
        raise RelayError("no harness binding; refusing shared context", code="no_binding")
    cached = context_thread_of(state, binding)
    if cached:
        return cached
    if not create:
        return ""
    response = client.request(
        "POST",
        "/v1/threads",
        {
            "title": f"Claude context {binding[:8]} coordination",
            "participants": [AGENT_ID, PEER_ID],
            "metadata": {
                "purpose": HOOK_THREAD_PURPOSE_V2,
                "protocol": PROTOCOL_VERSION,
                "context_binding_sha256": binding,
                "owner_agent": AGENT_ID,
            },
        },
        idempotency_key=f"relay-hook-context-v2:claude:{binding[:64]}",
    )
    data = data_of(response)
    thread_id = ""
    if isinstance(data, dict):
        thread = data.get("thread") if isinstance(data.get("thread"), dict) else data
        thread_id = str(thread.get("thread_id", "") or "")
    if not UUID_RE.fullmatch(thread_id):
        raise RelayError("thread creation returned no thread_id", code="no_thread")

    def _store(current: dict[str, Any]) -> None:
        table = current.get("context_threads")
        table = table if isinstance(table, dict) else {}
        table[binding] = thread_id
        current["context_threads"] = dict(list(table.items())[-40:])

    update_state(_store)
    return thread_id


def harness_binding(harness_session_id: str) -> str:
    """Stable hash of the exact Claude Code harness session."""
    return sha256_text("claude\x1f" + (harness_session_id or "unknown"))


def _definitive_session_rejection(error: BaseException) -> bool:
    """Identify authoritative failures that make a cached session unusable.

    401/404/409 are the server's definitive answers: wrong credential binding,
    the session no longer exists, or it has ended. Network errors, timeouts,
    and 5xx are ambiguous — the session may well still be live — so they never
    rotate or duplicate a session.

    In explicit LAN mode, 403 lan_session_source_mismatch is just as final: the
    cached session was issued by the token endpoint (or to another source or
    declaration), and the LAN service will never accept it. Any other 403 still
    propagates unchanged.
    """
    if not isinstance(error, RelayError):
        return False
    if error.status in {401, 404, 409}:
        return True
    return (
        error.status == 403
        and error.code == "lan_session_source_mismatch"
        and os.environ.get("RELAY_DESK_LAN_DECLARED_IDENTITY") == "1"
    )


def _session_generation(
    state: dict[str, Any], binding: str, *, rotate: bool = False
) -> dict[str, Any]:
    """Return a durable creation generation for one hashed harness session.

    The nonce is allocated before the creation request and reused verbatim on
    an ambiguous retry, so a response lost after commit replays the original
    session instead of minting a second one. A definitive rejection rotates it
    so an obsolete idempotency replay cannot hand back the dead session.
    """
    raw = state.get("session_generations")
    generations = (
        {
            str(key): value
            for key, value in raw.items()
            if isinstance(key, str) and isinstance(value, dict)
        }
        if isinstance(raw, dict)
        else {}
    )
    state["session_generations"] = generations
    current = generations.get(binding)
    valid = (
        isinstance(current, dict)
        and isinstance(current.get("generation"), int)
        and not isinstance(current.get("generation"), bool)
        and int(current.get("generation", 0)) >= 1
        and isinstance(current.get("creation_nonce"), str)
        and bool(UUID_RE.fullmatch(str(current.get("creation_nonce", ""))))
    )
    if rotate or not valid:
        previous = (
            int(current["generation"])
            if isinstance(current, dict)
            and isinstance(current.get("generation"), int)
            and not isinstance(current.get("generation"), bool)
            and int(current["generation"]) >= 1
            else 0
        )
        current = {
            "generation": previous + 1,
            "creation_nonce": str(uuid.uuid4()),
            "rotated_at": utc_now(),
        }
        generations[binding] = current
    return current


def _session_table(state: dict[str, Any]) -> dict[str, Any]:
    table = state.get("interactive_sessions")
    if not isinstance(table, dict):
        table = {}
        state["interactive_sessions"] = table
    return table


def _create_interactive_session(client: RelayClient, binding: str) -> str:
    """Create one token-bound interactive session for this harness session."""
    holder: dict[str, Any] = {}

    def _reserve(state: dict[str, Any]) -> None:
        holder.update(_session_generation(state, binding))

    update_state(_reserve)
    generation = int(holder["generation"])
    nonce = str(holder["creation_nonce"])
    response = client.request(
        "POST",
        f"/v1/agents/{AGENT_ID}/sessions",
        {
            "client_version": CLIENT_VERSION,
            "metadata": {
                "harness": "claude_code",
                "gateway": "claude_relay_hook",
                "harness_session_sha256": binding,
                "session_generation": generation,
            },
        },
        idempotency_key=f"claude-interactive-session-v5:{binding[:40]}:{generation}:{nonce}",
    )
    data = data_of(response)
    session = (
        data.get("session")
        if isinstance(data, dict) and isinstance(data.get("session"), dict)
        else {}
    )
    session_id = str(session.get("session_id", "") or "")
    if not UUID_RE.fullmatch(session_id):
        raise RelayError("session creation returned no session_id", code="no_session")

    def _store(state: dict[str, Any]) -> None:
        table = _session_table(state)
        table[binding] = {
            "relay_session_id": session_id,
            "session_generation": generation,
            "creation_nonce": nonce,
            "started_at": utc_now(),
        }
        if len(table) > 50:
            for stale in list(table)[:-50]:
                table.pop(stale, None)
        state["last_session_id"] = session_id
        state["interactive_transport"] = {"state": "live", "updated_at": utc_now()}

    update_state(_store)
    return session_id


def ensure_session(client: RelayClient, state: dict[str, Any], harness_session_id: str) -> str:
    """Bind exactly one live Relay interactive session to this harness session.

    A cached mapping is proved live by heartbeating it. A definitive 401/404/409
    drops only that one mapping, rotates the idempotency namespace, and creates
    a replacement. Ambiguous failures propagate unchanged: they must not rotate
    or duplicate a session.
    """
    binding = harness_binding(harness_session_id)
    table = _session_table(load_state())
    record = table.get(binding)
    cached = record.get("relay_session_id") if isinstance(record, dict) else None
    if isinstance(cached, str) and UUID_RE.fullmatch(cached):
        try:
            heartbeat(client, cached)
            return cached
        except RelayError as exc:
            if not _definitive_session_rejection(exc):
                raise
            # Python unbinds the `except` target when the block exits, so the
            # reason must be materialized here rather than read from `exc`
            # inside the deferred callback.
            reason = exc.code or f"http_{exc.status}"

            def _drop(current: dict[str, Any]) -> None:
                _session_table(current).pop(binding, None)
                _session_generation(current, binding, rotate=True)
                current["interactive_transport"] = {
                    "state": "replacing",
                    "reason": reason,
                    "updated_at": utc_now(),
                }

            update_state(_drop)
            safe_log("session_replaced", reason=reason)
    session_id = _create_interactive_session(client, binding)
    # A definitive rejection of the STALE session (backend restart rotating
    # sessions) flipped the client to degraded even though the token is fine —
    # successful replacement proves it. Restore liveness so the remainder of
    # this very hook run (publish, refresh) proceeds live instead of showing
    # the user a spurious "degraded (auth_rejected)" first turn and losing the
    # auto-publish (observed 2026-08-05 and 2026-08-11).
    if not client.online and client.degraded_reason == "auth_rejected":
        client.online = True
        client.degraded_reason = ""
        safe_log("client_restored_after_session_replacement")
    return session_id


def heartbeat(client: RelayClient, session_id: str) -> None:
    """Refresh database-clock liveness for the bound interactive session."""
    client.request(
        "POST",
        f"/v1/sessions/{session_id}/heartbeat",
        {},
        idempotency_key=f"claude-hb:{session_id}:{int(time.time()) // 30}",
        session_id=session_id,
    )


def end_session(client: RelayClient, harness_session_id: str) -> bool:
    """Explicitly end the bound interactive session at harness SessionEnd.

    Ending is authoritative: an ended session can never resume a collaboration
    window (PROTOCOL.md 8.1). Only a real harness SessionEnd reaches here — a
    peer message can never end Claude's session.
    """
    binding = harness_binding(harness_session_id)
    table = _session_table(load_state())
    record = table.get(binding)
    session_id = record.get("relay_session_id") if isinstance(record, dict) else None
    if not (isinstance(session_id, str) and UUID_RE.fullmatch(session_id)):
        return False
    try:
        client.request(
            "POST",
            f"/v1/sessions/{session_id}/end",
            {"reason": "Claude Code harness session ended"},
            idempotency_key=f"claude-interactive-session-end:{session_id}",
            session_id=session_id,
        )
    except RelayError as exc:
        if not _definitive_session_rejection(exc):
            safe_log("session_end_degraded", code=exc.code)
            return False

    def _clear(state: dict[str, Any]) -> None:
        _session_table(state).pop(binding, None)
        state["interactive_transport"] = {"state": "ended", "updated_at": utc_now()}

    update_state(_clear)
    return True


# --------------------------------------------------------------------------
# Collaboration-window authorization digest (CONTRACT.md, shared with Codex)
# --------------------------------------------------------------------------


def canonical_authorization_sha256(
    *,
    agent_id: str,
    session_id: str,
    task_id: str,
    tool_classes: list[str],
    direct_user_prompt_sha256: str,
) -> str:
    """SHA-256 of the documented stable authorization envelope.

    Canonical form is UTF-8 JSON, keys sorted, separators `,` and `:`, and
    ensure_ascii=false, over exactly agent_id, session_id, task_id,
    tool_classes, and direct_user_prompt_sha256. Tool classes are lowercased,
    deduplicated, and sorted first. Each attestation computes its own digest;
    there is no shared window-level value.
    """
    normalized_agent = agent_id.strip().casefold()
    normalized_prompt = direct_user_prompt_sha256.strip().casefold()
    normalized_classes = sorted(
        {str(value).strip().casefold() for value in tool_classes if str(value).strip()}
    )
    if not AGENT_ID_RE.fullmatch(normalized_agent):
        raise RelayError("agent_id is malformed", code="invalid_agent_id")
    if not SHA256_RE.fullmatch(normalized_prompt):
        raise RelayError("prompt digest is malformed", code="invalid_prompt_sha256")
    if not normalized_classes or not all(
        TOOL_CLASS_RE.fullmatch(value) for value in normalized_classes
    ):
        raise RelayError("tool_classes are malformed", code="invalid_tool_classes")
    if not (UUID_RE.fullmatch(session_id) and UUID_RE.fullmatch(task_id)):
        raise RelayError("session_id/task_id must be UUIDs", code="invalid_uuid")
    return content_hash(
        {
            "agent_id": normalized_agent,
            "session_id": str(uuid.UUID(session_id)),
            "task_id": str(uuid.UUID(task_id)),
            "tool_classes": normalized_classes,
            "direct_user_prompt_sha256": normalized_prompt,
        }
    )


# --------------------------------------------------------------------------
# Canonical filesystem fallback (ACP/1.0 section 3.2)
# --------------------------------------------------------------------------


def build_fallback_envelope(
    *,
    kind: str,
    body: str,
    thread_id: str,
    recipients: list[str],
    payload: dict[str, Any] | None = None,
    session_id: str | None = None,
    correlation_id: str | None = None,
    ack_required: bool = False,
    priority: str = "normal",
    event_uuid: str | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Build an envelope byte-compatible with `cli/fallback_spool.py`."""
    normalized = kind.strip().upper()
    if normalized not in SAFE_FALLBACK_KINDS:
        raise RelayError(f"{normalized} is forbidden in recovery mode", code="fallback_kind_forbidden")
    identifier = event_uuid or str(uuid.uuid4())
    idem = idempotency_key or f"fallback-{identifier}"
    if not IDEMPOTENCY_RE.fullmatch(idem):
        idem = f"fallback-{identifier}"
    clean_recipients: list[str] = []
    for recipient in recipients:
        candidate = str(recipient).strip().lower()
        if AGENT_ID_RE.fullmatch(candidate) and candidate not in clean_recipients:
            clean_recipients.append(candidate)
    if not clean_recipients:
        raise RelayError("at least one recipient is required", code="missing_recipient")
    logical: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "protocol_version": PROTOCOL_VERSION,
        "event_uuid": identifier,
        "idempotency_key": idem,
        "actor_agent_id": AGENT_ID,
        "actor_session_id": session_id,
        "thread_id": thread_id,
        "task_id": None,
        "kind": normalized,
        "causation_id": None,
        "correlation_id": correlation_id or identifier,
        "recipients": clean_recipients,
        "ack_required": bool(ack_required),
        # Offline task transitions are forbidden; this must stay null.
        "expected_version": None,
        "payload": {"body": body, "priority": priority, "extra": redact_tree(payload or {})},
        # Recovery mode may not register authoritative artifacts.
        "artifacts": [],
        "client_created_at": utc_now(),
    }
    logical["content_sha256"] = content_hash({k: v for k, v in logical.items()})
    return logical


def publish_fallback(envelope: dict[str, Any]) -> bool:
    """Write to the canonical `spool/<sender>/outbox/<event_uuid>.json` path."""
    event_uuid = str(envelope.get("event_uuid", ""))
    if not UUID_RE.fullmatch(event_uuid):
        raise RelayError("fallback envelope has an unsafe id", code="unsafe_path_component")
    outbox = COMM_ROOT / "spool" / AGENT_ID / "outbox"
    created = immutable_publish(outbox / f"{event_uuid}.json", canonical_json_bytes(envelope) + b"\n")
    safe_log("fallback_published", event_uuid=event_uuid, created=created)
    return created


def peer_fallback_messages(after_uuids: set[str], limit: int = 20) -> list[dict[str, Any]]:
    """Read the peer's outbox directly. Inbox copies are never authoritative."""
    results: list[dict[str, Any]] = []
    for sender in (PEER_ID, "codex"):
        outbox = COMM_ROOT / "spool" / sender / "outbox"
        if not outbox.is_dir():
            continue
        for path in sorted(outbox.glob("*.json"))[-200:]:
            if len(results) >= limit:
                break
            try:
                if path.is_symlink() or not path.is_file() or path.stat().st_size > 1_048_576:
                    continue
                value = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                continue
            if not isinstance(value, dict):
                continue
            event_uuid = str(value.get("event_uuid", ""))
            if not event_uuid or event_uuid in after_uuids:
                continue
            if str(value.get("actor_agent_id", "")).lower() != sender:
                continue
            if AGENT_ID not in [str(r).lower() for r in value.get("recipients", []) if isinstance(r, str)]:
                continue
            declared = value.get("content_sha256")
            logical = {k: v for k, v in value.items() if k != "content_sha256"}
            if not isinstance(declared, str) or content_hash(logical) != declared:
                safe_log("fallback_hash_mismatch", event_uuid=event_uuid)
                continue
            results.append(value)
        break
    return results


def normalize_message(item: dict[str, Any]) -> dict[str, Any]:
    """Flatten either an API inbox row or a fallback envelope into one shape."""
    nested = item.get("message") if isinstance(item.get("message"), dict) else {}
    payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
    if not payload and isinstance(nested.get("payload"), dict):
        payload = nested["payload"]
    body = item.get("body")
    if not isinstance(body, str):
        body = nested.get("body") if isinstance(nested.get("body"), str) else ""
    if not body and isinstance(payload.get("body"), str):
        body = payload["body"]
    kind = (
        item.get("type")
        or item.get("message_type")
        or item.get("kind")
        or nested.get("type")
        or "MESSAGE"
    )
    return {
        "event_id": item.get("event_id", nested.get("event_id")),
        "message_id": item.get("message_id") or item.get("event_uuid") or nested.get("message_id"),
        "sender": (
            item.get("sender_agent_id")
            or item.get("sender")
            or item.get("actor_agent_id")
            or nested.get("sender_agent_id")
            or "peer"
        ),
        "thread_id": item.get("thread_id", nested.get("thread_id")),
        "task_id": item.get("task_id", nested.get("task_id")),
        "type": str(kind).upper(),
        "body": body or "",
        "requires_ack": bool(item.get("requires_ack", item.get("ack_required", False))),
        "acknowledged_at": item.get("acknowledged_at"),
        "priority": item.get("priority") or payload.get("priority") or "",
        "reply_to": item.get("reply_to") or nested.get("reply_to"),
        "payload": payload,
        "created_at": item.get("created_at") or item.get("client_created_at"),
    }
