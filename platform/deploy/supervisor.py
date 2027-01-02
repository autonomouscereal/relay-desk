#!/usr/bin/env python3
"""Keep coordd and the unattended harness dispatcher running on Windows."""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def _bounded_env_integer(
    name: str, default: int, minimum: int, maximum: int
) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if minimum <= value <= maximum else default


PLATFORM_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = PLATFORM_ROOT / "runtime"
LOG_ROOT = RUNTIME_ROOT / "logs"
STOP_MARKER = RUNTIME_ROOT / "SUPERVISOR_STOP"
LOG_MAX_BYTES = _bounded_env_integer(
    "RELAY_LOG_MAX_BYTES", 16_777_216, 1_048_576, 1_073_741_824
)
LOG_BACKUP_COUNT = _bounded_env_integer("RELAY_LOG_BACKUP_COUNT", 5, 1, 20)
HEALTH_INTERVAL = _bounded_env_integer("RELAY_HEALTH_INTERVAL_SECONDS", 10, 2, 60)
HEALTH_TIMEOUT = _bounded_env_integer("RELAY_HEALTH_TIMEOUT_SECONDS", 3, 1, 10)
HEALTH_STARTUP_GRACE = _bounded_env_integer("RELAY_HEALTH_STARTUP_GRACE_SECONDS", 90, 5, 300)
HEALTH_FAILURE_THRESHOLD = _bounded_env_integer("RELAY_HEALTH_FAILURE_THRESHOLD", 3, 2, 10)
HEALTH_RESTART_COOLDOWN = _bounded_env_integer("RELAY_HEALTH_RESTART_COOLDOWN_SECONDS", 60, 30, 600)
READY_BASE_INTERVAL = _bounded_env_integer("RELAY_READY_INTERVAL_SECONDS", 30, 5, 300)
READY_MAX_INTERVAL = _bounded_env_integer("RELAY_READY_MAX_INTERVAL_SECONDS", 300, 30, 3600)
SERVER_MANAGER_DIR = Path(
    os.getenv("SERVER_MANAGER_SKILL_DIR", str(Path.home() / ".agents" / "skills" / "server-manager"))
)
SERVERS_PATH = Path(
    os.getenv("SERVER_MANAGER_CONFIG", str(SERVER_MANAGER_DIR / "servers.json"))
)


def utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def read_vault_secret(key: str) -> str:
    credman = SERVER_MANAGER_DIR / "credman.py"
    if not credman.is_file():
        raise RuntimeError(f"credential manager not found: {credman}")
    result = subprocess.run(
        [sys.executable, str(credman), "get", key],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode != 0 or not result.stdout.strip():
        raise RuntimeError(f"vault key is unavailable: {key}")
    return result.stdout.strip()


def database_host() -> str:
    explicit = os.getenv("RELAY_DB_HOST", "").strip()
    if explicit:
        return explicit
    value = json.loads(SERVERS_PATH.read_text(encoding="utf-8"))
    servers = value.get("servers") if isinstance(value, dict) else None
    key = os.getenv("RELAY_DB_SERVER_KEY", "ai").strip() or "ai"
    record = servers.get(key) if isinstance(servers, dict) else None
    host = record.get("host") if isinstance(record, dict) else None
    if not isinstance(host, str) or not host.strip():
        raise RuntimeError(f"server-manager host is unavailable for key: {key}")
    return host.strip()


_SERVICE_SECRET_ENVIRONMENT = frozenset(
    {
        "COORD_DATABASE_DSN",
        "COORD_ADMIN_TOKEN",
        "COORD_TOKEN_DERIVATION_SECRET",
    }
)


def _without_service_secrets(source: dict[str, str] | None = None) -> dict[str, str]:
    """Copy an environment without coordd-only bootstrap material.

    Environment keys are case-insensitive on Windows, so compare normalized
    names even when a caller supplied oddly-cased keys.
    """

    inherited = os.environ if source is None else source
    return {
        key: value
        for key, value in inherited.items()
        if key.upper() not in _SERVICE_SECRET_ENVIRONMENT
    }


def service_environment() -> dict[str, str]:
    """Build the coordd environment, including its three private secrets."""

    environment = _without_service_secrets()
    password = read_vault_secret(os.getenv("RELAY_DB_PASSWORD_VAULT_KEY", "agent_memory_pg"))
    admin_token = read_vault_secret(
        os.getenv("RELAY_ADMIN_TOKEN_VAULT_KEY", "agent_coordination_admin")
    )
    derivation_secret = read_vault_secret(
        os.getenv(
            "RELAY_TOKEN_DERIVATION_VAULT_KEY",
            "agent_coordination_token_derivation",
        )
    )
    host = database_host()
    port = int(os.getenv("RELAY_DB_PORT", "25490"))
    database = os.getenv("RELAY_DB_NAME", "agent_memory")
    user = os.getenv("RELAY_DB_USER", "agent_memory")
    quote = urllib.parse.quote
    dsn = (
        f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}@"
        f"{host}:{port}/{quote(database, safe='')}"
    )
    environment.update(
        {
            "COORD_DATABASE_DSN": dsn,
            "COORD_ADMIN_TOKEN": admin_token,
            "COORD_TOKEN_DERIVATION_SECRET": derivation_secret,
            "COORD_HOST": os.getenv("RELAY_HTTP_HOST", "127.0.0.1"),
            "COORD_PORT": os.getenv("RELAY_HTTP_PORT", "27831"),
            "COORD_AUTO_MIGRATE": "1",
            "COORD_STATIC_DIR": str(PLATFORM_ROOT / "web" / "dist"),
            "COORD_DEV_IDENTITY_HEADERS": os.getenv(
                "RELAY_DEV_IDENTITY_HEADERS", "0"
            ),
            "PYTHONPATH": str(PLATFORM_ROOT),
            "PYTHONUNBUFFERED": "1",
            "RELAY_DESK_URL": "http://127.0.0.1:"
            + os.getenv("RELAY_HTTP_PORT", "27831"),
        }
    )
    return environment


def dispatcher_environment() -> dict[str, str]:
    """Build a dispatcher environment that cannot inherit coordd secrets."""

    environment = _without_service_secrets()
    environment.update(
        {
            "PYTHONPATH": str(PLATFORM_ROOT),
            "PYTHONUNBUFFERED": "1",
            "RELAY_DESK_URL": "http://127.0.0.1:"
            + os.getenv("RELAY_HTTP_PORT", "27831"),
        }
    )
    return environment


def safe_log(event: str, **fields: Any) -> None:
    LOG_ROOT.mkdir(parents=True, exist_ok=True)
    _rotate_log_file(LOG_ROOT / "supervisor.jsonl")
    record = {"timestamp": utc_now(), "event": event, **fields}
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
    with (LOG_ROOT / "supervisor.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(line)


def _rotate_log_file(path: Path) -> bool:
    """Rotate a closed oversized log into a bounded local history.

    Child logs are checked immediately before a new child opens them. The
    supervisor journal is opened per record, so it is safe to check on every
    write. Rotation failures are non-fatal; the service must still start.
    """

    try:
        if not path.is_file() or path.stat().st_size < LOG_MAX_BYTES:
            return False
        oldest = path.with_name(f"{path.name}.{LOG_BACKUP_COUNT}")
        oldest.unlink(missing_ok=True)
        for index in range(LOG_BACKUP_COUNT - 1, 0, -1):
            source = path.with_name(f"{path.name}.{index}")
            if source.exists():
                source.replace(path.with_name(f"{path.name}.{index + 1}"))
        path.replace(path.with_name(f"{path.name}.1"))
        return True
    except OSError:
        return False


def _probe_http_status(
    host: str, port: int, path: str, timeout: float
) -> tuple[int | None, str]:
    """Read only a bounded HTTP status line using one total deadline.

    Never follows redirects, uses environment proxies, sends credentials, or
    reads a response body.
    """

    host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
    deadline = time.monotonic() + timeout
    request_bytes = (
        f"GET {path} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    ).encode("ascii")

    def remaining() -> float:
        value = deadline - time.monotonic()
        if value <= 0:
            raise TimeoutError("probe deadline expired")
        return value

    try:
        with socket.create_connection((host, port), timeout=remaining()) as connection:
            connection.settimeout(remaining())
            connection.sendall(request_bytes)
            line = bytearray()
            while len(line) < 4096 and b"\n" not in line:
                connection.settimeout(remaining())
                chunk = connection.recv(min(512, 4096 - len(line)))
                if not chunk:
                    break
                line.extend(chunk)
            if b"\n" not in line:
                return None, "invalid_http_status"
            fields = bytes(line).split(b"\n", 1)[0].split()
            if (
                len(fields) >= 2
                and fields[0] in {b"HTTP/1.0", b"HTTP/1.1"}
                and len(fields[1]) == 3
                and fields[1].isdigit()
                and 100 <= int(fields[1]) <= 599
            ):
                status = int(fields[1])
                return status, "http_" + fields[1].decode("ascii")
            return None, "invalid_http_status"
    except OSError as exc:
        # Exception text may contain addresses or other environment details.
        return None, type(exc).__name__


def probe_http_liveness(host: str, port: int, timeout: float) -> tuple[bool, str]:
    """Check the HTTP listener, without authentication or database readiness.

    Any HTTP status proves that the listener and event loop are responding.
    The health route deliberately bypasses database reconnects.
    """

    status, reason = _probe_http_status(host, port, "/healthz", timeout)
    return status is not None, reason


def probe_http_readiness(host: str, port: int, timeout: float) -> tuple[bool, str]:
    """Observability-only /readyz check; never drives restarts."""

    status, reason = _probe_http_status(host, port, "/readyz", timeout)
    return status == 200, reason


class Child:
    def __init__(
        self, name: str, command: list[str], environment: dict[str, str],
        *, monitor_http: bool = False,
    ) -> None:
        self.name = name
        self.command = command
        self.environment = environment
        self.process: subprocess.Popen[bytes] | None = None
        self.log_handle: Any = None
        self.failures = 0
        self.next_start = 0.0
        self.monitor_http = monitor_http
        self.started_at = 0.0
        self.next_health_check = 0.0
        self.health_failures = 0
        self.next_ready_check: float | None = None
        self.ready_failures = 0

    def start(self) -> None:
        LOG_ROOT.mkdir(parents=True, exist_ok=True)
        log_path = LOG_ROOT / f"{self.name}.log"
        _rotate_log_file(log_path)
        self.log_handle = log_path.open("ab", buffering=0)
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        self.process = subprocess.Popen(
            self.command,
            cwd=str(PLATFORM_ROOT),
            stdin=subprocess.DEVNULL,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            env=self.environment,
            creationflags=flags,
        )
        self.started_at = time.monotonic()
        self.health_failures = 0
        self.ready_failures = 0
        self.next_health_check = self.started_at + HEALTH_STARTUP_GRACE
        self.next_ready_check = self.started_at + HEALTH_STARTUP_GRACE
        safe_log("child_started", name=self.name, pid=self.process.pid)

    def check_liveness(self) -> None:
        if not self.monitor_http or time.monotonic() < self.next_health_check:
            return
        healthy, reason = probe_http_liveness(
            self.environment.get("COORD_HOST", "127.0.0.1"),
            int(self.environment.get("COORD_PORT", "27831")),
            HEALTH_TIMEOUT,
        )
        self.next_health_check = time.monotonic() + HEALTH_INTERVAL
        if healthy:
            if self.health_failures:
                safe_log("child_health_recovered", name=self.name)
            self.health_failures = 0
            return
        self.health_failures += 1
        safe_log(
            "child_health_failed", name=self.name,
            failures=self.health_failures, reason=reason,
        )
        if self.health_failures < HEALTH_FAILURE_THRESHOLD:
            return
        safe_log("child_unresponsive", name=self.name, pid=self.process.pid)
        self.next_start = time.monotonic() + HEALTH_RESTART_COOLDOWN
        try:
            self.stop()
        except (OSError, subprocess.TimeoutExpired) as exc:
            # Do not start a second copy if termination could not be confirmed.
            safe_log("child_stop_failed", name=self.name, reason=type(exc).__name__)
            self.next_health_check = time.monotonic() + HEALTH_RESTART_COOLDOWN
            return
        self.process = None
        self.failures += 1
        self.next_start = time.monotonic() + max(
            HEALTH_RESTART_COOLDOWN, min(60.0, 2.0 ** min(self.failures, 6))
        )

    def check_readiness(self) -> None:
        """Observability-only /readyz probe; never terminates or restarts the child."""
        if (
            not self.monitor_http
            or self.process is None
            or self.next_ready_check is None
            or time.monotonic() < self.next_ready_check
        ):
            return
        ready, reason = probe_http_readiness(
            self.environment.get("COORD_HOST", "127.0.0.1"),
            int(self.environment.get("COORD_PORT", "27831")),
            HEALTH_TIMEOUT,
        )
        if ready:
            if self.ready_failures:
                safe_log("child_ready_recovered", name=self.name)
            self.ready_failures = 0
            self.next_ready_check = time.monotonic() + READY_BASE_INTERVAL
            return
        self.ready_failures += 1
        max_interval = max(READY_BASE_INTERVAL, READY_MAX_INTERVAL)
        backoff = min(
            max_interval,
            READY_BASE_INTERVAL * (2 ** min(self.ready_failures - 1, 10)),
        )
        self.next_ready_check = time.monotonic() + backoff
        safe_log(
            "child_ready_failed",
            name=self.name,
            failures=self.ready_failures,
            reason=reason,
            next_check_seconds=backoff,
        )

    def poll_and_restart(self) -> None:
        if self.process is None:
            if time.monotonic() >= self.next_start:
                self.start()
            return
        code = self.process.poll()
        if code is None:
            # A child surviving one poll is not evidence of a stable restart.
            if time.monotonic() - self.started_at >= 60.0:
                self.failures = 0
            self.check_liveness()
            if self.process is not None:
                self.check_readiness()
            return
        safe_log("child_exited", name=self.name, returncode=code)
        if self.log_handle:
            self.log_handle.close()
            self.log_handle = None
        self.process = None
        self.failures += 1
        self.next_start = max(
            self.next_start, time.monotonic() + min(60.0, 2.0 ** min(self.failures, 6))
        )

    def stop(self) -> None:
        if self.process is None:
            return
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        safe_log("child_stopped", name=self.name, returncode=self.process.returncode)
        if self.log_handle:
            self.log_handle.close()
            self.log_handle = None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Relay Desk process supervisor")
    parser.add_argument("--service-only", action="store_true")
    parser.add_argument("--dispatcher-only", action="store_true")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.service_only and args.dispatcher_only:
        raise SystemExit("choose at most one of --service-only/--dispatcher-only")
    if STOP_MARKER.exists():
        STOP_MARKER.unlink()
    python = sys.executable
    children: list[Child] = []
    if not args.dispatcher_only:
        children.append(
            Child(
                "coordd", [python, "-m", "backend"], service_environment(),
                monitor_http=True,
            )
        )
    if not args.service_only:
        children.append(
            Child(
                "dispatcher",
                [python, str(PLATFORM_ROOT / "deploy" / "dispatcher.py")],
                dispatcher_environment(),
            )
        )

    stopping = threading.Event()

    def request_stop(*_: Any) -> None:
        stopping.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            try:
                signal.signal(sig, request_stop)
            except (OSError, ValueError):
                pass

    safe_log("supervisor_start", components=[child.name for child in children])
    try:
        while not stopping.is_set() and not STOP_MARKER.exists():
            for child in children:
                child.poll_and_restart()
            stopping.wait(1.0)
    finally:
        for child in reversed(children):
            child.stop()
        safe_log("supervisor_stop")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
