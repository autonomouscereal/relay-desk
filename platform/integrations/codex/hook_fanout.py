from __future__ import annotations

import json
import argparse
import asyncio
import errno
import hashlib
import importlib.util
import math
import os
import re
import stat
import subprocess
import sys
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import NamedTuple


SUPPORTED_EVENTS = frozenset({"PostToolUse", "UserPromptSubmit", "Stop"})
DEFAULT_MEMORY_TIMEOUT_SECONDS = 8.0
DEFAULT_RELAY_TIMEOUT_SECONDS = 8.0
MIN_TIMEOUT_SECONDS = 0.05
MAX_TIMEOUT_SECONDS = 30.0
MEMORY_REPLAY_BATCH = 5
REAP_TIMEOUT_SECONDS = 0.5


class ChildResult(NamedTuple):
    stdout: bytes
    error_category: str | None


def _bounded_timeout(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not math.isfinite(value):
        return default
    if value < MIN_TIMEOUT_SECONDS:
        return MIN_TIMEOUT_SECONDS
    if value > MAX_TIMEOUT_SECONDS:
        return MAX_TIMEOUT_SECONDS
    return value


def _python_executable() -> str:
    return os.getenv("RELAY_CODEX_FANOUT_PYTHON", "").strip() or sys.executable


def _memory_hook_path() -> Path:
    configured = os.getenv("RELAY_CODEX_FANOUT_MEMORY_HOOK", "").strip()
    if configured:
        return Path(configured)
    return Path.home() / ".claude" / "memory_backend" / "agent_memory_hook.py"


def _relay_hook_path() -> Path:
    configured = os.getenv("RELAY_CODEX_FANOUT_RELAY_HOOK", "").strip()
    if configured:
        return Path(configured)
    return Path(__file__).with_name("relay_hook.py")


def _outbox_path() -> Path:
    configured = os.getenv("RELAY_CODEX_FANOUT_OUTBOX_DIR", "").strip()
    return Path(configured) if configured else Path.home() / ".codex" / "memory_outbox"


def _load_memory_hook() -> ModuleType:
    """Read the shared backend API; keep all delivery state in Codex's outbox."""
    path = _memory_hook_path()
    spec = importlib.util.spec_from_file_location("codex_memory_backend_hook", path)
    if spec is None or spec.loader is None:
        raise ImportError("memory hook unavailable")
    # The backend's sibling imports are intentional. Loading it performs no DB
    # operation and does not execute its CLI main function.
    sys.path.insert(0, str(path.parent))
    previous_bytecode_setting = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        backend = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(backend)
    finally:
        sys.path.pop(0)
        sys.dont_write_bytecode = previous_bytecode_setting
    backend.PENDING_DIR = _outbox_path() / "pending"
    backend.LOG_DIR = _outbox_path() / "logs"
    return backend


def _build_memory_record(backend: ModuleType, event: str, raw: bytes) -> dict:
    """Use the backend's v2 identity/redaction protocol before durable delivery.

    Match agent_memory_hook.run_hook's record and UID, including its complete
    archive. Only the indexed text may be truncated by the backend policy.
    """
    args = backend.build_parser().parse_args(
        ["--event", event, "--agent", "Codex", "--source", "codex_hook"]
    )
    payload, raw_payload = backend.parse_payload(raw.decode("utf-8", errors="replace"))
    event_type, role = backend.normalize_event(event)
    session_id = str(backend.payload_field(payload, "session_id") or args.session_id or "")
    archive_payload = (
        backend.sanitize_value_for_archive(payload)
        if isinstance(payload, dict)
        else backend.redact_full_text(raw_payload)
    )
    archive_text = (
        json.dumps(archive_payload, ensure_ascii=False, default=backend.json_default)
        if not isinstance(archive_payload, str)
        else archive_payload
    )
    archive_sha256 = hashlib.sha256(
        archive_text.encode("utf-8", errors="backslashreplace")
    ).hexdigest()
    clean_payload = backend.sanitize_value(payload)
    metadata = backend.build_metadata(args, clean_payload)
    session_id = session_id or str(metadata["identity"].get("session_id") or "")
    space = backend.derive_space(args, clean_payload)
    event_uid = backend.make_hook_event_uid(
        agent=args.agent,
        source=args.source,
        event_type=event_type,
        session_id=session_id,
        payload_sha256=archive_sha256,
    )
    metadata["memory_space"] = space
    metadata["trace_archive"] = {
        "stored": True,
        "payload_sha256": archive_sha256,
        "payload_chars": len(archive_text),
        "redacted": True,
        "redaction_version": "v2-structured-20260710",
        "compression": "zlib",
    }
    return {
        "version": 1,
        "created_at": datetime.now(UTC).isoformat(),
        "event": {
            "event_uid": event_uid,
            "agent": args.agent,
            "event_type": event_type,
            "space": space,
            "role": role,
            "source": args.source,
            "session_id": session_id,
            "content": backend.extract_text(clean_payload),
            "tags": [args.agent, event_type, args.source, "asyncpg", space],
            "metadata": metadata,
        },
        "archive": {
            "payload": archive_text,
            "payload_format": "json" if isinstance(archive_payload, (dict, list)) else "text",
            "metadata": {
                "hook_event": event,
                "payload_sha256": archive_sha256,
                "redaction_version": "v2-structured-20260710",
                "identity": metadata["identity"],
            },
        },
    }


def _spool_memory_event(event: str, payload: bytes) -> None:
    backend = _load_memory_hook()
    # spool_pending writes a compressed, fully redacted record to a temporary
    # file, flushes + fsyncs it, then atomically renames it before returning.
    # No timed worker or database connection begins until this completes.
    backend.spool_pending(_build_memory_record(backend, event, payload))


@contextmanager
def _replay_lock():
    """Owned by the replay process, including after its parent disappears."""
    root = _outbox_path()
    root.mkdir(parents=True, exist_ok=True)
    handle = (root / "replay.lock").open("a+b")
    acquired = False
    try:
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
        yield acquired
    finally:
        # Closing releases the OS lock; no stale file is an ownership signal.
        handle.close()


def _claim_receipt_path(token: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{32}", token):
        raise ValueError("Invalid replay token")
    return _outbox_path() / "claims" / (token + ".json")


def _atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(value, handle, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _file_identity(path: Path) -> dict[str, int]:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or not info.st_ino:
        raise ValueError("Unverifiable claim identity")
    return {key: getattr(info, key) for key in
            ("st_dev", "st_ino", "st_size", "st_mtime_ns")}


def _track_claims(backend: ModuleType, token: str) -> None:
    original = backend.claim_pending
    receipt = _claim_receipt_path(token)

    def claim(path):
        claimed = original(path)
        if claimed is not None:
            try:
                _atomic_json(receipt, {"token": token, "pid": os.getpid(),
                    "name": claimed.name, "identity": _file_identity(claimed)})
            except (OSError, ValueError):
                # A kill between rename and proof, or failed proof I/O, retains
                # the shared backend's 300-second recovery rather than guessing.
                pass
        return claimed

    backend.claim_pending = claim


def _budget_replay_claims(backend: ModuleType, deadline: float) -> dict[str, bool]:
    """Leave pending files untouched when another write cannot fit this batch.

    Always admit the first record so slow startup cannot starve delivery. After
    that, reserve the longest observed record duration before admitting another.
    The parent still bounds a stuck or unexpectedly slower individual write.
    """
    original = backend.claim_pending
    state = {"exhausted": False}
    last_started: float | None = None
    longest_duration = 0.0

    def claim(path):
        nonlocal last_started, longest_duration
        now = time.monotonic()
        if last_started is not None:
            longest_duration = max(longest_duration, now - last_started)
            if state["exhausted"] or now + longest_duration >= deadline:
                state["exhausted"] = True
                return None
        claimed = original(path)
        if claimed is not None:
            last_started = now
        return claimed

    backend.claim_pending = claim
    return state


def _return_dead_child_claim(token: str, child_pid: int) -> str:
    """Caller has reaped its exact child; never infer death from a PID lookup."""
    with _replay_lock() as acquired:
        if not acquired:
            return "cleanup_busy"
        receipt = _claim_receipt_path(token)
        try:
            if receipt.stat().st_size > 4096:
                return "proof_invalid"
            proof = json.loads(receipt.read_text(encoding="utf-8"))
            name = proof.get("name", "")
            pattern = rf"[0-9]+-[0-9]+-[0-9a-f]{{16}}\.processing\.{child_pid}\.zlib"
            if (proof.get("token") != token or proof.get("pid") != child_pid or
                    not isinstance(name, str) or not re.fullmatch(pattern, name)):
                return "proof_invalid"
            claimed = _outbox_path() / "pending" / name
            if _file_identity(claimed) != proof.get("identity"):
                return "claim_changed"
            pending = claimed.with_name(name.rsplit(".processing.", 1)[0] + ".pending.zlib")
            # link() is an atomic no-replace publication on Windows and POSIX.
            # Replay holds the same lock, so it cannot consume the link before
            # this dead worker's old name is removed. UIDs cover commit/unlink
            # ambiguity; neither payload nor event identity is rewritten.
            os.link(claimed, pending)
            claimed.unlink()
            return "claim_requeued"
        except FileNotFoundError:
            return "claim_or_proof_missing"
        except FileExistsError:
            return "pending_exists"
        except (OSError, ValueError, TypeError, AttributeError):
            return "cleanup_failed"


def _run_memory_child(command: list[str], timeout_seconds: float) -> ChildResult:
    token = uuid.uuid4().hex
    child = None
    reaped = False
    try:
        # Include process/import time, and leave a bounded window for replay's
        # summary, lock release and clean exit before the parent's hard timeout.
        deadline = time.monotonic() + timeout_seconds - min(0.5, timeout_seconds / 4)
        child = subprocess.Popen(command + ["--claim-token", token,
            "--replay-deadline", str(deadline)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            code = child.wait(timeout=timeout_seconds)
            reaped = True
            return ChildResult(b"", None if code == 0 else "exit_nonzero")
        except subprocess.TimeoutExpired:
            try:
                child.kill()
                child.wait(timeout=REAP_TIMEOUT_SECONDS)
                reaped = True
            except (OSError, subprocess.TimeoutExpired):
                pass
            try:
                recovery = (_return_dead_child_claim(token, child.pid) if reaped
                            else "child_exit_unconfirmed")
            except (OSError, ValueError):
                recovery = "cleanup_failed"
            try:
                _atomic_json(_outbox_path() / "logs" / ("replay-timeout-" + token + ".json"), {
                    "event": "memory_replay_timeout", "created_at": datetime.now(UTC).isoformat(),
                    "token": token, "child_pid": child.pid, "child_reaped": reaped,
                    "timeout_seconds": timeout_seconds, "claim_recovery": recovery})
            except OSError:
                pass
            return ChildResult(b"", "timeout")
    except FileNotFoundError:
        return ChildResult(b"", "unavailable")
    except PermissionError:
        return ChildResult(b"", "permission_denied")
    except OSError:
        return ChildResult(b"", "spawn_error")
    except Exception:
        return ChildResult(b"", "internal_error")
    finally:
        if reaped:
            try:
                _claim_receipt_path(token).unlink(missing_ok=True)
            except OSError:
                pass


def _replay_memory(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Replay Codex memory delivery outbox")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--claim-token", default="", help=argparse.SUPPRESS)
    parser.add_argument("--replay-deadline", type=float, default=None, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.replay_deadline is not None and not math.isfinite(args.replay_deadline):
        parser.error("replay deadline must be finite")
    try:
        with _replay_lock() as acquired:
            if not acquired:
                print(json.dumps({"ok": True, "replayed": 0, "failed": 0,
                    "recovered_stale": 0, "remaining": None, "processing": None,
                    "deferred": "replay_busy"}, separators=(",", ":")))
                return 0
            backend = _load_memory_hook()
            if args.claim_token:
                _track_claims(backend, args.claim_token)
            budget = (_budget_replay_claims(backend, args.replay_deadline)
                      if args.replay_deadline is not None else None)
            # General stale recovery remains 300 seconds. All Codex replay
            # entrypoints share the process-owned lock, preventing simultaneous
            # reclaim of an old file whose original mtime predates its claim.
            result = asyncio.run(backend.replay_pending_async(max(0, min(args.limit, 100000))))
            summary = {key: result.get(key) for key in (
                "ok", "replayed", "failed", "recovered_stale", "remaining"
            )}
            # Do not expose backend exception messages, which may contain data.
            summary["processing"] = backend.pending_status()["processing"]
            if budget is not None and budget["exhausted"]:
                summary["deferred"] = "replay_budget"
        print(json.dumps(summary, separators=(",", ":")))
        return 0 if result["ok"] else 2
    except Exception:
        _emit_error("memory", "replay_error")
        return 2


def _run_child(
    command: list[str],
    payload: bytes,
    timeout_seconds: float,
    *,
    preserve_stdout: bool,
) -> ChildResult:
    try:
        completed = subprocess.run(
            command,
            input=payload,
            stdout=subprocess.PIPE if preserve_stdout else subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return ChildResult(b"", "timeout")
    except FileNotFoundError:
        return ChildResult(b"", "unavailable")
    except PermissionError:
        return ChildResult(b"", "permission_denied")
    except OSError:
        return ChildResult(b"", "spawn_error")
    except Exception:
        return ChildResult(b"", "internal_error")

    if completed.returncode != 0:
        return ChildResult(b"", "exit_nonzero")
    return ChildResult(completed.stdout or b"", None)


def _emit_error(child: str, category: str) -> None:
    record = {
        "hook_fanout_error": {
            "child": child,
            "category": category,
        }
    }
    sys.stderr.write(json.dumps(record, separators=(",", ":")) + "\n")
    sys.stderr.flush()


def _resolve_future(future: Future[ChildResult] | None) -> ChildResult:
    if future is None:
        return ChildResult(b"", "internal_error")
    try:
        return future.result()
    except Exception:
        return ChildResult(b"", "internal_error")


def _parse_event(argv: list[str]) -> str:
    if len(argv) != 2 or argv[0] != "--event" or argv[1] not in SUPPORTED_EVENTS:
        return ""
    return argv[1]


def _topic_client():
    common = str(Path(__file__).resolve().parents[1] / 'common')
    if common not in sys.path:
        sys.path.insert(0, common)
    import topic_client
    return topic_client if topic_client.enabled() else None


def _run_topic_delivery(client, event: str, payload: bytes, output) -> ChildResult:
    # The Reader commit must follow the final harness write+flush, not a
    # buffered subprocess pipe. Memory keeps its independent concurrent lane.
    try:
        client.hook_main('codex', event, json.loads(payload), stream=output)
        return ChildResult(b'', None)
    except Exception:
        return ChildResult(b'', 'topic_delivery_error')


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "--replay-memory":
        return _replay_memory(argv[1:])
    event = _parse_event(argv)
    if not event:
        _emit_error("wrapper", "invalid_event")
        return 0

    try:
        payload = sys.stdin.buffer.read()
    except Exception:
        _emit_error("wrapper", "stdin_error")
        return 0

    python = _python_executable()
    memory_command = [
        python,
        str(Path(__file__).resolve()),
        "--replay-memory",
        "--limit",
        str(MEMORY_REPLAY_BATCH),
    ]
    relay_command = [python, str(_relay_hook_path()), "--event", event]
    memory_timeout = _bounded_timeout(
        "RELAY_CODEX_FANOUT_MEMORY_TIMEOUT_SECONDS",
        DEFAULT_MEMORY_TIMEOUT_SECONDS,
    )
    relay_timeout = _bounded_timeout(
        "RELAY_CODEX_FANOUT_RELAY_TIMEOUT_SECONDS",
        DEFAULT_RELAY_TIMEOUT_SECONDS,
    )

    memory_future: Future[ChildResult] | None = None
    relay_future: Future[ChildResult] | None = None
    try:
        topic = _topic_client()
    except Exception:
        # A broken support module must not silently invoke the session-bound
        # path. Memory remains independent; only explicit disabled mode uses
        # the historical Relay subprocess.
        topic = False
    try:
        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="codex-hook") as pool:
            try:
                # Start Relay promptly even if local memory persistence fails.
                if topic is False:
                    relay_future = pool.submit(lambda: ChildResult(b'', 'topic_configuration_error'))
                elif topic is not None:
                    relay_future = pool.submit(_run_topic_delivery, topic, event, payload, sys.stdout)
                else:
                    relay_future = pool.submit(
                        _run_child, relay_command, payload, relay_timeout,
                        preserve_stdout=True,
                    )
            except Exception:
                pass
            try:
                _spool_memory_event(event, payload)
                memory_future = pool.submit(
                    _run_memory_child, memory_command, memory_timeout,
                )
            except Exception:
                memory_future = None
            memory_result = (
                _resolve_future(memory_future)
                if memory_future is not None
                else ChildResult(b"", "spool_error")
            )
            relay_result = _resolve_future(relay_future)
    except Exception:
        _emit_error("wrapper", "fanout_error")
        return 0

    if memory_result.error_category:
        _emit_error("memory", memory_result.error_category)
    if relay_result.error_category:
        _emit_error("relay", relay_result.error_category)
    elif relay_result.stdout:
        sys.stdout.buffer.write(relay_result.stdout)
        sys.stdout.buffer.flush()

    # Memory and coordination are observability aids. A child outage must not
    # fail or block the Codex lifecycle event itself.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
