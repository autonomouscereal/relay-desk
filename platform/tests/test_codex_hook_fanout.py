from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import textwrap
import uuid
from pathlib import Path

import pytest


PLATFORM_ROOT = Path(__file__).resolve().parents[1]
FANOUT_PATH = PLATFORM_ROOT / "integrations" / "codex" / "hook_fanout.py"
RELAY_HOOK_PATH = PLATFORM_ROOT / "integrations" / "codex" / "relay_hook.py"
PAYLOAD = b'{"session_id":"fanout-test","prompt":"coordinate safely"}'
RELAY_OUTPUT = (
    b'{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit",'
    b'"additionalContext":"relay-exact-output"}}\n'
)


def _write_script(path: Path, source: str) -> Path:
    path.write_text(textwrap.dedent(source), encoding="utf-8")
    return path


def _run_fanout(
    memory_hook: Path,
    relay_hook: Path,
    *,
    memory_timeout: float = 1.0,
    relay_timeout: float = 1.0,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    env = os.environ.copy()
    env.update(
        {
            "RELAY_CODEX_FANOUT_PYTHON": sys.executable,
            "RELAY_CODEX_FANOUT_MEMORY_HOOK": str(memory_hook),
            "RELAY_CODEX_FANOUT_RELAY_HOOK": str(relay_hook),
            "RELAY_CODEX_FANOUT_MEMORY_TIMEOUT_SECONDS": str(memory_timeout),
            "RELAY_CODEX_FANOUT_RELAY_TIMEOUT_SECONDS": str(relay_timeout),
        }
    )
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, str(FANOUT_PATH), "--event", "UserPromptSubmit"],
        input=PAYLOAD,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=max(memory_timeout, relay_timeout) + 3.0,
        check=False,
        env=env,
    )


def _errors(completed: subprocess.CompletedProcess[bytes]) -> list[dict[str, object]]:
    return [
        json.loads(line)
        for line in completed.stderr.decode("utf-8").splitlines()
        if line.strip()
    ]


@pytest.mark.parametrize(
    ("memory_source", "expected_category", "memory_timeout"),
    [
        (
            """
            import sys
            import time
            sys.stdin.buffer.read()
            time.sleep(5)
            """,
            "timeout",
            0.1,
        ),
        (
            """
            import sys
            sys.stdin.buffer.read()
            sys.stderr.write("sensitive-memory-diagnostic")
            raise SystemExit(7)
            """,
            "exit_nonzero",
            1.0,
        ),
    ],
)
def test_memory_failure_never_suppresses_exact_relay_output(
    tmp_path: Path,
    memory_source: str,
    expected_category: str,
    memory_timeout: float,
) -> None:
    memory_hook = _write_script(tmp_path / "memory.py", memory_source)
    relay_hook = _write_script(
        tmp_path / "relay.py",
        """
        import os
        import sys
        from pathlib import Path
        payload = sys.stdin.buffer.read()
        Path(os.environ["RELAY_MARKER"]).write_bytes(payload)
        sys.stdout.buffer.write(
            b'{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit",'
            b'"additionalContext":"relay-exact-output"}}\\n'
        )
        """,
    )
    relay_marker = tmp_path / "relay-payload.bin"

    completed = _run_fanout(
        memory_hook,
        relay_hook,
        memory_timeout=memory_timeout,
        extra_env={"RELAY_MARKER": str(relay_marker)},
    )

    assert completed.returncode == 0
    assert completed.stdout == RELAY_OUTPUT
    assert relay_marker.read_bytes() == PAYLOAD
    assert _errors(completed) == [
        {
            "hook_fanout_error": {
                "child": "memory",
                "category": expected_category,
            }
        }
    ]
    assert b"sensitive-memory-diagnostic" not in completed.stderr


def test_relay_failure_never_suppresses_memory_delivery(tmp_path: Path) -> None:
    memory_hook = _write_script(
        tmp_path / "memory.py",
        """
        import os
        import sys
        from pathlib import Path
        payload = sys.stdin.buffer.read()
        Path(os.environ["MEMORY_MARKER"]).write_bytes(payload)
        sys.stdout.write("sensitive-memory-stdout")
        """,
    )
    relay_hook = _write_script(
        tmp_path / "relay.py",
        """
        import sys
        sys.stdin.buffer.read()
        sys.stdout.write("sensitive-partial-relay-output")
        sys.stderr.write("sensitive-relay-diagnostic")
        raise SystemExit(9)
        """,
    )
    memory_marker = tmp_path / "memory-payload.bin"

    completed = _run_fanout(
        memory_hook,
        relay_hook,
        extra_env={"MEMORY_MARKER": str(memory_marker)},
    )

    assert completed.returncode == 0
    assert completed.stdout == b""
    assert memory_marker.read_bytes() == PAYLOAD
    assert _errors(completed) == [
        {
            "hook_fanout_error": {
                "child": "relay",
                "category": "exit_nonzero",
            }
        }
    ]
    assert b"sensitive" not in completed.stdout + completed.stderr


def test_memory_and_relay_children_start_concurrently(tmp_path: Path) -> None:
    memory_hook = _write_script(
        tmp_path / "memory.py",
        """
        import os
        import sys
        import time
        from pathlib import Path
        payload = sys.stdin.buffer.read()
        relay_marker = Path(os.environ["RELAY_STARTED_MARKER"])
        deadline = time.monotonic() + 1.5
        while not relay_marker.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        if not relay_marker.exists():
            raise SystemExit(5)
        Path(os.environ["MEMORY_MARKER"]).write_bytes(payload)
        """,
    )
    relay_hook = _write_script(
        tmp_path / "relay.py",
        """
        import os
        import sys
        from pathlib import Path
        sys.stdin.buffer.read()
        Path(os.environ["RELAY_STARTED_MARKER"]).write_text("started", encoding="utf-8")
        sys.stdout.buffer.write(b"relay-concurrent-output")
        """,
    )
    relay_marker = tmp_path / "relay-started"
    memory_marker = tmp_path / "memory-payload.bin"

    completed = _run_fanout(
        memory_hook,
        relay_hook,
        memory_timeout=2.0,
        relay_timeout=2.0,
        extra_env={
            "RELAY_STARTED_MARKER": str(relay_marker),
            "MEMORY_MARKER": str(memory_marker),
        },
    )

    assert completed.returncode == 0
    assert completed.stdout == b"relay-concurrent-output"
    assert completed.stderr == b""
    assert memory_marker.read_bytes() == PAYLOAD


def test_global_context_index_labels_latest_invocation_as_diagnostic_only(
    tmp_path: Path,
) -> None:
    name = f"relay_hook_index_test_{uuid.uuid4().hex}"
    spec = importlib.util.spec_from_file_location(name, RELAY_HOOK_PATH)
    assert spec is not None and spec.loader is not None
    hook = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hook)
    hook.SUMMARY_PATH = tmp_path / "relay-peer-inbox.md"
    digest = "a" * 64

    hook._write_context_index({"schema_version": 2, "contexts": {}}, digest)

    index = hook.SUMMARY_PATH.read_text(encoding="utf-8")
    assert (
        f"Most recently invoked hook context digest (diagnostic only): {digest}"
        in index
    )
    assert "Active hook context" not in index
