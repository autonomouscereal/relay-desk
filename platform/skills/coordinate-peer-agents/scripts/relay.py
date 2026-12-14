#!/usr/bin/env python3
"""Stable launcher for the Relay Desk agent CLI."""

from __future__ import annotations

import importlib.util
import os
import runpy
import subprocess
import sys
from pathlib import Path

# RELAY_DESK_HOME is the Relay checkout; run in place, this file is <checkout>/platform/skills/<skill>/scripts/.
RELAY_HOME = Path(os.getenv("RELAY_DESK_HOME", "").strip() or Path(__file__).resolve().parents[4])
DEFAULT_CLI = RELAY_HOME / "platform" / "cli" / "agent_comm.py"
CANONICAL_PYTHON = Path(os.getenv("RELAY_DESK_PYTHON", "").strip() or sys.executable)
REEXEC_MARKER = "RELAY_CANONICAL_PYTHON_REEXEC"


def _same_executable(left: Path, right: Path) -> bool:
    try:
        return os.path.normcase(str(left.resolve())) == os.path.normcase(str(right.resolve()))
    except OSError:
        return False


def ensure_canonical_runtime() -> int | None:
    """Replace an accidental project-venv launcher before loading Relay."""
    if _same_executable(Path(sys.executable), CANONICAL_PYTHON):
        if importlib.util.find_spec("aiohttp") is None:
            print(
                f"Canonical Relay Python lacks aiohttp: {CANONICAL_PYTHON}",
                file=sys.stderr,
            )
            return 2
        return None
    if not CANONICAL_PYTHON.is_file():
        print(f"Canonical Relay Python not found: {CANONICAL_PYTHON}", file=sys.stderr)
        return 2
    if os.getenv(REEXEC_MARKER) == "1":
        print(
            "Relay canonical-Python re-exec did not select the expected runtime.",
            file=sys.stderr,
        )
        return 2
    environment = os.environ.copy()
    environment[REEXEC_MARKER] = "1"
    arguments = [
        str(CANONICAL_PYTHON),
        str(Path(__file__).resolve()),
        *sys.argv[1:],
    ]
    try:
        completed = subprocess.run(arguments, check=False, env=environment)
    except OSError as error:
        print(f"Relay canonical-Python delegation failed: {error}", file=sys.stderr)
        return 2
    return completed.returncode


def main() -> int:
    runtime_error = ensure_canonical_runtime()
    if runtime_error is not None:
        return runtime_error
    configured = os.getenv("AGENT_COORDINATION_CLI", "").strip()
    cli_path = Path(configured).expanduser() if configured else DEFAULT_CLI
    simple_commands = {"connect", "context", "peers", "sync", "say", "announce", "reply"}
    arguments = sys.argv[1:]
    if "--agent-id" in arguments:
        index = arguments.index("--agent-id")
        if index + 1 < len(arguments) and arguments[index + 1] in {"codex", "claude"}:
            selected_agent = arguments[index + 1]
            arguments = arguments[:index] + arguments[index + 2:]
        else:
            selected_agent = ""
    else:
        selected_agent = ""
    arguments = [item for item in arguments if item != "--json"]
    if any(item in simple_commands for item in arguments[:1]):
        cli_path = cli_path.with_name("current_session.py")
        sys.argv[1:] = (["--agent", selected_agent] if selected_agent else []) + arguments
    if not cli_path.is_file():
        print(
            f"Relay Desk CLI not found at {cli_path}. "
            "Set AGENT_COORDINATION_CLI to its absolute path.",
            file=sys.stderr,
        )
        return 2
    sys.argv[0] = str(cli_path)
    runpy.run_path(str(cli_path), run_name="__main__")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
