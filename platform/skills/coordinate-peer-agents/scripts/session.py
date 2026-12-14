#!/usr/bin/env python3
"""Shared exact-session launcher for Codex and Claude."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

CANONICAL_PYTHON = Path(os.getenv("RELAY_DESK_PYTHON", "").strip() or sys.executable)
# RELAY_DESK_HOME is the Relay checkout; run in place, this file is <checkout>/platform/skills/<skill>/scripts/.
RELAY_HOME = Path(os.getenv("RELAY_DESK_HOME", "").strip() or Path(__file__).resolve().parents[4])
DEFAULT_CLI = RELAY_HOME / "platform" / "cli" / "agent_comm.py"


def main() -> int:
    configured = os.getenv("AGENT_COORDINATION_CLI", "").strip()
    script = (Path(configured).expanduser() if configured else DEFAULT_CLI).with_name("current_session.py")
    if not CANONICAL_PYTHON.is_file() or not script.is_file():
        print("Relay shared session runtime is unavailable; install the reviewed Relay CLI and infrastructure Python.", file=sys.stderr)
        return 2
    arguments = [argument for argument in sys.argv[1:] if argument != "--json"]
    return subprocess.run([str(CANONICAL_PYTHON), str(script), *arguments], check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
