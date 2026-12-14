#!/usr/bin/env python3
"""Compatibility entry point for the exact current Codex Relay binding."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace")
    parser.add_argument("--state", type=Path)
    parser.add_argument("--connect", action="store_true", help="Create or repair the exact current session before reading its binding")
    args = parser.parse_args()
    env = os.environ.copy()
    if args.state:
        env["RELAY_DESK_CODEX_HOOK_STATE"] = str(args.state)
    command = [sys.executable, str(Path(__file__).with_name("relay.py")), "connect" if args.connect else "context"]
    if args.workspace:
        command.extend(["--workspace", args.workspace])
    return subprocess.run(command, env=env, check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
