#!/usr/bin/env python3
"""Installed entry point for isolated Git collaboration."""
import os
from pathlib import Path
import runpy

home = Path(os.environ.get("RELAY_DESK_HOME", "").strip() or Path(__file__).resolve().parents[4])
path = Path(os.environ.get("RELAY_GIT_COLLABORATION", "").strip() or home / "platform" / "cli" / "git_collaboration.py")
runpy.run_path(str(path), run_name="__main__")
