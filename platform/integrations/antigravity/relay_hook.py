#!/usr/bin/env python3
"""Antigravity's Relay Desk hook (lane AGRELAY1, 2026-11-29).

Installed in ~/.gemini/config/hooks.json as the named hook "relay-desk" (paths are this machine's):

  "<python>" -I -S "<relay-root>/platform/integrations/antigravity/relay_hook.py" --hook-event PreInvocation
  "<python>" -I -S "<relay-root>/platform/integrations/antigravity/relay_hook.py" --hook-event Stop

It always prints one JSON object and exits 0. A payload from anything other than an Antigravity app conversation
(agy CLI runs, whose transcriptPath is under .gemini/antigravity-cli, and the IDE's, under .gemini/antigravity-ide)
answers {} before the Relay client is even imported. See antigravity_relay.py for the contract and the lanes.
"""
import json
import os
import sys

APP_MARKER = os.sep + os.path.join(".gemini", "antigravity", "brain") + os.sep


def hook_event(argv, payload):
    for index, value in enumerate(argv):
        if value == "--hook-event" and index + 1 < len(argv):
            return argv[index + 1]
    return str(payload.get("hookEventName") or "")


def main():
    payload = {}
    try:
        raw = sys.stdin.buffer.read() if not sys.stdin.isatty() else b""
        payload = json.loads(raw.decode("utf-8-sig", errors="replace")) if raw else {}
        if not isinstance(payload, dict):
            payload = {}
    except Exception:
        payload = {}
    event = hook_event(sys.argv[1:], payload)
    transcript = os.path.normcase(os.path.normpath(str(payload.get("transcriptPath") or "")))
    if event not in {"PreInvocation", "Stop"} or os.path.normcase(APP_MARKER) not in transcript:
        sys.stdout.write("{}\n")
        sys.stdout.flush()
        return 0
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import antigravity_relay  # noqa: PLC0415 - imported only for app conversations

    antigravity_relay.hook(event, payload, sys.stdout)
    return 0


if __name__ == "__main__":
    try:
        code = main()
    except BaseException:  # noqa: BLE001 - a Relay problem never fails or blocks Antigravity
        try:
            sys.stdout.write("{}\n")
            sys.stdout.flush()
        except Exception:
            pass
        code = 0
    sys.exit(code)
