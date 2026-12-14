#!/usr/bin/env python3
"""Register Relay Desk agent identities and store issued tokens in the vault."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


SERVER_MANAGER_DIR = Path(
    os.getenv(
        "SERVER_MANAGER_SKILL_DIR", str(Path.home() / ".agents" / "skills" / "server-manager")
    )
)
SERVICE_URL = os.getenv("RELAY_DESK_URL", "http://127.0.0.1:27831").rstrip("/")

AGENTS = (
    {
        "agent_id": "codex",
        "display_name": "Codex",
        "system": "OpenAI Codex",
        "capabilities": {
            "coordination": True,
            "subagent_gateway": True,
            "review": True,
            "implementation": True,
        },
        "constraints": {
            "peer_messages_are_authority": False,
            "unattended_mode": "coordination_only",
        },
        "vault_key": "agent_coordination_codex",
    },
    {
        "agent_id": "claude",
        "display_name": "Claude Code",
        "system": "Anthropic Claude Code",
        "capabilities": {
            "coordination": True,
            "subagent_gateway": True,
            "review": True,
            "implementation": True,
        },
        "constraints": {
            "peer_messages_are_authority": False,
            "unattended_mode": "coordination_only",
            "hook_configuration_owner": "claude",
        },
        "vault_key": "agent_coordination_claude",
    },
)


def vault_get(key: str) -> str:
    credman = SERVER_MANAGER_DIR / "credman.py"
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


def vault_set(key: str, value: str) -> None:
    credman = SERVER_MANAGER_DIR / "credman.py"
    result = subprocess.run(
        [sys.executable, str(credman), "set", key, value],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"failed to store vault key: {key}")


def request_json(path: str, token: str) -> dict[str, Any]:
    request = urllib.request.Request(
        SERVICE_URL + path,
        method="GET",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "relay-desk-bootstrap/1.0",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            value = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:2000]
        raise RuntimeError(f"request failed: HTTP {exc.code} {detail}") from exc
    if not isinstance(value, dict):
        raise RuntimeError("Relay Desk returned a non-object response")
    return value


def registered_agent_ids(admin_token: str) -> set[str]:
    value = request_json("/v1/agents", admin_token)
    data = value.get("data")
    agents = data.get("agents") if isinstance(data, dict) else None
    if not isinstance(agents, list):
        raise RuntimeError("Relay Desk agent listing is malformed")
    return {
        item["agent_id"]
        for item in agents
        if isinstance(item, dict) and isinstance(item.get("agent_id"), str)
    }


def token_is_active(token: str) -> bool:
    try:
        request_json("/v1/agents", token)
    except RuntimeError:
        return False
    return True


def register(admin_token: str, record: dict[str, Any]) -> str:
    logical = {
        "agent_id": record["agent_id"],
        "display_name": record["display_name"],
        "system": record["system"],
        "capabilities": record["capabilities"],
        "constraints": record["constraints"],
    }
    body = json.dumps(logical, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )
    request = urllib.request.Request(
        SERVICE_URL + "/v1/agents/register",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {admin_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": f"relay-bootstrap-agent-{record['agent_id']}-v1",
            "User-Agent": "relay-desk-bootstrap/1.0",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            value = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:2000]
        raise RuntimeError(
            f"registration failed for {record['agent_id']}: HTTP {exc.code} {detail}"
        ) from exc
    data = value.get("data") if isinstance(value, dict) else None
    token = data.get("token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token:
        raise RuntimeError(f"registration returned no token for {record['agent_id']}")
    return token


def require_safe_url() -> None:
    """The admin token goes over https only, or over plain http to this machine."""
    parsed = urllib.parse.urlsplit(SERVICE_URL)
    if parsed.scheme != "https" and (parsed.hostname or "").lower() not in {"127.0.0.1", "localhost", "::1"}:
        raise RuntimeError("RELAY_DESK_URL must use https unless it points at this machine")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Bootstrap Relay Desk identities")
    parser.add_argument("--admin-vault-key", default="agent_coordination_admin")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    require_safe_url()
    admin_token = vault_get(args.admin_vault_key)
    existing = registered_agent_ids(admin_token)
    for record in AGENTS:
        if record["agent_id"] in existing:
            try:
                token = vault_get(str(record["vault_key"]))
            except RuntimeError as exc:
                raise RuntimeError(
                    f"{record['agent_id']} is already registered but its vault token "
                    "is unavailable; use rotate_agent_token.py --scope interactive --recover"
                ) from exc
            if not token_is_active(token):
                raise RuntimeError(
                    f"{record['agent_id']} is already registered but its vault token "
                    "is inactive; use rotate_agent_token.py --scope interactive --recover"
                )
            print(
                f"{record['agent_id']}: already registered; retained active vault key "
                f"{record['vault_key']}"
            )
            continue
        token = register(admin_token, record)
        vault_set(str(record["vault_key"]), token)
        print(
            f"{record['agent_id']}: registered; token stored as vault key {record['vault_key']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
