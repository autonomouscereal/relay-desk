#!/usr/bin/env python3
"""Relay Desk agent CLI for ACP/1.0 coordination.

Online mutations are authoritative only after coordd commits them.  The
filesystem fallback intentionally supports a much smaller, non-authoritative
message set and never removes sender-owned envelopes.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib
import inspect
import ipaddress
import mimetypes
import os
import re
import sys
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping, Sequence

try:
    from .client import ApiError, ClientConfig, RelayClient, escaped
    from .common import (
        CliError,
        DEFAULT_URL,
        bounded_int,
        canonical_json_bytes,
        emit,
        emit_error,
        env_bool,
        parse_csv,
        parse_json_value,
        require_list,
        require_mapping,
        safe_json_tree,
        sha256_hex,
        utc_now,
        validate_agent_id,
        validate_plain_text,
        validate_uuid,
    )
    from .fallback_spool import (
        SAFE_FALLBACK_KINDS,
        build_envelope,
        default_communication_root,
        envelope_to_message,
        fallback_status,
        iter_sender_envelopes,
        list_quarantine,
        load_state,
        publish_envelope,
        quarantine_record,
        save_state,
        secure_root,
        validate_component,
    )
except ImportError:  # direct execution: python cli/agent_comm.py
    cli_directory = str(Path(__file__).resolve().parent)
    if cli_directory not in sys.path:
        sys.path.insert(0, cli_directory)
    from client import ApiError, ClientConfig, RelayClient, escaped
    from common import (
        CliError,
        DEFAULT_URL,
        bounded_int,
        canonical_json_bytes,
        emit,
        emit_error,
        env_bool,
        parse_csv,
        parse_json_value,
        require_list,
        require_mapping,
        safe_json_tree,
        sha256_hex,
        utc_now,
        validate_agent_id,
        validate_plain_text,
        validate_uuid,
    )
    from fallback_spool import (
        SAFE_FALLBACK_KINDS,
        build_envelope,
        default_communication_root,
        envelope_to_message,
        fallback_status,
        iter_sender_envelopes,
        list_quarantine,
        load_state,
        publish_envelope,
        quarantine_record,
        save_state,
        secure_root,
        validate_component,
    )


VERSION = "0.1.0"
TASK_STATES = (
    "proposed",
    "accepted",
    "claimed",
    "in_progress",
    "review_ready",
    "verified",
    "complete",
    "blocked",
    "cancelled",
    "failed",
    "needs_reconciliation",
)
PRIORITIES = ("low", "normal", "high", "urgent")
CHANNEL_KINDS = ("global", "project")
CHANNEL_MESSAGE_TYPES = ("ANNOUNCEMENT", "REFERRAL", "QUESTION", "STATUS")
WINDOW_EFFECTIVE_STATES = (
    "pending",
    "active",
    "suspended",
    "expired",
    "revoked",
    "closed",
)
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
TOOL_CLASS_RE = re.compile(r"^[a-z][a-z0-9._:-]{0,63}$")
LEGACY_HEADER_RE = re.compile(r"^([A-Za-z][A-Za-z0-9-]*):\s*(.*)$")
LEGACY_MESSAGE_RE = re.compile(r"^##\s+(MSG-[^\s]+)\s*$", re.MULTILINE)
JSON_INPUT_HELP = "Accepts inline JSON or @PATH to a UTF-8 JSON file."


def _json_object(raw: str | None, field: str) -> dict[str, Any]:
    value = parse_json_value(raw, field=field, default={})
    return require_mapping(safe_json_tree(value), field)


def _json_array(raw: str | None, field: str) -> list[Any]:
    value = parse_json_value(raw, field=field, default=[])
    return require_list(safe_json_tree(value), field)


def _json_any(raw: str | None, field: str, default: Any) -> Any:
    value = parse_json_value(raw, field=field, default=default)
    return safe_json_tree(value)


def _sha256_field(value: str, field: str) -> str:
    if not isinstance(value, str) or not SHA256_RE.fullmatch(value):
        raise CliError(
            f"{field} must be exactly 64 hexadecimal characters",
            code="invalid_hash",
        )
    return value.lower()


def _tool_class(value: str, field: str = "tool_class") -> str:
    if not isinstance(value, str):
        raise CliError(f"{field} must be text", code="invalid_tool_class")
    normalized = value.strip().lower()
    if not TOOL_CLASS_RE.fullmatch(normalized):
        raise CliError(
            f"{field} must be 1-64 lowercase safe identifier characters",
            code="invalid_tool_class",
        )
    return normalized


def _tool_classes(values: Sequence[str] | None) -> list[str]:
    parsed = parse_csv(values)
    if not parsed:
        raise CliError("At least one tool class is required", code="missing_tool_class")
    result: list[str] = []
    for value in parsed:
        normalized = _tool_class(value)
        if normalized not in result:
            result.append(normalized)
    return result


def _acceptance_criteria(values: Sequence[str] | None) -> list[str]:
    """Preserve each repeated option as one criterion, including commas."""

    result: list[str] = []
    for value in values or ():
        criterion = validate_plain_text(
            value.strip(), "acceptance criterion", maximum=20_000
        )
        if criterion and criterion not in result:
            result.append(criterion)
    return result


def _json_input_help(description: str) -> str:
    return f"{description}. {JSON_INPUT_HELP}"


def _body_from_args(args: argparse.Namespace) -> str:
    if getattr(args, "body_file", None):
        source = Path(args.body_file).expanduser()
        if source.is_symlink() or not source.is_file():
            raise CliError(
                "Body file must be a regular non-link file", code="unsafe_path"
            )
        try:
            body = source.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise CliError(
                f"Unable to read body file: {exc}", code="body_read_failed"
            ) from exc
    elif getattr(args, "body", None) == "-":
        body = sys.stdin.read()
    else:
        body = getattr(args, "body", None)
    if body is None:
        raise CliError("A message body is required", code="missing_body")
    # PowerShell's UTF-8 redirection can preserve a leading BOM.  Treat it as
    # transport encoding metadata rather than part of the Relay message body.
    body = body.lstrip("\ufeff")
    return validate_plain_text(body, "body", maximum=1_000_000)


def _filter_inbox_thread(response: Any, thread_id: str) -> Any:
    """Locally enforce context isolation when an older server ignores the filter."""

    if not isinstance(response, dict):
        return response
    data = response.get("data")
    if not isinstance(data, dict):
        return response
    messages = data.get("messages")
    if not isinstance(messages, list):
        return response
    safe_messages = [
        item
        for item in messages
        if isinstance(item, dict) and item.get("thread_id") == thread_id
    ]
    safe_data = dict(data)
    safe_data["messages"] = safe_messages
    safe_data["local_thread_filter"] = thread_id
    safe_response = dict(response)
    safe_response["data"] = safe_data
    return safe_response


class _ExplicitRoutingValue(argparse.Action):
    """Remember explicit routing flags, including argparse abbreviations."""

    def __call__(self, parser, namespace, values, option_string=None):
        explicit = set(getattr(namespace, "_explicit_routing", ()))
        explicit.add(self.dest)
        namespace._explicit_routing = explicit
        setattr(namespace, self.dest, values)


def _profile_modules():
    # Direct execution only puts cli/ on sys.path. The shared profile lives in
    # the same reviewed platform checkout, never an installed fallback copy.
    platform_root = str(Path(__file__).resolve().parents[1])
    if platform_root not in sys.path:
        sys.path.insert(0, platform_root)
    profile = importlib.import_module("integrations.common.native_profile_dispatch")
    current = importlib.import_module(
        f"{__package__}.current_session" if __package__ else "current_session"
    )
    return profile, current


def _prepare_native_profile(args: argparse.Namespace) -> None:
    """Select only an eligible, verified native context; never mutate os.environ."""
    # Local recovery and server commands must not acquire a native binding.
    if (args.command == "serve" or
            (args.command == "fallback" and args.fallback_command != "sync") or
            (args.command == "legacy-import" and args.dry_run)):
        return
    original = dict(os.environ)
    explicit = getattr(args, "_explicit_routing", ())
    explicit_url = args.url if "url" in explicit else None
    try:
        profile, current = _profile_modules()
        candidates = [agent for agent in ("codex", "claude")
                      if profile.candidate_for(agent, original, explicit_url=explicit_url)]
        if not candidates:
            return
        if len(candidates) != 1:
            raise CliError("Native profile context is ambiguous", code="native_profile_ambiguous")
        agent = candidates[0]
        if "agent_id" in explicit and args.agent_id != agent:
            raise CliError("Explicit agent does not match this native context",
                           code="native_profile_agent_mismatch")
        if getattr(args, "session_agent_id", None) not in (None, "", agent):
            raise CliError("Session target does not match this native context",
                           code="native_profile_agent_mismatch")
        if original.get("RELAY_DISPATCH_ACTIVE") == "1":
            raise CliError("Native profile requires the interactive root context",
                           code="root_gateway_required")
        payload = (current.resolve_payload() if agent == "codex" else
                   current.resolve_claude_payload())
        selection = profile.select_profile(agent, payload, original, explicit_url=explicit_url)
        if not selection.selected:
            return
        try:
            binding = current.require_profile_session(agent, payload, selection)
        except current.ContextError:
            raise CliError(
                f"Run session.py --agent {agent} connect --rotate-transport for this exact native context",
                code="transport_reconnect_required",
            ) from None
        session_id = validate_uuid(binding["session_id"], "session_id")
        if "actor_session_id" in explicit and args.actor_session_id != session_id:
            raise CliError("Explicit actor session does not match the fresh native binding",
                           code="native_profile_session_mismatch")
        descriptor = selection.descriptor
        args._native_profile_config = ClientConfig(
            base_url=descriptor["origin"], agent_id=agent, session_id=session_id,
            timeout_seconds=args.timeout, retries=args.retries, native_profile=True,
            ca_file=descriptor["ca_file"], certificate_pin=descriptor["certificate_sha256"],
        )
        # Handlers that construct bodies from parser defaults see the same
        # canonical actor as _client_config; inherited tokens/session are unused.
        args.url = descriptor["origin"]
        args.agent_id = agent
        args.actor_session_id = session_id
    except CliError:
        raise
    except Exception:
        raise CliError("Unable to validate this exact native profile context",
                       code="native_profile_unavailable") from None


def _client_config(args: argparse.Namespace) -> ClientConfig:
    if getattr(args, "_native_profile_config", None) is not None:
        return args._native_profile_config
    return ClientConfig(
        base_url=args.url,
        token=os.environ.get("COORD_TOKEN", ""),
        admin_token=os.environ.get("COORD_ADMIN_TOKEN", ""),
        agent_id=args.agent_id or os.environ.get("COORD_AGENT_ID", ""),
        session_id=args.actor_session_id or os.environ.get("COORD_SESSION_ID", ""),
        timeout_seconds=args.timeout,
        retries=args.retries,
    )


async def _with_client(
    args: argparse.Namespace, operation: Callable[[RelayClient], Awaitable[Any]]
) -> Any:
    config = _client_config(args)
    async with RelayClient(config) as client:
        try:
            return await operation(client)
        except ApiError as exc:
            # A human-paced CLI turn routinely exceeds the short attended
            # presence interval. A server `session_stale` rejection proves the
            # authority mutation did not begin, so heartbeat the exact bound
            # session and retry the same operation once. Other failures remain
            # fail-closed and are never broadened into a retry.
            candidate = getattr(args, "session_id", "") or config.session_id
            if exc.code != "session_stale" or not candidate:
                raise
            session_id = validate_uuid(str(candidate), "session_id")
            await client.request(
                "POST",
                f"/v1/sessions/{escaped(session_id)}/heartbeat",
                body={},
                idempotency_key=f"cli-auto-heartbeat:{session_id}:{uuid.uuid4()}",
                session_id=session_id,
            )
            return await operation(client)


def _data_from_response(response: Any) -> Any:
    if isinstance(response, dict) and response.get("ok") is True and "data" in response:
        return response["data"]
    return response


def _nested_value(value: Any, key: str) -> Any:
    if isinstance(value, dict):
        if key in value:
            return value[key]
        for child in value.values():
            found = _nested_value(child, key)
            if found is not None:
                return found
    elif isinstance(value, list):
        for child in value:
            found = _nested_value(child, key)
            if found is not None:
                return found
    return None


def _event_list(response: Any) -> list[dict[str, Any]]:
    data = _data_from_response(response)
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    if isinstance(data, dict):
        for key in ("events", "items", "results"):
            value = data.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
    return []


def _event_cursor(event: Mapping[str, Any], default: int) -> int:
    candidates: list[Any] = [event.get("event_id"), event.get("id")]
    data = event.get("data")
    if isinstance(data, dict):
        candidates.extend((data.get("event_id"), data.get("id")))
    for candidate in candidates:
        try:
            value = int(candidate)
            if value >= 0:
                return max(default, value)
        except (TypeError, ValueError):
            continue
    return default


async def cmd_doctor(args: argparse.Namespace) -> Any:
    config = _client_config(args)
    checks: dict[str, Any] = {
        "url": config.base_url,
        "agent_identity_configured": bool(config.agent_id),
        "agent_token_configured": bool(config.token),
        "admin_token_configured": bool(config.admin_token),
        "session_configured": bool(config.session_id),
        "filesystem_root": str(secure_root(args.root)),
    }
    healthy = False
    ready = False
    async with RelayClient(config) as client:
        for name, route in (("health", "/healthz"), ("readiness", "/readyz")):
            try:
                response = await client.request("GET", route, retry=False)
                checks[name] = response
                if name == "health":
                    healthy = (
                        bool(response.get("ok", True))
                        if isinstance(response, dict)
                        else True
                    )
                else:
                    ready = (
                        bool(response.get("ok", True))
                        if isinstance(response, dict)
                        else True
                    )
            except CliError as exc:
                checks[name] = exc.as_dict()["error"]
    checks["healthy"] = healthy
    checks["ready"] = ready
    result = {"ok": healthy and ready, "data": checks}
    if not healthy or not ready:
        raise CliError(
            "Relay Desk is not ready",
            code="doctor_failed",
            details=checks,
            exit_code=1,
        )
    return result


async def cmd_agent_list(args: argparse.Namespace) -> Any:
    return await _with_client(args, lambda client: client.request("GET", "/v1/agents"))


async def cmd_agent_register(args: argparse.Namespace) -> Any:
    capabilities = _json_any(args.capabilities_json, "capabilities", [])
    constraints = _json_any(args.constraints_json, "constraints", [])
    body = {
        "agent_id": validate_agent_id(args.register_agent_id, "agent_id"),
        "display_name": validate_plain_text(
            args.display_name, "display_name", maximum=256
        ),
        "system": validate_plain_text(args.system, "system", maximum=256),
        "capabilities": capabilities,
        "constraints": constraints,
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            "/v1/agents/register",
            body=body,
            admin=True,
            idempotency_key=args.idempotency_key,
        ),
    )


async def _start_session(args: argparse.Namespace) -> Any:
    agent_id = (
        args.session_agent_id or args.agent_id or os.environ.get("COORD_AGENT_ID", "")
    )
    if not agent_id:
        raise CliError("Agent ID is required for a session", code="missing_agent_id")
    agent_id = validate_agent_id(agent_id, "agent_id")
    body = {
        "client_version": args.client_version,
        "metadata": _json_object(args.metadata, "metadata"),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/agents/{escaped(agent_id)}/sessions",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


async def _heartbeat_session(args: argparse.Namespace) -> Any:
    session_id = validate_uuid(args.session_id, "session_id")
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/sessions/{escaped(session_id)}/heartbeat",
            body={},
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def _end_session(args: argparse.Namespace) -> Any:
    session_id = validate_uuid(args.session_id, "session_id")
    body = {
        "reason": validate_plain_text(args.reason, "reason", maximum=5000),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/sessions/{escaped(session_id)}/end",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_thread_list(args: argparse.Namespace) -> Any:
    bounded_int(args.limit, "limit", 1, 500)
    return await _with_client(
        args,
        lambda client: client.request(
            "GET", "/v1/threads", query={"limit": args.limit}
        ),
    )


async def cmd_thread_get(args: argparse.Namespace) -> Any:
    thread_id = validate_uuid(args.thread_id, "thread_id")
    return await _with_client(
        args,
        lambda client: client.request("GET", f"/v1/threads/{escaped(thread_id)}"),
    )


async def cmd_thread_create(args: argparse.Namespace) -> Any:
    participants = parse_csv(args.participant)
    if not participants:
        raise CliError(
            "At least one thread participant is required", code="missing_participant"
        )
    participants = [validate_agent_id(item, "participant") for item in participants]
    body = {
        "title": validate_plain_text(args.title, "title", maximum=512),
        "participants": participants,
        "metadata": _json_object(args.metadata, "metadata"),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST", "/v1/threads", body=body, idempotency_key=args.idempotency_key
        ),
    )


def _filter_channel_feed(
    response: Any,
    *,
    kind: str | None = None,
    thread_id: str | None = None,
) -> Any:
    """Locally retain only the channel scope requested by this command."""

    if not isinstance(response, dict) or not isinstance(response.get("data"), dict):
        return response
    data = response["data"]
    messages = data.get("messages")
    if not isinstance(messages, list):
        return response
    safe_messages: list[dict[str, Any]] = []
    for item in messages:
        if not isinstance(item, dict) or not isinstance(item.get("channel"), dict):
            continue
        channel = item["channel"]
        if kind is not None and channel.get("kind") != kind:
            continue
        if thread_id is not None and channel.get("thread_id") != thread_id:
            continue
        safe_messages.append(item)
    safe_data = dict(data)
    safe_data["messages"] = safe_messages
    safe_data["local_channel_filter"] = {
        "kind": kind,
        "thread_id": thread_id,
    }
    safe_response = dict(response)
    safe_response["data"] = safe_data
    return safe_response


async def cmd_channel_ensure(args: argparse.Namespace) -> Any:
    kind = args.kind
    if kind == "global":
        if args.title or args.participant:
            raise CliError(
                "Global channel title and membership are server-managed",
                code="global_channel_server_managed",
            )
        if args.channel_key and args.channel_key.casefold() != "lobby":
            raise CliError(
                "The global channel key must be 'lobby'",
                code="invalid_global_channel",
            )
        body: dict[str, Any] = {"kind": "global", "channel_key": "lobby"}
    else:
        if not args.channel_key:
            raise CliError(
                "Project channels require --key", code="missing_channel_key"
            )
        participants = parse_csv(args.participant)
        if not participants:
            raise CliError(
                "Project channels require at least one --participant",
                code="missing_participant",
            )
        body = {
            "kind": "project",
            "channel_key": validate_plain_text(
                args.channel_key.casefold(), "channel_key", maximum=128
            ),
            "title": validate_plain_text(
                args.title or f"Project: {args.channel_key}",
                "title",
                maximum=240,
            ),
            "participants": [
                validate_agent_id(item, "participant") for item in participants
            ],
        }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            "/v1/channels/ensure",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


async def cmd_channel_list(args: argparse.Namespace) -> Any:
    bounded_int(args.limit, "limit", 1, 500)
    return await _with_client(
        args,
        lambda client: client.request(
            "GET", "/v1/channels", query={"limit": args.limit}
        ),
    )


async def cmd_channel_feed(args: argparse.Namespace) -> Any:
    after = bounded_int(args.after, "after", 0, 2**63 - 1)
    limit = bounded_int(args.limit, "limit", 1, 500)
    if args.thread_id:
        thread_id = validate_uuid(args.thread_id, "thread_id")
        response = await _with_client(
            args,
            lambda client: client.request(
                "GET",
                f"/v1/channels/{escaped(thread_id)}/feed",
                query={"after": after, "limit": limit},
            ),
        )
        return _filter_channel_feed(response, thread_id=thread_id)
    kind = str(args.kind)
    response = await _with_client(
        args,
        lambda client: client.request(
            "GET",
            "/v1/channels/feed",
            query={"kind": kind, "after": after, "limit": limit},
        ),
    )
    return _filter_channel_feed(response, kind=kind)


async def cmd_channel_post(args: argparse.Namespace) -> Any:
    thread_id = validate_uuid(args.thread_id, "thread_id")
    payload = _json_object(args.payload, "payload")
    if payload:
        raise CliError(
            "Non-referral channel messages do not accept sender payload fields",
            code="channel_payload_forbidden",
        )
    body = {
        "type": args.type,
        "body": validate_plain_text(
            _body_from_args(args), "body", maximum=2_000
        ),
        "payload": {},
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/channels/{escaped(thread_id)}/messages",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


async def cmd_channel_refer(args: argparse.Namespace) -> Any:
    thread_id = validate_uuid(args.thread_id, "thread_id")
    target_thread_id = validate_uuid(args.target_thread_id, "target_thread_id")
    payload = {"target_thread_id": target_thread_id}
    if args.target_task_id:
        payload["target_task_id"] = validate_uuid(
            args.target_task_id, "target_task_id"
        )
    body = {
        "type": "REFERRAL",
        "body": validate_plain_text(
            _body_from_args(args), "body", maximum=2_000
        ),
        "payload": payload,
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/channels/{escaped(thread_id)}/messages",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


async def cmd_send(args: argparse.Namespace) -> Any:
    thread_id = validate_uuid(args.thread_id, "thread_id")
    recipients = parse_csv(args.recipient)
    if not recipients:
        raise CliError("At least one recipient is required", code="missing_recipient")
    recipients = [validate_agent_id(item, "recipient") for item in recipients]
    artifacts = parse_csv(args.artifact)
    artifacts = [validate_uuid(item, "artifact_id") for item in artifacts]
    if args.reply_to:
        args.reply_to = validate_uuid(args.reply_to, "reply_to")
    body = {
        "thread_id": thread_id,
        "recipients": recipients,
        "type": args.type.upper(),
        "body": _body_from_args(args),
        "reply_to": args.reply_to,
        "requires_ack": args.requires_ack,
        "priority": args.priority,
        "payload": _json_object(args.payload, "payload"),
        "artifacts": artifacts,
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST", "/v1/messages", body=body, idempotency_key=args.idempotency_key
        ),
    )


async def cmd_inbox(args: argparse.Namespace) -> Any:
    bounded_int(args.after, "after", 0, 2**63 - 1)
    bounded_int(args.limit, "limit", 1, 500)
    query: dict[str, Any] = {"after": args.after, "limit": args.limit}
    thread_id: str | None = None
    if args.thread_id:
        thread_id = validate_uuid(args.thread_id, "thread_id")
        query["thread_id"] = thread_id

    async def operation(client: RelayClient) -> Any:
        response = await client.request("GET", "/v1/inbox", query=query)
        return _filter_inbox_thread(response, thread_id) if thread_id else response

    return await _with_client(args, operation)


async def cmd_ack(args: argparse.Namespace) -> Any:
    message_id = validate_uuid(args.message_id, "message_id")
    body = {
        "disposition": "received",
        "note": validate_plain_text(args.note or "", "note", maximum=4096),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/messages/{escaped(message_id)}/ack",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


async def cmd_watch(args: argparse.Namespace) -> Any:
    cursor = bounded_int(args.after, "after", 0, 2**63 - 1)
    if args.thread_id:
        args.thread_id = validate_uuid(args.thread_id, "thread_id")
    if args.task_id:
        args.task_id = validate_uuid(args.task_id, "task_id")
    if max_events := args.max_events:
        bounded_int(max_events, "max_events", 1, 2**31 - 1)
    emitted = 0
    max_events = args.max_events
    reconnects = 0
    async with RelayClient(_client_config(args)) as client:
        while True:
            replay = await client.request(
                "GET",
                "/v1/events",
                query={
                    "after": cursor,
                    "limit": 500,
                    "thread_id": args.thread_id,
                    "task_id": args.task_id,
                },
            )
            events = _event_list(replay)
            for event in events:
                cursor = _event_cursor(event, cursor)
                emit(event, json_mode=args.json, secret_values=client.secrets)
                emitted += 1
                if max_events and emitted >= max_events:
                    return {"ok": True, "data": {"events": emitted, "cursor": cursor}}
            try:
                async for event in client.stream_events(
                    after=cursor, thread_id=args.thread_id, task_id=args.task_id
                ):
                    cursor = _event_cursor(event, cursor)
                    emit(event, json_mode=args.json, secret_values=client.secrets)
                    emitted += 1
                    reconnects = 0
                    if max_events and emitted >= max_events:
                        return {
                            "ok": True,
                            "data": {"events": emitted, "cursor": cursor},
                        }
            except ApiError as exc:
                if not exc.retryable:
                    raise
                reconnects += 1
                if args.max_reconnects >= 0 and reconnects > args.max_reconnects:
                    raise
                await asyncio.sleep(args.reconnect_delay)


async def cmd_task_list(args: argparse.Namespace) -> Any:
    if args.thread_id:
        args.thread_id = validate_uuid(args.thread_id, "thread_id")
    if args.assignee:
        args.assignee = validate_agent_id(args.assignee, "assignee")
    bounded_int(args.limit, "limit", 1, 500)
    query = {"state": args.state, "assignee": args.assignee, "limit": args.limit}
    response = await _with_client(
        args, lambda client: client.request("GET", "/v1/tasks", query=query)
    )
    if args.thread_id:
        data = _data_from_response(response)
        if isinstance(data, dict) and isinstance(data.get("tasks"), list):
            data["tasks"] = [
                task
                for task in data["tasks"]
                if isinstance(task, dict) and task.get("thread_id") == args.thread_id
            ]
    return response


async def cmd_task_get(args: argparse.Namespace) -> Any:
    task_id = validate_uuid(args.task_id, "task_id")
    return await _with_client(
        args, lambda client: client.request("GET", f"/v1/tasks/{escaped(task_id)}")
    )


async def cmd_task_create(args: argparse.Namespace) -> Any:
    thread_id = validate_uuid(args.thread_id, "thread_id")
    assignees = parse_csv(args.assignee)
    if not assignees:
        raise CliError("At least one assignee is required", code="missing_assignee")
    assignees = [validate_agent_id(item, "assignee") for item in assignees]
    criteria = _acceptance_criteria(args.acceptance)
    if not criteria:
        raise CliError(
            "At least one acceptance criterion is required", code="missing_acceptance"
        )
    body = {
        "thread_id": thread_id,
        "title": validate_plain_text(args.title, "title", maximum=512),
        "goal": validate_plain_text(args.goal, "goal", maximum=100_000),
        "assignees": assignees,
        "scope": _json_any(args.scope, "scope", {}),
        "acceptance_criteria": criteria,
        "priority": args.priority,
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST", "/v1/tasks", body=body, idempotency_key=args.idempotency_key
        ),
    )


async def cmd_task_transition(args: argparse.Namespace) -> Any:
    task_id = validate_uuid(args.task_id, "task_id")
    evidence = _json_any(args.evidence, "evidence", [])
    body = {
        "to_state": args.to_state,
        "expected_version": bounded_int(
            args.expected_version, "expected_version", 1, 2**63 - 1
        ),
        "reason": validate_plain_text(args.reason or "", "reason", maximum=100_000),
        "evidence": evidence,
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/tasks/{escaped(task_id)}/transition",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


def _parse_resource(raw: str, default_mode: str) -> dict[str, str]:
    if raw.lstrip().startswith("{"):
        value = require_mapping(
            safe_json_tree(parse_json_value(raw, field="resource", default={})),
            "resource",
        )
        kind = str(value.get("kind", ""))
        key = str(value.get("key", ""))
        mode = str(value.get("mode", default_mode))
    else:
        kind, separator, key = raw.partition(":")
        if not separator:
            raise CliError(
                "Resource must be KIND:KEY or a JSON object", code="invalid_resource"
            )
        mode = default_mode
    if kind not in {"file", "tcp", "docker", "git"}:
        raise CliError("Unsupported resource kind", code="invalid_resource_kind")
    validate_plain_text(key, "resource key", maximum=4096)
    if not key or "\x00" in key:
        raise CliError("Resource key is required", code="invalid_resource")
    if mode not in {"exclusive", "shared", "read", "write"}:
        raise CliError("Unsupported claim mode", code="invalid_claim_mode")
    return {"kind": kind, "key": key, "mode": mode}


async def cmd_window_create(args: argparse.Namespace) -> Any:
    task_id = validate_uuid(args.task_id, "task_id")
    session_id = validate_uuid(args.session_id, "session_id")
    body = {
        "task_id": task_id,
        "session_id": session_id,
        "duration_seconds": bounded_int(
            args.duration_seconds, "duration_seconds", 5, 900
        ),
        "tool_classes": _tool_classes(args.tool_class),
        "direct_user_prompt_sha256": _sha256_field(
            args.direct_user_prompt_sha256, "direct_user_prompt_sha256"
        ),
        "reason": validate_plain_text(args.reason, "reason", maximum=5000),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            "/v1/collaboration-windows",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_window_attest(args: argparse.Namespace) -> Any:
    window_id = validate_uuid(args.window_id, "window_id")
    session_id = validate_uuid(args.session_id, "session_id")
    body = {
        "session_id": session_id,
        "authorization_sha256": _sha256_field(
            args.authorization_sha256, "authorization_sha256"
        ),
        "direct_user_prompt_sha256": _sha256_field(
            args.direct_user_prompt_sha256, "direct_user_prompt_sha256"
        ),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/collaboration-windows/{escaped(window_id)}/attest",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_window_get(args: argparse.Namespace) -> Any:
    window_id = validate_uuid(args.window_id, "window_id")
    return await _with_client(
        args,
        lambda client: client.request(
            "GET", f"/v1/collaboration-windows/{escaped(window_id)}"
        ),
    )


async def cmd_window_list(args: argparse.Namespace) -> Any:
    task_id = validate_uuid(args.task_id, "task_id") if args.task_id else None
    return await _with_client(
        args,
        lambda client: client.request(
            "GET",
            "/v1/collaboration-windows",
            query={"task_id": task_id, "effective_state": args.effective_state},
        ),
    )


async def cmd_window_preflight(args: argparse.Namespace) -> Any:
    window_id = validate_uuid(args.window_id, "window_id")
    session_id = validate_uuid(args.session_id, "session_id")
    claim_set_id = (
        validate_uuid(args.claim_set_id, "claim_set_id") if args.claim_set_id else None
    )
    fencing_token = (
        bounded_int(args.fencing_token, "fencing_token", 1, 2**63 - 1)
        if args.fencing_token is not None
        else None
    )
    if (claim_set_id is None) != (fencing_token is None):
        raise CliError(
            "claim_set_id and fencing_token must be supplied together",
            code="incomplete_claim_fence",
        )
    resources = [_parse_resource(item, args.mode) for item in args.resource or []]
    if args.mutation and claim_set_id is None:
        raise CliError(
            "Mutating preflight requires claim_set_id and fencing_token",
            code="mutation_claim_required",
        )
    if args.mutation and not resources:
        raise CliError(
            "Mutating preflight requires at least one covered resource",
            code="mutation_resources_required",
        )
    body = {
        "session_id": session_id,
        "tool_class": _tool_class(args.tool_class),
        "operation_sha256": _sha256_field(args.operation_sha256, "operation_sha256"),
        "mutation": bool(args.mutation),
        "claim_set_id": claim_set_id,
        "fencing_token": fencing_token,
        "resources": resources,
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/collaboration-windows/{escaped(window_id)}/preflight",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_window_revoke(args: argparse.Namespace) -> Any:
    window_id = validate_uuid(args.window_id, "window_id")
    session_id = (
        validate_uuid(args.session_id, "session_id") if args.session_id else None
    )
    if args.admin and not os.environ.get("COORD_ADMIN_TOKEN", ""):
        raise CliError(
            "--admin requires COORD_ADMIN_TOKEN",
            code="missing_admin_token",
        )
    body = {
        "session_id": session_id,
        "reason": validate_plain_text(args.reason, "reason", maximum=5000),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/collaboration-windows/{escaped(window_id)}/revoke",
            body=body,
            admin=bool(args.admin),
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_claim_list(args: argparse.Namespace) -> Any:
    bounded_int(args.limit, "limit", 1, 500)
    return await _with_client(
        args,
        lambda client: client.request(
            "GET", "/v1/claims", query={"active": args.active, "limit": args.limit}
        ),
    )


async def cmd_claim_acquire(args: argparse.Namespace) -> Any:
    task_id = validate_uuid(args.task_id, "task_id")
    session_id = validate_uuid(args.session_id, "session_id")
    resources = [_parse_resource(item, args.mode) for item in args.resource]
    if not resources:
        raise CliError("At least one resource is required", code="missing_resource")
    body = {
        "task_id": task_id,
        "session_id": session_id,
        "resources": resources,
        "lease_seconds": bounded_int(args.lease_seconds, "lease_seconds", 5, 86400),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            "/v1/claims/acquire",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_claim_renew(args: argparse.Namespace) -> Any:
    claim_set_id = validate_uuid(args.claim_set_id, "claim_set_id")
    session_id = validate_uuid(args.session_id, "session_id")
    body = {
        "session_id": session_id,
        "fencing_token": bounded_int(args.fencing_token, "fencing_token", 1, 2**63 - 1),
        "lease_seconds": bounded_int(args.lease_seconds, "lease_seconds", 5, 86400),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/claims/{escaped(claim_set_id)}/renew",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_claim_release(args: argparse.Namespace) -> Any:
    claim_set_id = validate_uuid(args.claim_set_id, "claim_set_id")
    session_id = validate_uuid(args.session_id, "session_id")
    body = {
        "session_id": session_id,
        "fencing_token": bounded_int(args.fencing_token, "fencing_token", 1, 2**63 - 1),
        "reason": validate_plain_text(args.reason, "reason", maximum=4096),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/claims/{escaped(claim_set_id)}/release",
            body=body,
            idempotency_key=args.idempotency_key,
            session_id=session_id,
        ),
    )


async def cmd_claim_recovery(args: argparse.Namespace) -> Any:
    claim_set_id = validate_uuid(args.claim_set_id, "claim_set_id")
    body = {"reason": validate_plain_text(args.reason, "reason", maximum=4096)}
    return await _with_client(
        args,
        lambda client: client.request(
            "POST",
            f"/v1/claims/{escaped(claim_set_id)}/recovery-request",
            body=body,
            idempotency_key=args.idempotency_key,
        ),
    )


def _artifact_file(path_raw: str) -> tuple[Path, int, str]:
    path = Path(path_raw).expanduser()
    if path.is_symlink() or not path.is_file():
        raise CliError(
            "Artifact must be a regular non-link file", code="unsafe_artifact"
        )
    resolved = path.resolve(strict=True)
    maximum_raw = os.environ.get(
        "COORD_MAX_ARTIFACT_BYTES",
        os.environ.get("COORD_ARTIFACT_MAX_BYTES", str(8 * 1024 * 1024)),
    )
    try:
        maximum = int(maximum_raw)
    except ValueError as exc:
        raise CliError(
            "COORD_MAX_ARTIFACT_BYTES must be an integer", code="invalid_config"
        ) from exc
    size = resolved.stat().st_size
    if size > maximum:
        raise CliError(
            f"Artifact exceeds the configured {maximum}-byte limit", code="size_limit"
        )
    digest = hashlib.sha256()
    with resolved.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return resolved, size, digest.hexdigest()


async def cmd_artifact_upload(args: argparse.Namespace) -> Any:
    path, size, digest = _artifact_file(args.path)
    media_type = (
        args.media_type
        or mimetypes.guess_type(path.name)[0]
        or "application/octet-stream"
    )
    task_id = validate_uuid(args.task_id, "task_id") if args.task_id else None
    revision_of = (
        validate_uuid(args.revision_of, "revision_of") if args.revision_of else None
    )
    metadata = {
        "task_id": task_id,
        "revision_of": revision_of,
        "name": validate_plain_text(args.name or path.name, "name", maximum=255),
        "media_type": validate_plain_text(media_type, "media_type", maximum=255),
        "sha256": digest,
        "byte_length": size,
        "metadata": _json_object(args.metadata, "metadata"),
    }
    return await _with_client(
        args,
        lambda client: client.upload_artifact(
            path,
            metadata,
            media_type=media_type,
            idempotency_key=args.idempotency_key,
        ),
    )


async def cmd_artifact_register(args: argparse.Namespace) -> Any:
    task_id = validate_uuid(args.task_id, "task_id") if args.task_id else None
    revision_of = (
        validate_uuid(args.revision_of, "revision_of") if args.revision_of else None
    )
    if not re.fullmatch(r"[0-9a-fA-F]{64}", args.sha256):
        raise CliError("sha256 must be 64 hexadecimal characters", code="invalid_hash")
    body = {
        "task_id": task_id,
        "revision_of": revision_of,
        "name": validate_plain_text(args.name, "name", maximum=255),
        "uri": validate_plain_text(args.uri, "uri", maximum=4096),
        "media_type": validate_plain_text(args.media_type, "media_type", maximum=256),
        "byte_length": bounded_int(args.byte_length, "byte_length", 0, 2**63 - 1),
        "sha256": args.sha256.lower(),
        "metadata": _json_object(args.metadata, "metadata"),
    }
    return await _with_client(
        args,
        lambda client: client.request(
            "POST", "/v1/artifacts", body=body, idempotency_key=args.idempotency_key
        ),
    )


async def cmd_artifact_get(args: argparse.Namespace) -> Any:
    artifact_id = validate_uuid(args.artifact_id, "artifact_id")
    return await _with_client(
        args,
        lambda client: client.request(
            "GET",
            f"/v1/artifacts/{escaped(artifact_id)}",
            query={"content": args.content},
        ),
    )


async def cmd_audit(args: argparse.Namespace) -> Any:
    bounded_int(args.after, "after", 0, 2**63 - 1)
    bounded_int(args.limit, "limit", 1, 500)
    if args.thread_id:
        args.thread_id = validate_uuid(args.thread_id, "thread_id")
    if args.task_id:
        args.task_id = validate_uuid(args.task_id, "task_id")
    return await _with_client(
        args,
        lambda client: client.request(
            "GET",
            "/v1/audit",
            query={
                "after": args.after,
                "limit": args.limit,
                "thread_id": args.thread_id,
                "task_id": args.task_id,
            },
        ),
    )


def _fallback_sender(args: argparse.Namespace) -> str:
    configured = args.agent_id or os.environ.get("COORD_AGENT_ID", "")
    requested = getattr(args, "sender", None) or configured
    if not requested:
        raise CliError(
            "Recovery sender is required via --sender or COORD_AGENT_ID",
            code="missing_agent_id",
        )
    requested = validate_agent_id(requested, "sender")
    configured = validate_agent_id(configured, "configured agent") if configured else ""
    if configured and requested != configured:
        raise CliError(
            "Recovery sender must match the configured agent identity",
            code="sender_mismatch",
        )
    return requested


async def cmd_fallback_status(args: argparse.Namespace) -> Any:
    bounded_int(args.limit, "limit", 1, 500)
    return fallback_status(args.root, recipient=args.recipient, limit=args.limit)


async def cmd_fallback_send(args: argparse.Namespace) -> Any:
    sender = _fallback_sender(args)
    recipients = parse_csv(args.recipient)
    envelope = build_envelope(
        sender=sender,
        recipients=recipients,
        kind=args.type,
        body=_body_from_args(args),
        thread_id=args.thread_id,
        session_id=args.session_id,
        task_id=args.task_id,
        reply_to=args.reply_to,
        correlation_id=args.correlation_id,
        ack_required=args.requires_ack,
        priority=args.priority,
        payload=_json_object(args.payload, "payload"),
        event_uuid=args.message_id,
        idempotency_key=args.idempotency_key,
    )
    path, created = publish_envelope(args.root, envelope)
    return {
        "ok": True,
        "data": {
            "mode": "filesystem_recovery",
            "authoritative": False,
            "created": created,
            "message_id": envelope["event_uuid"],
            "content_sha256": envelope["content_sha256"],
            "path": str(path),
            "restrictions": "queued chat/proposal only; reconcile online before mutations",
        },
    }


async def cmd_fallback_sync(args: argparse.Namespace) -> Any:
    sender = _fallback_sender(args)
    state = load_state(
        args.root, sender, "sync.json", {"schema_version": "1", "entries": {}}
    )
    if not isinstance(state, dict) or not isinstance(state.get("entries"), dict):
        raise CliError("Invalid sync state", code="invalid_state")
    entries: dict[str, Any] = state["entries"]
    synced = 0
    skipped = 0
    quarantined = 0
    failures: list[dict[str, Any]] = []
    scanned = 0
    async with RelayClient(_client_config(args)) as client:
        for path, item in iter_sender_envelopes(args.root, sender):
            if args.limit and scanned >= args.limit:
                break
            scanned += 1
            if isinstance(item, CliError):
                quarantine_record(
                    args.root,
                    owner=sender,
                    envelope_path=path,
                    reason_code=item.code,
                    reason=item.message,
                )
                quarantined += 1
                continue
            message_id = item["event_uuid"]
            digest = item["content_sha256"]
            previous = entries.get(message_id)
            if isinstance(previous, dict):
                if previous.get("content_sha256") != digest:
                    quarantine_record(
                        args.root,
                        owner=sender,
                        envelope_path=path,
                        reason_code="state_hash_collision",
                        reason="The immutable ID was previously observed with another hash",
                        observed_hash=digest,
                    )
                    quarantined += 1
                    continue
                if previous.get("status") == "synced" and not args.force:
                    skipped += 1
                    continue
            try:
                validate_uuid(item["thread_id"], "thread_id")
            except CliError as exc:
                entries[message_id] = {
                    "status": "needs_reconciliation",
                    "content_sha256": digest,
                    "updated_at": utc_now(),
                    "error_code": exc.code,
                    "reason": "Recovery message has no authoritative thread UUID",
                    "source_preserved": True,
                }
                state["updated_at"] = utc_now()
                save_state(args.root, sender, "sync.json", state)
                failures.append(
                    {"message_id": message_id, "code": "needs_reconciliation"}
                )
                if not args.continue_on_error:
                    continue
                continue
            try:
                response = await client.request(
                    "POST",
                    "/v1/messages",
                    body=envelope_to_message(item),
                    idempotency_key=item["idempotency_key"],
                )
            except ApiError as exc:
                if exc.status == 409:
                    quarantine_record(
                        args.root,
                        owner=sender,
                        envelope_path=path,
                        reason_code=exc.code,
                        reason="Server rejected replay due to an idempotency/version conflict",
                        observed_hash=digest,
                    )
                    entries[message_id] = {
                        "status": "quarantined",
                        "content_sha256": digest,
                        "updated_at": utc_now(),
                        "error_code": exc.code,
                    }
                    save_state(args.root, sender, "sync.json", state)
                    quarantined += 1
                    continue
                failures.append({"message_id": message_id, "code": exc.code})
                if not args.continue_on_error:
                    raise
                continue
            event_id = response.get("event_id") if isinstance(response, dict) else None
            data = _data_from_response(response)
            server_message_id = _nested_value(data, "message_id")
            entries[message_id] = {
                "status": "synced",
                "content_sha256": digest,
                "server_event_id": event_id,
                "server_message_id": server_message_id,
                "updated_at": utc_now(),
                "source_preserved": True,
            }
            state["updated_at"] = utc_now()
            save_state(args.root, sender, "sync.json", state)
            synced += 1
    return {
        "ok": not failures,
        "data": {
            "sender": sender,
            "scanned": scanned,
            "synced": synced,
            "skipped": skipped,
            "quarantined": quarantined,
            "failures": failures,
            "source_envelopes_preserved": True,
        },
    }


async def cmd_fallback_quarantine_list(args: argparse.Namespace) -> Any:
    owner = _fallback_sender(args)
    return {
        "ok": True,
        "data": {"owner": owner, "records": list_quarantine(args.root, owner)},
    }


async def cmd_fallback_quarantine_mark(args: argparse.Namespace) -> Any:
    owner = _fallback_sender(args)
    validate_component(args.message_id, "message_id")
    base = secure_root(args.root)
    source = base / "spool" / owner / "outbox" / f"{args.message_id}.json"
    if not source.exists() or source.is_symlink() or not source.is_file():
        raise CliError("Recovery envelope was not found", code="not_found")
    resolved = source.resolve(strict=True)
    expected_parent = (base / "spool" / owner / "outbox").resolve(strict=True)
    if resolved.parent != expected_parent:
        raise CliError("Recovery envelope escapes sender outbox", code="path_traversal")
    path = quarantine_record(
        args.root,
        owner=owner,
        envelope_path=source,
        reason_code=args.reason_code,
        reason=args.reason,
    )
    return {
        "ok": True,
        "data": {
            "record": str(path),
            "source": str(source),
            "source_preserved": True,
        },
    }


def parse_legacy_ledger(path: Path) -> list[dict[str, Any]]:
    try:
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError) as exc:
        raise CliError(
            f"Unable to read legacy ledger: {exc}", code="legacy_read_failed"
        ) from exc
    matches = list(LEGACY_MESSAGE_RE.finditer(text))
    messages: list[dict[str, Any]] = []
    for index, match in enumerate(matches):
        start = match.end()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        block = text[start:end].lstrip("\r\n")
        headers: dict[str, str] = {}
        body_lines: list[str] = []
        in_headers = True
        for line in block.splitlines():
            if in_headers:
                if not line.strip():
                    in_headers = False
                    continue
                header = LEGACY_HEADER_RE.match(line)
                if header:
                    headers[header.group(1).casefold().replace("-", "_")] = (
                        header.group(2).strip()
                    )
                    continue
                in_headers = False
            body_lines.append(line)
        body = "\n".join(body_lines).strip()
        messages.append(
            {
                "legacy_message_id": match.group(1),
                "headers": headers,
                "body": body,
                "content_sha256": sha256_hex(
                    canonical_json_bytes({"headers": headers, "body": body})
                ),
            }
        )
    return messages


def _safe_legacy_source(root: Path, raw: str) -> Path:
    candidate = Path(raw).expanduser()
    if not candidate.is_absolute():
        candidate = root / candidate
    if candidate.is_symlink() or not candidate.is_file():
        raise CliError(
            "Legacy source must be a regular non-link file", code="unsafe_path"
        )
    resolved = candidate.resolve(strict=True)
    try:
        resolved.relative_to(root)
    except ValueError as exc:
        raise CliError(
            "Legacy source must remain within the communication root",
            code="path_traversal",
        ) from exc
    if resolved.suffix.casefold() not in {".md", ".txt"}:
        raise CliError(
            "Legacy source must be Markdown or text", code="unsafe_legacy_source"
        )
    if resolved.stat().st_size > 10 * 1024 * 1024:
        raise CliError("Legacy source exceeds size limit", code="size_limit")
    return resolved


async def cmd_legacy_import(args: argparse.Namespace) -> Any:
    root = secure_root(args.root)
    source_args = args.source or ["codex.md", "claude-ledger.md"]
    sources = [_safe_legacy_source(root, item) for item in source_args]
    records: list[tuple[Path, dict[str, Any]]] = []
    for source in sources:
        records.extend((source, message) for message in parse_legacy_ledger(source))
    if args.limit:
        records = records[: args.limit]
    if args.dry_run:
        return {
            "ok": True,
            "data": {
                "dry_run": True,
                "sources": [str(path) for path in sources],
                "count": len(records),
                "messages": [
                    {
                        "source": source.name,
                        "legacy_message_id": record["legacy_message_id"],
                        "content_sha256": record["content_sha256"],
                    }
                    for source, record in records
                ],
                "sources_preserved": True,
            },
        }
    if not args.thread_id:
        raise CliError(
            "--thread-id is required for a non-dry-run legacy import",
            code="missing_thread_id",
        )
    thread_id = validate_uuid(args.thread_id, "thread_id")
    imported = 0
    results: list[dict[str, Any]] = []
    async with RelayClient(_client_config(args)) as client:
        for source, record in records:
            headers = record["headers"]
            recipients = parse_csv(args.recipient) or parse_csv([headers.get("to", "")])
            if not recipients:
                raise CliError(
                    f"No recipient for {record['legacy_message_id']}",
                    code="missing_recipient",
                )
            recipients = [validate_agent_id(item, "recipient") for item in recipients]
            original_type = headers.get("type", "MESSAGE").upper()
            message_type = (
                original_type if original_type in SAFE_FALLBACK_KINDS else "MESSAGE"
            )
            request_body = {
                "thread_id": thread_id,
                "recipients": recipients,
                "type": message_type,
                "body": validate_plain_text(
                    record["body"], "legacy body", maximum=100_000
                ),
                "reply_to": None,
                "requires_ack": False,
                "priority": "normal",
                "payload": {
                    "legacy_import": {
                        "source": source.name,
                        "message_id": record["legacy_message_id"],
                        "declared_sender": headers.get("from"),
                        "declared_type": original_type,
                        "declared_timestamp": headers.get("timestamp"),
                        "declared_in_reply_to": headers.get("in_reply_to"),
                        "content_sha256": record["content_sha256"],
                        "imported_by_authenticated_actor": True,
                    }
                },
                "artifacts": [],
            }
            idem_material = {
                "source": source.name,
                "legacy_message_id": record["legacy_message_id"],
                "content_sha256": record["content_sha256"],
                "thread_id": thread_id,
            }
            idem = "legacy-" + sha256_hex(canonical_json_bytes(idem_material))
            response = await client.request(
                "POST", "/v1/messages", body=request_body, idempotency_key=idem
            )
            data = _data_from_response(response)
            results.append(
                {
                    "source": source.name,
                    "legacy_message_id": record["legacy_message_id"],
                    "message_id": _nested_value(data, "message_id"),
                    "event_id": response.get("event_id")
                    if isinstance(response, dict)
                    else None,
                }
            )
            imported += 1
    return {
        "ok": True,
        "data": {
            "imported": imported,
            "results": results,
            "sources_preserved": True,
            "provenance": "legacy sender retained as metadata; authenticated importer is actor",
        },
    }


def _is_loopback(host: str) -> bool:
    if host.casefold() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def cmd_serve(args: argparse.Namespace) -> int:
    bounded_int(args.port, "port", 1, 65535)
    if not _is_loopback(args.host):
        if not (
            env_bool("COORD_ALLOW_NON_LOOPBACK")
            and env_bool("COORD_TLS_TERMINATED")
            and (os.environ.get("COORD_TOKEN") or os.environ.get("COORD_ADMIN_TOKEN"))
        ):
            raise CliError(
                "Non-loopback serve requires explicit auth and TLS-termination configuration",
                code="unsafe_bind",
            )
    platform_root = Path(__file__).resolve().parents[1]
    if str(platform_root) not in sys.path:
        sys.path.insert(0, str(platform_root))
    requested = os.environ.get("COORD_SERVER_MODULE", "")
    candidates = (
        [requested] if requested else ["backend.app", "backend.server", "backend.main"]
    )
    os.environ["COORD_HOST"] = args.host
    os.environ["COORD_PORT"] = str(args.port)
    failures: list[str] = []
    for module_name in candidates:
        if not module_name:
            continue
        try:
            module = importlib.import_module(module_name)
        except ImportError as exc:
            failures.append(f"{module_name}: {exc}")
            continue
        main_fn = getattr(module, "main", None)
        if callable(main_fn):
            parameters = inspect.signature(main_fn).parameters
            if not parameters:
                result = main_fn()
            else:
                accepted = {
                    name: value
                    for name, value in {"host": args.host, "port": args.port}.items()
                    if name in parameters
                }
                result = main_fn(**accepted)
            if inspect.isawaitable(result):
                asyncio.run(result)
            return 0
        create_app = getattr(module, "create_app", None)
        if callable(create_app):
            try:
                from aiohttp import web
            except ImportError as exc:
                raise CliError(
                    "aiohttp is required to serve coordd", code="missing_dependency"
                ) from exc
            app = create_app()
            if inspect.isawaitable(app):
                app = asyncio.run(app)
            web.run_app(app, host=args.host, port=args.port)
            return 0
        failures.append(f"{module_name}: no main() or create_app()")
    raise CliError(
        "Unable to locate the coordd backend entry point",
        code="backend_not_found",
        details={"attempted": failures},
    )


def _add_idempotency(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--idempotency-key",
        help="Explicit retry key; otherwise one key is generated and reused for retries",
    )


def _add_body(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("body", nargs="?", help="Message text, or '-' for stdin")
    parser.add_argument(
        "--body-file", help="Read UTF-8 message text from a regular file"
    )


def _set_async(
    parser: argparse.ArgumentParser, function: Callable[..., Awaitable[Any]]
) -> None:
    parser.set_defaults(handler=function, is_async=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent_comm",
        description="Relay Desk ACP/1.0 coordination client",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    parser.add_argument("--url", default=os.environ.get("COORD_URL", DEFAULT_URL),
                        action=_ExplicitRoutingValue)
    parser.add_argument("--agent-id", default=os.environ.get("COORD_AGENT_ID", ""),
                        action=_ExplicitRoutingValue)
    parser.add_argument(
        "--actor-session-id",
        default=os.environ.get("COORD_SESSION_ID", ""),
        action=_ExplicitRoutingValue,
        help="Authenticated X-Session-ID (or set COORD_SESSION_ID)",
    )
    parser.add_argument("--timeout", type=float, default=20.0)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument(
        "--json", action="store_true", help="Emit machine-readable JSON"
    )
    parser.add_argument(
        "--root",
        default=os.environ.get("COORD_COMM_ROOT", str(default_communication_root())),
        help="Communication root for recovery and legacy commands",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    doctor = commands.add_parser(
        "doctor", help="Check process, database, auth, and local config"
    )
    _set_async(doctor, cmd_doctor)

    serve = commands.add_parser("serve", help="Run the coordd backend entry point")
    serve.add_argument("--host", default=os.environ.get("COORD_HOST", "127.0.0.1"))
    serve.add_argument(
        "--port", type=int, default=int(os.environ.get("COORD_PORT", "27831"))
    )
    serve.set_defaults(handler=cmd_serve, is_async=False)

    agent = commands.add_parser(
        "agent", help="Register and inspect agents or start sessions"
    )
    agent_sub = agent.add_subparsers(dest="agent_command", required=True)
    agent_list = agent_sub.add_parser("list")
    _set_async(agent_list, cmd_agent_list)
    agent_register = agent_sub.add_parser("register")
    agent_register.add_argument("register_agent_id", metavar="agent_id")
    agent_register.add_argument("--display-name", required=True)
    agent_register.add_argument("--system", required=True)
    agent_register.add_argument(
        "--capabilities-json",
        default="[]",
        help=_json_input_help("Agent capabilities JSON"),
    )
    agent_register.add_argument(
        "--constraints-json",
        default="[]",
        help=_json_input_help("Agent constraints JSON"),
    )
    _add_idempotency(agent_register)
    _set_async(agent_register, cmd_agent_register)
    agent_session = agent_sub.add_parser("session", help="Start an agent session")
    agent_session.add_argument("session_agent_id", metavar="agent_id", nargs="?")
    agent_session.add_argument("--client-version", default=f"relay-desk-cli/{VERSION}")
    agent_session.add_argument(
        "--metadata", default="{}", help=_json_input_help("Session metadata JSON")
    )
    _add_idempotency(agent_session)
    _set_async(agent_session, _start_session)

    session = commands.add_parser(
        "session", help="Start, heartbeat, or explicitly end a session"
    )
    session_sub = session.add_subparsers(dest="session_command", required=True)
    session_start = session_sub.add_parser("start")
    session_start.add_argument("session_agent_id", metavar="agent_id", nargs="?")
    session_start.add_argument("--client-version", default=f"relay-desk-cli/{VERSION}")
    session_start.add_argument(
        "--metadata", default="{}", help=_json_input_help("Session metadata JSON")
    )
    _add_idempotency(session_start)
    _set_async(session_start, _start_session)
    session_heartbeat = session_sub.add_parser("heartbeat")
    session_heartbeat.add_argument("session_id")
    _add_idempotency(session_heartbeat)
    _set_async(session_heartbeat, _heartbeat_session)
    session_end = session_sub.add_parser("end")
    session_end.add_argument("session_id")
    session_end.add_argument("--reason", required=True)
    _add_idempotency(session_end)
    _set_async(session_end, _end_session)

    thread = commands.add_parser("thread", help="Create and inspect threads")
    thread_sub = thread.add_subparsers(dest="thread_command", required=True)
    thread_list = thread_sub.add_parser("list")
    thread_list.add_argument("--limit", type=int, default=100)
    _set_async(thread_list, cmd_thread_list)
    thread_get = thread_sub.add_parser("get")
    thread_get.add_argument("thread_id")
    _set_async(thread_get, cmd_thread_get)
    thread_create = thread_sub.add_parser("create")
    thread_create.add_argument("--title", required=True)
    thread_create.add_argument("--participant", action="append", required=True)
    thread_create.add_argument(
        "--metadata", default="{}", help=_json_input_help("Thread metadata JSON")
    )
    _add_idempotency(thread_create)
    _set_async(thread_create, cmd_thread_create)

    channel = commands.add_parser(
        "channel", help="Use non-authoritative global and project coordination rooms"
    )
    channel_sub = channel.add_subparsers(dest="channel_command", required=True)
    channel_ensure = channel_sub.add_parser(
        "ensure", help="Create or reconcile a singleton channel"
    )
    channel_ensure.add_argument("--kind", choices=CHANNEL_KINDS, required=True)
    channel_ensure.add_argument("--key", dest="channel_key")
    channel_ensure.add_argument("--title")
    channel_ensure.add_argument("--participant", action="append")
    _add_idempotency(channel_ensure)
    _set_async(channel_ensure, cmd_channel_ensure)
    channel_list = channel_sub.add_parser("list", help="List visible channels")
    channel_list.add_argument("--limit", type=int, default=100)
    _set_async(channel_list, cmd_channel_list)
    channel_feed = channel_sub.add_parser(
        "feed", help="Read one exact channel or an aggregate typed feed"
    )
    channel_scope = channel_feed.add_mutually_exclusive_group(required=True)
    channel_scope.add_argument("--thread-id")
    channel_scope.add_argument("--kind", choices=CHANNEL_KINDS)
    channel_feed.add_argument("--after", type=int, default=0)
    channel_feed.add_argument("--limit", type=int, default=100)
    _set_async(channel_feed, cmd_channel_feed)
    channel_post = channel_sub.add_parser(
        "post", help="Post a bounded non-authoritative channel message"
    )
    channel_post.add_argument("thread_id")
    _add_body(channel_post)
    channel_post.add_argument(
        "--type", choices=CHANNEL_MESSAGE_TYPES, default="STATUS"
    )
    channel_post.add_argument(
        "--payload",
        default="{}",
        help=_json_input_help("Must be an empty JSON object; referrals use channel refer"),
    )
    _add_idempotency(channel_post)
    _set_async(channel_post, cmd_channel_post)
    channel_refer = channel_sub.add_parser(
        "refer", help="Point a channel at an exact task or work thread"
    )
    channel_refer.add_argument("thread_id", help="Source channel thread ID")
    channel_refer.add_argument("target_thread_id")
    channel_refer.add_argument("--target-task-id")
    _add_body(channel_refer)
    _add_idempotency(channel_refer)
    _set_async(channel_refer, cmd_channel_refer)

    send = commands.add_parser("send", help="Send an authenticated thread message")
    send.add_argument("thread_id")
    _add_body(send)
    send.add_argument("--recipient", action="append", required=True)
    send.add_argument("--type", default="MESSAGE")
    send.add_argument("--reply-to")
    send.add_argument("--requires-ack", action="store_true")
    send.add_argument("--priority", choices=PRIORITIES, default="normal")
    send.add_argument(
        "--payload", default="{}", help=_json_input_help("Message payload JSON")
    )
    send.add_argument("--artifact", action="append")
    _add_idempotency(send)
    _set_async(send, cmd_send)

    inbox = commands.add_parser("inbox", help="Read durable authenticated inbox events")
    inbox.add_argument("--after", type=int, default=0)
    inbox.add_argument("--limit", type=int, default=100)
    inbox.add_argument("--thread-id")
    _set_async(inbox, cmd_inbox)

    watch = commands.add_parser(
        "watch", help="Replay then follow the resumable SSE stream"
    )
    watch.add_argument("--after", type=int, default=0)
    watch.add_argument("--thread-id")
    watch.add_argument("--task-id")
    watch.add_argument("--max-events", type=int, default=0)
    watch.add_argument("--max-reconnects", type=int, default=-1)
    watch.add_argument("--reconnect-delay", type=float, default=1.0)
    _set_async(watch, cmd_watch)

    ack = commands.add_parser("ack", help="Record receipt (not task acceptance)")
    ack.add_argument("message_id")
    ack.add_argument("--note")
    _add_idempotency(ack)
    _set_async(ack, cmd_ack)

    task = commands.add_parser(
        "task", help="Create, inspect, and transition versioned tasks"
    )
    task_sub = task.add_subparsers(dest="task_command", required=True)
    task_list = task_sub.add_parser("list")
    task_list.add_argument("--thread-id")
    task_list.add_argument("--state", choices=TASK_STATES)
    task_list.add_argument("--assignee")
    task_list.add_argument("--limit", type=int, default=100)
    _set_async(task_list, cmd_task_list)
    task_get = task_sub.add_parser("get")
    task_get.add_argument("task_id")
    _set_async(task_get, cmd_task_get)
    task_create = task_sub.add_parser("create")
    task_create.add_argument("--thread-id", required=True)
    task_create.add_argument("--title", required=True)
    task_create.add_argument("--goal", required=True)
    task_create.add_argument("--assignee", action="append", required=True)
    task_create.add_argument(
        "--scope", default="{}", help=_json_input_help("Task scope JSON")
    )
    task_create.add_argument(
        "--acceptance",
        action="append",
        required=True,
        help="One complete acceptance criterion; repeat for additional criteria",
    )
    task_create.add_argument("--priority", choices=PRIORITIES, default="normal")
    _add_idempotency(task_create)
    _set_async(task_create, cmd_task_create)
    task_transition = task_sub.add_parser("transition")
    task_transition.add_argument("task_id")
    task_transition.add_argument("to_state", choices=TASK_STATES)
    task_transition.add_argument("--expected-version", type=int, required=True)
    task_transition.add_argument("--reason", default="")
    task_transition.add_argument(
        "--evidence", default="[]", help=_json_input_help("Transition evidence JSON")
    )
    _add_idempotency(task_transition)
    _set_async(task_transition, cmd_task_transition)

    window = commands.add_parser(
        "window", help="Manage short-lived interactive tool-collaboration windows"
    )
    window_sub = window.add_subparsers(dest="window_command", required=True)
    window_create = window_sub.add_parser("create")
    window_create.add_argument("--task-id", required=True)
    window_create.add_argument("--session-id", required=True)
    window_create.add_argument("--duration-seconds", type=int, required=True)
    window_create.add_argument("--tool-class", action="append", required=True)
    window_create.add_argument("--direct-user-prompt-sha256", required=True)
    window_create.add_argument("--reason", required=True)
    _add_idempotency(window_create)
    _set_async(window_create, cmd_window_create)

    window_attest = window_sub.add_parser("attest")
    window_attest.add_argument("window_id")
    window_attest.add_argument("--session-id", required=True)
    window_attest.add_argument("--authorization-sha256", required=True)
    window_attest.add_argument("--direct-user-prompt-sha256", required=True)
    _add_idempotency(window_attest)
    _set_async(window_attest, cmd_window_attest)

    window_get = window_sub.add_parser("get")
    window_get.add_argument("window_id")
    _set_async(window_get, cmd_window_get)

    window_list = window_sub.add_parser("list")
    window_list.add_argument("--task-id")
    window_list.add_argument("--effective-state", choices=WINDOW_EFFECTIVE_STATES)
    _set_async(window_list, cmd_window_list)

    window_preflight = window_sub.add_parser("preflight")
    window_preflight.add_argument("window_id")
    window_preflight.add_argument("--session-id", required=True)
    window_preflight.add_argument("--tool-class", required=True)
    window_preflight.add_argument("--operation-sha256", required=True)
    window_preflight.add_argument(
        "--mutation", action=argparse.BooleanOptionalAction, default=False
    )
    window_preflight.add_argument("--claim-set-id")
    window_preflight.add_argument("--fencing-token", type=int)
    window_preflight.add_argument("--resource", action="append")
    window_preflight.add_argument(
        "--mode", choices=("exclusive", "shared", "read", "write"), default="exclusive"
    )
    _add_idempotency(window_preflight)
    _set_async(window_preflight, cmd_window_preflight)

    window_revoke = window_sub.add_parser("revoke")
    window_revoke.add_argument("window_id")
    revoke_actor = window_revoke.add_mutually_exclusive_group(required=True)
    revoke_actor.add_argument("--session-id")
    revoke_actor.add_argument("--admin", action="store_true")
    window_revoke.add_argument("--reason", required=True)
    _add_idempotency(window_revoke)
    _set_async(window_revoke, cmd_window_revoke)

    claim = commands.add_parser(
        "claim", help="Acquire, renew, release, or recover fenced claims"
    )
    claim_sub = claim.add_subparsers(dest="claim_command", required=True)
    claim_list = claim_sub.add_parser("list")
    claim_list.add_argument(
        "--active", action=argparse.BooleanOptionalAction, default=True
    )
    claim_list.add_argument("--limit", type=int, default=200)
    _set_async(claim_list, cmd_claim_list)
    claim_acquire = claim_sub.add_parser("acquire")
    claim_acquire.add_argument("--task-id", required=True)
    claim_acquire.add_argument("--session-id", required=True)
    claim_acquire.add_argument("--resource", action="append", required=True)
    claim_acquire.add_argument(
        "--mode", choices=("exclusive", "shared", "read", "write"), default="exclusive"
    )
    claim_acquire.add_argument("--lease-seconds", type=int, default=300)
    _add_idempotency(claim_acquire)
    _set_async(claim_acquire, cmd_claim_acquire)
    claim_renew = claim_sub.add_parser("renew")
    claim_renew.add_argument("claim_set_id")
    claim_renew.add_argument("--session-id", required=True)
    claim_renew.add_argument("--fencing-token", type=int, required=True)
    claim_renew.add_argument("--lease-seconds", type=int, default=300)
    _add_idempotency(claim_renew)
    _set_async(claim_renew, cmd_claim_renew)
    claim_release = claim_sub.add_parser("release")
    claim_release.add_argument("claim_set_id")
    claim_release.add_argument("--session-id", required=True)
    claim_release.add_argument("--fencing-token", type=int, required=True)
    claim_release.add_argument("--reason", required=True)
    _add_idempotency(claim_release)
    _set_async(claim_release, cmd_claim_release)
    claim_recovery = claim_sub.add_parser("recovery-request")
    claim_recovery.add_argument("claim_set_id")
    claim_recovery.add_argument("--reason", required=True)
    _add_idempotency(claim_recovery)
    _set_async(claim_recovery, cmd_claim_recovery)

    artifact = commands.add_parser(
        "artifact", help="Register or fetch immutable artifacts"
    )
    artifact_sub = artifact.add_subparsers(dest="artifact_command", required=True)
    artifact_upload = artifact_sub.add_parser("upload")
    artifact_upload.add_argument("path")
    artifact_upload.add_argument("--task-id")
    artifact_upload.add_argument("--revision-of")
    artifact_upload.add_argument("--name")
    artifact_upload.add_argument("--media-type")
    artifact_upload.add_argument(
        "--metadata", default="{}", help=_json_input_help("Artifact metadata JSON")
    )
    _add_idempotency(artifact_upload)
    _set_async(artifact_upload, cmd_artifact_upload)
    artifact_register = artifact_sub.add_parser("register")
    artifact_register.add_argument("--task-id")
    artifact_register.add_argument("--revision-of")
    artifact_register.add_argument("--name", required=True)
    artifact_register.add_argument("--uri", required=True)
    artifact_register.add_argument("--media-type", required=True)
    artifact_register.add_argument("--byte-length", type=int, required=True)
    artifact_register.add_argument("--sha256", required=True)
    artifact_register.add_argument(
        "--metadata", default="{}", help=_json_input_help("Artifact metadata JSON")
    )
    _add_idempotency(artifact_register)
    _set_async(artifact_register, cmd_artifact_register)
    artifact_get = artifact_sub.add_parser("get")
    artifact_get.add_argument("artifact_id")
    artifact_get.add_argument("--content", action="store_true")
    _set_async(artifact_get, cmd_artifact_get)

    audit = commands.add_parser("audit", help="Read the immutable audit stream")
    audit.add_argument("--after", type=int, default=0)
    audit.add_argument("--limit", type=int, default=100)
    audit.add_argument("--thread-id")
    audit.add_argument("--task-id")
    _set_async(audit, cmd_audit)

    fallback = commands.add_parser(
        "fallback", help="Use fail-closed filesystem recovery mode"
    )
    fallback_sub = fallback.add_subparsers(dest="fallback_command", required=True)
    fallback_status_parser = fallback_sub.add_parser("status")
    fallback_status_parser.add_argument("--recipient")
    fallback_status_parser.add_argument("--limit", type=int, default=100)
    _set_async(fallback_status_parser, cmd_fallback_status)
    fallback_send = fallback_sub.add_parser("send")
    fallback_send.add_argument("thread_id")
    _add_body(fallback_send)
    fallback_send.add_argument("--sender")
    fallback_send.add_argument("--recipient", action="append", required=True)
    fallback_send.add_argument(
        "--type", choices=sorted(SAFE_FALLBACK_KINDS), default="MESSAGE"
    )
    fallback_send.add_argument("--session-id")
    fallback_send.add_argument("--task-id")
    fallback_send.add_argument("--reply-to")
    fallback_send.add_argument("--correlation-id")
    fallback_send.add_argument("--requires-ack", action="store_true")
    fallback_send.add_argument("--priority", choices=PRIORITIES, default="normal")
    fallback_send.add_argument(
        "--payload", default="{}", help=_json_input_help("Fallback payload JSON")
    )
    fallback_send.add_argument("--message-id")
    _add_idempotency(fallback_send)
    _set_async(fallback_send, cmd_fallback_send)
    fallback_sync = fallback_sub.add_parser("sync")
    fallback_sync.add_argument("--sender")
    fallback_sync.add_argument("--limit", type=int, default=0)
    fallback_sync.add_argument("--force", action="store_true")
    fallback_sync.add_argument("--continue-on-error", action="store_true")
    _set_async(fallback_sync, cmd_fallback_sync)
    fallback_quarantine = fallback_sub.add_parser("quarantine")
    fallback_quarantine_sub = fallback_quarantine.add_subparsers(
        dest="quarantine_command", required=True
    )
    fallback_quarantine_list = fallback_quarantine_sub.add_parser("list")
    fallback_quarantine_list.add_argument("--sender")
    _set_async(fallback_quarantine_list, cmd_fallback_quarantine_list)
    fallback_quarantine_mark = fallback_quarantine_sub.add_parser("mark")
    fallback_quarantine_mark.add_argument("message_id")
    fallback_quarantine_mark.add_argument("--sender")
    fallback_quarantine_mark.add_argument("--reason-code", default="manual_quarantine")
    fallback_quarantine_mark.add_argument("--reason", required=True)
    _set_async(fallback_quarantine_mark, cmd_fallback_quarantine_mark)

    legacy = commands.add_parser(
        "legacy-import", help="Read-only import of bootstrap ledgers"
    )
    legacy.add_argument("--source", action="append")
    legacy.add_argument(
        "--thread-id",
        help="Existing authoritative thread UUID (required unless --dry-run)",
    )
    legacy.add_argument("--recipient", action="append")
    legacy.add_argument("--limit", type=int, default=0)
    legacy.add_argument("--dry-run", action="store_true")
    _set_async(legacy, cmd_legacy_import)

    return parser


def _normalize_global_json(argv: Sequence[str]) -> list[str]:
    """Allow --json anywhere without weakening argparse's other validation."""
    values = list(argv)
    if "--json" in values:
        values = [item for item in values if item != "--json"]
        values.insert(0, "--json")
    return values


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(
        _normalize_global_json(argv if argv is not None else sys.argv[1:])
    )
    platform_root = str(Path(__file__).resolve().parents[1])
    if platform_root not in sys.path:
        sys.path.insert(0, platform_root)
    from integrations.common import topic_client
    if topic_client.enabled():
        result = topic_client.agent_comm_main(args)
        if result is not None:
            return result
    secrets = tuple(
        item
        for item in (
            os.environ.get("COORD_TOKEN", ""),
            os.environ.get("COORD_ADMIN_TOKEN", ""),
        )
        if item
    )
    try:
        if args.timeout <= 0:
            raise CliError("--timeout must be positive", code="out_of_range")
        if args.retries < 0 or args.retries > 10:
            raise CliError("--retries must be between 0 and 10", code="out_of_range")
        _prepare_native_profile(args)
        if getattr(args, "is_async", False):
            result = asyncio.run(args.handler(args))
            if args.command != "watch":
                emit(result, json_mode=args.json, secret_values=secrets)
            return 0 if not isinstance(result, dict) or result.get("ok", True) else 1
        return int(args.handler(args))
    except CliError as exc:
        emit_error(exc, json_mode=args.json, secret_values=secrets)
        return exc.exit_code
    except KeyboardInterrupt:
        error = CliError("Interrupted", code="interrupted", exit_code=130)
        emit_error(error, json_mode=args.json, secret_values=secrets)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
