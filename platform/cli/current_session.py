#!/usr/bin/env python3
"""One-command Codex Relay connection using the exact harness and hook state.

No latest-session lookup, peer-session attachment, global inbox, or exported
credential is involved. The hook remains the owner of locking and cursors.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager, nullcontext
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import queue
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import uuid
from typing import Any

try:
    from integrations.common import native_profile_dispatch as native_profile
except ModuleNotFoundError:
    # session.py invokes this file directly, without a platform package path.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from integrations.common import native_profile_dispatch as native_profile

HOOK_PATH = Path(__file__).resolve().parents[1] / "integrations/codex/relay_hook.py"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integrations" / "common"))
try:
    import peer_lane  # noqa: E402  (shared lane contract, stdlib only)
except ImportError:  # pragma: no cover - exercised only on a broken install
    peer_lane = None
SESSION_ROOT = Path(os.getenv("CODEX_HOME", str(Path.home() / ".codex"))) / "sessions"
CLAUDE_ROOT = Path.home() / ".claude"


class ContextError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def load_hook(agent: str = "codex", *, native: bool = False):
    spec = importlib.util.spec_from_file_location("relay_current_hook", HOOK_PATH)
    if spec is None or spec.loader is None:
        raise ContextError("hook_unavailable", "Relay hook installation is missing")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if agent == "claude":
        # Shared client state is independent of Claude-owned hook/config files.
        root = Path(os.getenv("RELAY_CURRENT_STATE_ROOT", str(Path.home() / ".relay-desk/current"))) / agent
        module.AGENT_ID = agent
        module.PEER_ID = "codex"
        module.VAULT_KEY = "agent_coordination_claude"
        module.INTERACTIVE_VAULT_KEY = "agent_coordination_claude"
        module.STATE_PATH = root / "state.json"
        module.SUMMARY_PATH = root / "index.md"
        module.CONTEXT_SUMMARY_ROOT = root / "contexts"
    if native:
        module.REQUEST_TIMEOUT = min(2.0, module.REQUEST_TIMEOUT)
        return module
    # Manual commands can wait longer than lifecycle hooks. Retry each frozen
    # HTTP operation, including its idempotency key, without rotating identity.
    module.REQUEST_TIMEOUT = max(15.0, module.REQUEST_TIMEOUT)
    request = module.request_json
    def reliable_request(*args, **kwargs):
        for attempt in range(2):
            try:
                return request(*args, **kwargs)
            except urllib.error.HTTPError as exc:
                if attempt or exc.code not in {429, 500, 502, 503, 504}:
                    raise
            except (urllib.error.URLError, TimeoutError):
                if attempt:
                    raise
    module.request_json = reliable_request
    return module


@contextmanager
def _profile_environment(environment):
    """Apply routing only for this synchronous CLI operation, then restore it."""
    original = dict(os.environ)
    try:
        os.environ.clear()
        os.environ.update(environment)
        yield
    finally:
        os.environ.clear()
        os.environ.update(original)


def _route_fingerprint(descriptor: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(descriptor, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _effective_route(hook, selection):
    if selection.selected:
        return dict(selection.descriptor), selection.fingerprint
    origin = getattr(hook, "SERVICE_URL", os.getenv("RELAY_DESK_URL", "http://127.0.0.1:27831")).rstrip("/")
    parsed = urllib.parse.urlsplit(origin)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ContextError("transport_origin_invalid", "The explicit Relay origin must not contain credentials, query parameters, or a fragment")
    return native_profile.transport_route(hook.AGENT_ID, origin)


def _record_route(record, agent):
    descriptor = record.get("transport_descriptor") if isinstance(record, dict) else None
    fingerprint = record.get("transport_fingerprint") if isinstance(record, dict) else None
    if not isinstance(descriptor, dict) or descriptor.get("agent_id") != agent:
        return None
    if descriptor.get("mode") not in {"protected", "lan_declared"}:
        return None
    if not isinstance(descriptor.get("origin"), str) or not descriptor["origin"]:
        return None
    if any(not isinstance(value, str) for value in descriptor.values()):
        return None
    if fingerprint != _route_fingerprint(descriptor):
        return None
    return descriptor, fingerprint


def _generation_identity(generation):
    return {field: generation.get(field) for field in ("generation", "creation_nonce")} if isinstance(generation, dict) else None


def _validate_source_generation_route(state, key, agent, source_route):
    generation = state.get("interactive_session_generations", {}).get(key)
    stamped = isinstance(generation, dict) and any(
        field in generation for field in ("transport_descriptor", "transport_fingerprint"))
    route = _record_route(generation, agent)
    # Legacy protected sessions may predate generation route stamps. A partial
    # or contradictory stamp is never legacy evidence, nor is an untracked LAN
    # generation: neither can authorize ending a source session.
    if ((stamped and route != source_route)
            or (not stamped and source_route[0]["mode"] != "protected")):
        raise ContextError("transport_source_invalid", "The source session generation does not match its recorded transport")


def require_profile_session(agent: str, payload: dict[str, str], selection: Any) -> dict[str, str]:
    """Return only an existing exact transport-bound session; never do HTTP."""
    if not selection.selected or os.getenv("RELAY_DISPATCH_ACTIVE") == "1":
        raise ContextError("root_gateway_required", "A selected exact interactive root context is required")
    with _profile_environment(selection.environment):
        hook = load_hook() if agent == "codex" else load_hook(agent)
        if hook.AGENT_ID != agent:
            raise ContextError("root_gateway_required", "The selected agent does not match the current interactive identity")
        with hook.ContextLock(hook.hook_context_key(payload)):
            state = hook.load_state()
            key, context = hook.context_record(state, payload, create=False)
            record = state.get("interactive_sessions", {}).get(key)
            mapping = hook._validated_session_mapping(state, key, context, record) if context else None
            route = _record_route(record, agent)
            generation_route = _record_route(state.get("interactive_session_generations", {}).get(key), agent)
            if (not mapping or not route or route != (dict(selection.descriptor), selection.fingerprint)
                    or generation_route != route or context.get("transport_transition")
                    or hook._session_end_tombstone_exists(key)):
                raise ContextError("transport_reconnect_required", "Run this exact context's connect --rotate-transport before using the selected profile")
            return {"session_id": mapping[0], "context_sha256": key,
                    "transport_fingerprint": selection.fingerprint}


def _source_environment(descriptor, original):
    environment = dict(original)
    environment.update(RELAY_DESK_URL=descriptor["origin"], COORD_URL=descriptor["origin"],
                       RELAY_DESK_AGENT_ID=descriptor["agent_id"], COORD_AGENT_ID=descriptor["agent_id"])
    environment.pop("RELAY_DESK_LAN_DECLARED_IDENTITY", None)
    environment.pop("RELAY_DESK_CA_FILE", None)
    if descriptor.get("ca_file"):
        environment["RELAY_DESK_CA_FILE"] = descriptor["ca_file"]
    if descriptor["mode"] == "lan_declared":
        environment["RELAY_DESK_LAN_DECLARED_IDENTITY"] = "1"
        for name in ("COORD_TOKEN", "COORD_ADMIN_TOKEN", "COORD_SESSION_ID", "RELAY_DESK_TOKEN", "RELAY_DESK_INTERACTIVE_TOKEN"):
            environment.pop(name, None)
    try:
        actual, _fingerprint = native_profile.transport_route(descriptor["agent_id"], descriptor["origin"], environment)
    except Exception:
        raise ContextError("transport_source_changed", "The stamped source transport can no longer be validated") from None
    if actual != descriptor:
        raise ContextError("transport_source_changed", "The stamped source transport can no longer be validated")
    return environment


def _rotate_transport(hook, state, payload, descriptor, fingerprint, original, *, native_authorization_id=None):
    """Explicit, durable old-route teardown under the caller's ContextLock."""
    key, context = hook.context_record(state, payload, create=False)
    record = state.get("interactive_sessions", {}).get(key)
    mapping = hook._validated_session_mapping(state, key, context, record) if context else None
    transition = context.get("transport_transition") if context else None
    if transition:
        if native_authorization_id is not None and transition.get('native_authorization_id') != native_authorization_id:
            raise ContextError('transport_transition_pending', 'A different owner transition is pending')
        if (transition.get("target_fingerprint") != fingerprint
                or transition.get("target_descriptor") != descriptor):
            raise ContextError("transport_transition_pending", "Retry the same explicit transport transition before selecting another route")
        if transition.get("phase") == "ended":
            generation = state.get("interactive_session_generations", {}).get(key)
            if _generation_identity(generation) != transition.get("target_generation") or (record is not None and not mapping):
                raise ContextError("transport_transition_invalid", "The transport transition no longer matches its exact session generation")
            # A prior destination create may have committed before the caller
            # received its response. The durable generation is reused.
            return
        if (transition.get("phase") != "ending" or not mapping
                or mapping[0] != transition.get("source_session_id")
                or record.get("session_generation") != transition.get("source_generation")
                or record.get("creation_nonce") != transition.get("source_creation_nonce")
                or _record_route(record, hook.AGENT_ID) != (transition.get("source_descriptor"), transition.get("source_fingerprint"))):
            raise ContextError("transport_transition_invalid", "The transport transition does not match the exact prior session")
        _validate_source_generation_route(state, key, hook.AGENT_ID,
                                          (transition["source_descriptor"], transition["source_fingerprint"]))
    else:
        route = _record_route(record, hook.AGENT_ID)
        if not mapping or not route:
            raise ContextError("transport_source_untracked", "First connect with --protected on the verified original route to record this exact session's source transport")
        _validate_source_generation_route(state, key, hook.AGENT_ID, route)
        if route == (descriptor, fingerprint):
            return
        if hook._session_end_tombstone_exists(key):
            raise ContextError("session_end_pending", "Resolve this exact context's pending lifecycle end on its original route before rotating transport")
        transition = {
            "phase": "ending", "source_descriptor": route[0], "source_fingerprint": route[1],
            "source_session_id": mapping[0], "source_generation": record["session_generation"],
            "source_creation_nonce": record["creation_nonce"],
            "target_descriptor": descriptor, "target_fingerprint": fingerprint,
        }
        if native_authorization_id is not None:
            transition['native_authorization_id'] = native_authorization_id
        context["transport_transition"] = transition
        hook.save_state(state)
    # Do not reuse SessionEnd: this is an explicit owner migration, not a
    # harness lifecycle event. Only the old request transport is borrowed;
    # all state writes retain the current module's exact-context lock/merge.
    with _profile_environment(_source_environment(transition["source_descriptor"], original)):
        source = (load_hook(hook.AGENT_ID, native=True) if native_authorization_id is not None else
                  load_hook() if hook.AGENT_ID == "codex" else load_hook(hook.AGENT_ID))
        try:
            response = source.request_json("POST", f"/v1/sessions/{mapping[0]}/end",
                                           {"reason": "Explicit owner transport rotation"},
                                           idempotency_key=f"codex-interactive-transport-end:{mapping[0]}",
                                           interactive=True, session_id=mapping[0])
            ended = source.data_object(response).get("session", {})
            if ended.get("session_id") != mapping[0] or not ended.get("ended_at"):
                raise ValueError("unconfirmed_session_end")
        except urllib.error.HTTPError as exc:
            try:
                body = exc.read(32769)
                code = json.loads(body).get("error", {}).get("code") if len(body) <= 32768 else None
            except Exception:
                code = None
            rejected_lan_source = (
                transition["source_descriptor"]["mode"] == "lan_declared"
                and os.getenv("RELAY_DESK_LAN_DECLARED_IDENTITY") == "1"
                and (exc.code, code) == (403, "lan_session_source_mismatch")
            )
            # This exact LAN answer proves the source-bound session cannot be
            # used from this route. Preserve its server history, drop only the
            # local cached mapping, and retain the existing thread and cursors.
            if ((exc.code, code) not in {(404, "session_not_found"), (409, "session_ended")}
                    and not rejected_lan_source):
                raise ContextError("transport_end_unresolved", "Prior transport teardown is unresolved; retry the same connect --rotate-transport") from None
        except Exception:
            raise ContextError("transport_end_unresolved", "Prior transport teardown is unresolved; retry the same connect --rotate-transport") from None
    state["interactive_sessions"].pop(key, None)
    generation = hook._session_generation(state, key, rotate=True)
    transition["phase"] = "ended"
    transition["target_generation"] = _generation_identity(generation)
    context["interactive_transport"] = {"state": "replacing", "reason": "explicit_transport_rotation", "updated_at": hook.utc_now()}
    hook.save_state(state)


def _prepare_transport(hook, state, payload, selection, *, rotate=False, original=None):
    descriptor, fingerprint = _effective_route(hook, selection)
    key, context = hook.context_record(state, payload, create=False)
    record = state.get("interactive_sessions", {}).get(key)
    route = _record_route(record, hook.AGENT_ID)
    transition = context.get("transport_transition") if context else None
    if transition or (route and route != (descriptor, fingerprint)):
        if not rotate:
            raise ContextError("transport_reconnect_required", "A route change requires this exact context's connect --rotate-transport")
        _rotate_transport(hook, state, payload, descriptor, fingerprint, original or {})
    elif selection.selected and not route and (record is not None or key in state.get("interactive_session_generations", {})):
        raise ContextError("transport_source_untracked", "First connect with --protected on the verified original route; an untracked cached session cannot switch transport")
    return descriptor, fingerprint


def _stamp_transport(hook, state, payload, route):
    key, context = hook.context_record(state, payload, create=False)
    record = state.get("interactive_sessions", {}).get(key)
    if not context or not hook._validated_session_mapping(state, key, context, record):
        raise ContextError("transport_binding_invalid", "The verified connection no longer has an exact owned session mapping")
    record["transport_descriptor"], record["transport_fingerprint"] = route
    context.pop("transport_transition", None)
    hook.save_state(state)


def native_source_idle(agent, session_id, environment):
    """Fresh, bounded source observations; this is not a server-side lease."""
    with _profile_environment(environment):
        source = load_hook(agent, native=True)
        source.heartbeat_interactive_session(session_id, 'NativeTransportMigration', {})
        query = urllib.parse.urlencode({'active': 'true', 'limit': 500, 'owner_session_id': session_id})
        claim_result = source.data_object(source.request_json('GET', '/v1/claims?' + query,
            interactive=True, session_id=session_id))
        if claim_result.get('owner_session_id') != session_id:
            return False  # An old server may ignore the requested ownership filter.
        claims = claim_result.get('claims')
        windows = source.data_object(source.request_json('GET', '/v1/collaboration-windows?limit=500',
            interactive=True, session_id=session_id)).get('windows')
    if (not isinstance(claims, list) or not isinstance(windows, list)
            or len(claims) >= 500 or len(windows) >= 500):
        return False  # These APIs have no cursor; a full page cannot prove idle.
    for claim in claims:
        if not isinstance(claim, dict) or claim.get('owner_session_id') != session_id: return False
        return False  # Any owned active/recovery row blocks, including expired leases.
    for window in windows:
        if not isinstance(window, dict) or not isinstance(window.get('participants'), list): return False
        participants = window['participants']
        if any(not isinstance(item, dict) for item in participants): return False
        owned = (window.get('requested_by_session_id') == session_id
                 or any(item.get('session_id') == session_id for item in participants))
        if owned and window.get('effective_state') not in {'expired', 'revoked', 'closed'}:
            return False
    return True


@contextmanager
def _hook_environment(hook, environment):
    previous = hook.SERVICE_URL
    with _profile_environment(environment):
        hook.SERVICE_URL = environment.get('RELAY_DESK_URL', previous).rstrip('/')
        try:
            yield
        finally:
            hook.SERVICE_URL = previous


def native_codex_transport(hook, payload, profile, original, event, *, owner_manual=False):
    """An actual root hook/resolved owner performs only its own transition."""
    api = native_profile
    agent = hook.AGENT_ID
    if original.get('RELAY_DISPATCH_ACTIVE') == '1' or os.getenv('RELAY_DISPATCH_ACTIVE') == '1':
        raise api.RouteUnresolved('Interactive owner required for migration')
    policy = api.migration_policy(profile, agent, payload)
    if (not policy or (not owner_manual and not api._native_root(agent, payload, event))
            or profile.get('enabled') is not True or not api.component_enabled(profile, 'relay')):
        return api.environment(profile, agent, payload, original, native=not owner_manual, event=event)
    source_env = api.environment(profile, agent, payload, original, native=not owner_manual, event=event)
    if event in {'SessionEnd', 'StopFailure'}:
        return source_env
    target_env = api.environment(profile, agent, payload, original, migration_target=True)
    descriptor, fingerprint = api.transport_route(agent, api.RELAY_ORIGIN, target_env)
    with hook.ContextLock(hook.hook_context_key(payload)):
        state = hook.load_state()
        key, context = hook.context_record(state, payload, create=False)
        record = state.get('interactive_sessions', {}).get(key)
        mapping = hook._validated_session_mapping(state, key, context, record) if context else None
        route = _record_route(record, agent)
        reserved_route = _record_route(state.get('interactive_session_generations', {}).get(key), agent)
        transition = context.get('transport_transition') if context else None
        def finish_manual_reservation():
            # The manual caller next validates a complete mapping. Complete
            # only this owner's already durable destination reservation here;
            # an ambiguous response leaves its generation/nonce for retry.
            if owner_manual:
                with _hook_environment(hook, target_env):
                    session_id = hook.ensure_interactive_session(payload, event='NativeTransportMigration', state=state)
                    if not session_id:
                        raise api.RouteUnresolved('Native destination creation remains pending')
                    _stamp_transport(hook, state, payload, (descriptor, fingerprint))
            return target_env
        if route == (descriptor, fingerprint) and not transition:
            return target_env
        if (record is None and context and context.get('native_transport_authorization_id')
                and reserved_route == (descriptor, fingerprint) and not transition):
            return finish_manual_reservation()
        if owner_manual:
            prior = route[0] if route else reserved_route[0] if reserved_route else None
            source_env = api.source_environment(profile, agent, prior, original)
        if transition and not transition.get('native_authorization_id'):
            raise api.RouteUnresolved('Explicit owner transition remains pending')
        if not transition:
            if not policy['enabled']:
                return source_env
            try:
                if not api._lan_ready(profile, agent):
                    return source_env
                if hook._session_end_tombstone_exists(key):
                    with _hook_environment(hook, source_env):
                        if not hook.retry_pending_session_end(payload, state): return source_env
                    record = state.get('interactive_sessions', {}).get(key)
                    mapping = hook._validated_session_mapping(state, key, context, record) if context else None
                if record is not None and not mapping:
                    return source_env
                if mapping and not native_source_idle(agent, mapping[0], source_env):
                    return source_env
            except Exception:
                return source_env
            if mapping and route is None:
                # The authenticated source heartbeat above proves this exact
                # legacy mapping before we record its reviewed protected route.
                source_descriptor, source_fingerprint = api.transport_route(agent, source_env['RELAY_DESK_URL'], source_env)
                if source_descriptor['mode'] != 'protected':
                    return source_env
                route = (source_descriptor, source_fingerprint)
                hook._stamp_route(record, route)
                hook._stamp_route(state['interactive_session_generations'][key], route)
                hook.save_state(state)
            if not mapping:
                # A resumed root with no cached source session creates its own
                # destination normally. Never manufacture a source session to end.
                if context is None:
                    key, context = hook.context_record(state, payload, create=True)
                generation = hook._session_generation(state, key, rotate=True)
                hook._stamp_route(generation, (descriptor, fingerprint))
                context['native_transport_authorization_id'] = policy['authorization_id']
                hook.save_state(state)
                return finish_manual_reservation()
        authorization = (transition.get('native_authorization_id') if transition else policy['authorization_id'])
        with _hook_environment(hook, target_env):
            try:
                _rotate_transport(hook, state, payload, descriptor, fingerprint, original,
                                  native_authorization_id=authorization)
                with hook.allow_manual_transport_transition(state, payload):
                    session_id = hook.ensure_interactive_session(payload, event='NativeTransportMigration', state=state)
                if not session_id:
                    raise api.RouteUnresolved('Native destination creation remains pending')
                _stamp_transport(hook, state, payload, (descriptor, fingerprint))
                context['native_transport_authorization_id'] = authorization
                hook.save_state(state)
            except api.RouteUnresolved:
                raise
            except Exception as error:
                raise api.RouteUnresolved('Native transport transition remains pending') from error
        return target_env


def normalized(path: str) -> str:
    return os.path.normcase(str(Path(path).resolve())).replace("\\", "/").rstrip("/").casefold()


def git_identity(workspace: str) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-C", workspace, "rev-parse", "--path-format=absolute", "--git-common-dir"],
            capture_output=True, text=True, timeout=5, check=False,
        )
        return normalized(result.stdout.strip()) if result.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def find_codex_executable() -> str | None:
    """Prefer PATH, then accept one unambiguous Windows Desktop CLI bundle.

    Discovery does not execute the CLI or establish any task/session identity.
    Missing or ambiguous installations retain the existing fail-closed result.
    """
    executable = shutil.which("codex.exe" if os.name == "nt" else "codex")
    if executable or os.name != "nt":
        return executable
    local_app_data = os.getenv("LOCALAPPDATA")
    if not local_app_data:
        return None
    try:
        base = Path(local_app_data)
        if not base.is_absolute():
            return None
        bundle_root = base / "OpenAI" / "Codex" / "bin"
        candidates = [path for path in bundle_root.glob("*/codex.exe") if path.is_file() and not path.is_symlink()]
    except (OSError, ValueError):
        return None
    return str(candidates[0]) if len(candidates) == 1 else None


def native_thread_metadata(harness_id: str) -> dict[str, Any]:
    """Read one exact native task's metadata without resuming it or reading turns.

    Older Desktop rollouts can live outside CODEX_HOME/sessions. The app-server
    owns that path mapping; scanning other task folders or guessing cwd does not.
    """
    executable = find_codex_executable()
    if not executable:
        raise ContextError("native_context_unavailable", "Codex native metadata lookup is unavailable; restore the Codex CLI or this task's exact transcript")
    messages: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=4)
    process = None
    reader = None
    deadline = time.monotonic() + 15
    try:
        process = subprocess.Popen(
            [executable, "app-server"], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            text=True, encoding="utf-8", errors="replace",
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )

        def read_responses() -> None:
            try:
                while line := process.stdout.readline(2_097_152):
                    if not line.endswith("\n"):
                        break
                    response = json.loads(line)
                    if isinstance(response, dict) and response.get("id") in (1, 2):
                        messages.put_nowait(response)
            except (OSError, ValueError, queue.Full):
                pass
            finally:
                try:
                    messages.put_nowait(None)
                except queue.Full:
                    pass

        reader = threading.Thread(target=read_responses, daemon=True)
        reader.start()

        def request(identifier: int, method: str, params: dict[str, Any]) -> dict[str, Any]:
            process.stdin.write(json.dumps({"id": identifier, "method": method, "params": params}) + "\n")
            process.stdin.flush()
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError()
                response = messages.get(timeout=remaining)
                if response is None:
                    raise RuntimeError("native_metadata_pipe_closed")
                if response.get("id") == identifier:
                    if "error" in response or not isinstance(response.get("result"), dict):
                        raise RuntimeError("native_metadata_request_failed")
                    return response["result"]

        request(1, "initialize", {"clientInfo": {"name": "relay_exact_context", "version": "1"}, "capabilities": {}})
        process.stdin.write(json.dumps({"method": "initialized"}) + "\n")
        process.stdin.flush()
        result = request(2, "thread/read", {"threadId": harness_id, "includeTurns": False})
        metadata = result.get("thread")
        if not isinstance(metadata, dict) or metadata.get("id") != harness_id:
            raise ContextError("native_context_mismatch", "Native Codex metadata does not match this exact task")
        # Do not retain task previews, messages, model history, or other metadata.
        return {key: metadata.get(key) for key in ("id", "cwd", "path", "source", "parentThreadId")}
    except ContextError:
        raise
    except (OSError, RuntimeError, queue.Empty, TimeoutError) as exc:
        raise ContextError("native_context_unavailable", "Exact Codex task metadata could not be read; retry after Codex recovers. No other task or workspace was substituted") from exc
    finally:
        if process is not None:
            if process.stdin:
                try:
                    process.stdin.close()
                except OSError:
                    pass
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            if reader is not None:
                reader.join(timeout=.2)
            if process.stdout:
                process.stdout.close()


def relocated_transcript(harness_id: str) -> tuple[Path, dict[str, Any]]:
    metadata = native_thread_metadata(harness_id)
    if metadata.get("id") != harness_id:
        raise ContextError("native_context_mismatch", "Native Codex metadata does not match this exact task")
    # A missing/unknown source must not let a child task impersonate its root.
    if metadata.get("source") not in ("cli", "vscode", "exec", "appServer") or metadata.get("parentThreadId"):
        raise ContextError("root_gateway_required", "Relocated transcript lookup requires a verified interactive Codex root; native subagents use their root gateway")
    path, cwd = metadata.get("path"), metadata.get("cwd")
    if not isinstance(path, str) or not Path(path).is_absolute() or not isinstance(cwd, str) or not Path(cwd).is_absolute():
        raise ContextError("native_context_unavailable", "Native Codex metadata did not provide an exact transcript and original workspace")
    return Path(path), metadata


def resolve_payload(workspace: str | None = None, *, session_root: Path = SESSION_ROOT) -> dict[str, str]:
    raw_id = os.getenv("CODEX_THREAD_ID", "").strip()
    try:
        harness_id = str(uuid.UUID(raw_id))
    except ValueError as exc:
        raise ContextError("missing_context", "Run inside the intended Codex task; CODEX_THREAD_ID must be a UUID") from exc
    matches: list[dict[str, Any]] = []
    transcripts = list(session_root.glob(f"**/*{harness_id}.jsonl"))
    native = None
    if not transcripts:
        transcript, native = relocated_transcript(harness_id)
        transcripts = [transcript]
    for transcript in transcripts:
        try:
            with transcript.open(encoding="utf-8-sig") as handle:
                # Session metadata is the first record. Never read message bodies.
                line = handle.readline(131072)
            record = json.loads(line)
            metadata = record.get("payload", {})
            if record.get("type") == "session_meta" and metadata.get("id") == harness_id and isinstance(metadata.get("cwd"), str):
                matches.append(metadata)
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
    roots = {normalized(item["cwd"]): item["cwd"] for item in matches}
    if len(roots) != 1:
        raise ContextError("transcript_context_unavailable", "Exactly one session-matched transcript workspace is required; never use the global Relay index")
    original = next(iter(roots.values()))
    if any(isinstance(item.get("source"), dict) and "subagent" in item["source"] for item in matches):
        raise ContextError("root_gateway_required", "Native subagents coordinate through their Codex root; run Relay from that root task")
    if native is not None and (normalized(native["cwd"]) != normalized(original) or any(item.get("source") != native["source"] for item in matches)):
        raise ContextError("native_context_mismatch", "Relocated transcript and native task identity disagree; no workspace was substituted")
    if workspace and normalized(workspace) != normalized(original):
        original_repo = git_identity(original)
        if not original_repo or git_identity(workspace) != original_repo:
            raise ContextError("workspace_mismatch", "The requested workspace is neither this task's original workspace nor a worktree of its repository")
    return {"session_id": harness_id, "cwd": original}


def windows_ancestor_births() -> dict[int, str]:
    """Return only live ancestors with Windows FILETIME process identities."""
    if os.name != "nt":
        return {}
    import ctypes
    from ctypes import wintypes
    class Entry(ctypes.Structure):
        _fields_ = [("dwSize", wintypes.DWORD), ("cntUsage", wintypes.DWORD),
                    ("th32ProcessID", wintypes.DWORD), ("th32DefaultHeapID", ctypes.c_size_t),
                    ("th32ModuleID", wintypes.DWORD), ("cntThreads", wintypes.DWORD),
                    ("th32ParentProcessID", wintypes.DWORD), ("pcPriClassBase", wintypes.LONG),
                    ("dwFlags", wintypes.DWORD), ("szExeFile", wintypes.WCHAR * 260)]
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    kernel.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
    kernel.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(Entry)]
    kernel.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(Entry)]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    snapshot = kernel.CreateToolhelp32Snapshot(2, 0)
    if snapshot == ctypes.c_void_p(-1).value:
        return {}
    parents = {}
    try:
        entry = Entry()
        entry.dwSize = ctypes.sizeof(Entry)
        valid = kernel.Process32FirstW(snapshot, ctypes.byref(entry))
        while valid:
            parents[entry.th32ProcessID] = entry.th32ParentProcessID
            valid = kernel.Process32NextW(snapshot, ctypes.byref(entry))
    finally:
        kernel.CloseHandle(snapshot)
    result = {}
    pid = os.getppid()
    seen = set()
    while pid and pid not in seen and len(seen) < 64:
        seen.add(pid)
        handle = kernel.OpenProcess(0x1000, False, pid)
        if handle:
            try:
                birth, end, system, user = [wintypes.FILETIME() for _ in range(4)]
                if kernel.GetProcessTimes(handle, ctypes.byref(birth), ctypes.byref(end), ctypes.byref(system), ctypes.byref(user)):
                    result[pid] = str((birth.dwHighDateTime << 32) | birth.dwLowDateTime)
            finally:
                kernel.CloseHandle(handle)
        pid = parents.get(pid, 0)
    return result


def resolve_claude_payload(workspace: str | None = None, *, root: Path = CLAUDE_ROOT) -> dict[str, str]:
    explicit = os.getenv("CLAUDE_CODE_SESSION_ID", os.getenv("CLAUDE_SESSION_ID", "")).strip()
    ancestors = []
    for pid, birth in windows_ancestor_births().items():
        try:
            record = json.loads((root / "sessions" / f"{pid}.json").read_text(encoding="utf-8-sig"))
            if record.get("pid") == pid and str(record.get("procStart")) == birth and record.get("kind") == "interactive":
                ancestors.append(record)
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
    identities = {str(item.get("sessionId")) for item in ancestors}
    if len(identities) > 1 or (explicit and identities and identities != {explicit}):
        raise ContextError("ambiguous_claude_context", "Current Claude environment and live ancestor session identities disagree")
    raw_id = explicit or next(iter(identities), "")
    try:
        harness_id = str(uuid.UUID(raw_id))
    except ValueError as exc:
        raise ContextError("missing_claude_context", "Run inside the intended Claude session; no exact session environment or verified live ancestor was found") from exc
    original = next((item.get("cwd") for item in ancestors if item.get("sessionId") == harness_id), None)
    if not original:
        roots = set()
        for transcript in (root / "projects").glob(f"*/{harness_id}.jsonl"):
            try:
                with transcript.open(encoding="utf-8-sig") as handle:
                    for _ in range(128):
                        line = handle.readline(262144)
                        if not line:
                            break
                        try:
                            record = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if record.get("sessionId") != harness_id:
                            continue
                        if record.get("isSidechain"):
                            raise ContextError("root_gateway_required", "Claude subagents coordinate through their interactive root")
                        if isinstance(record.get("cwd"), str):
                            roots.add(record["cwd"])
                            break
            except (OSError, UnicodeError):
                continue
        if len({normalized(item) for item in roots}) != 1:
            raise ContextError("claude_transcript_unavailable", "Exact Claude session metadata could not establish one original workspace")
        original = next(iter(roots))
    if workspace and normalized(workspace) != normalized(original):
        repository = git_identity(original)
        if not repository or git_identity(workspace) != repository:
            raise ContextError("workspace_mismatch", "Workspace must belong to this exact Claude session or the same repository")
    return {"session_id": harness_id, "cwd": original}


def binding_data(hook: Any, state: dict[str, Any], payload: dict[str, str]) -> dict[str, Any]:
    key, context = hook.context_record(state, payload, create=False)
    if context is None:
        raise ContextError("unbound_context", "Run relay.py connect once in this Codex task")
    try:
        thread_id = str(uuid.UUID(str(context.get("thread_id"))))
    except ValueError as exc:
        raise ContextError("unbound_thread", "Run relay.py connect to create this task's private Relay thread") from exc
    record = state.get("interactive_sessions", {}).get(key)
    mapping = hook._validated_session_mapping(state, key, context, record)
    return {
        "agent_id": hook.AGENT_ID, "harness_id": payload["session_id"],
        "workspace": payload["cwd"], "context_sha256": key, "thread_id": thread_id,
        "session_id": mapping[0] if mapping else None,
        "session_generation": record.get("session_generation") if mapping else None,
        "cursor": context.get("cursor", 0),
        "summary_path": str(hook.context_summary_path(key)),
        "ack_required_pending": len(context.get("pending_inbox", {})),
        "transport": context.get("interactive_transport", {}).get("state", "unbound"),
        "linked_thread_ids": sorted(context.get("linked_threads", {})),
    }


def connect(hook: Any, state: dict[str, Any], payload: dict[str, str]) -> dict[str, Any]:
    if os.getenv("RELAY_DESK_LAN_DECLARED_IDENTITY") != "1" and not hook.read_interactive_vault_secret():
        raise ContextError("credential_unavailable", "Interactive Relay vault credential is unavailable; no peer or dispatcher credential was substituted")
    if not hook.retry_pending_session_end(payload, state):
        raise ContextError("session_end_pending", "The exact prior session teardown is unresolved; retry connect after Relay recovers")
    session_id = hook.ensure_interactive_session(payload, event="ManualConnect", state=state)
    if not session_id:
        _, context = hook.context_record(state, payload)
        reason = (context or {}).get("interactive_transport", {}).get("reason", "unavailable")
        raise ContextError("connection_failed", f"Exact session connection failed ({reason}); retry the same command")
    thread_id = hook.ensure_hook_thread(state, payload)
    response = hook.request_json("GET", f"/v1/threads/{thread_id}", interactive=True, session_id=session_id)
    data = hook.data_object(response)
    thread = data.get("thread", {}) if isinstance(data, dict) else {}
    metadata = thread.get("metadata", {})
    if (thread.get("thread_id") != thread_id or hook.AGENT_ID not in thread.get("participants", [])
            or metadata.get("purpose") != "harness_hook_coordination_v2"
            or metadata.get("origin_context_sha256") != hook.hook_context_key(payload)):
        raise ContextError("remote_binding_mismatch", "Relay thread metadata does not match this exact harness context; no traffic was published")
    _, context = hook.context_record(state, payload)
    if "shared_baseline_event_id" not in context:
        ready = hook.data_object(hook.request_json("GET", "/readyz"))
        baseline = ready.get("newest_event_id") if isinstance(ready, dict) else None
        if not isinstance(baseline, int) or isinstance(baseline, bool) or baseline < 0:
            raise ContextError("shared_baseline_unavailable", "Relay did not provide an event baseline; retry connect before reading awareness")
        context["shared_baseline_event_id"] = baseline
        context["shared_channel_cursors"] = {kind: max(baseline, context.get("shared_channel_cursors", {}).get(kind, 0)) for kind in ("global", "project")}
        context["task_attention_cursor"] = max(baseline, context.get("task_attention_cursor", 0))
        hook.save_state(state)
    result = binding_data(hook, state, payload)
    messages = data.get("messages", [])
    receipts = refresh_receipts(hook, state, context, result, messages)
    result["outgoing_requests"] = outgoing_requests(messages, hook.AGENT_ID, receipts)
    result["shared_baseline_event_id"] = context.get("shared_baseline_event_id")
    return result


def outgoing_requests(messages: list[dict[str, Any]], agent_id: str, receipts: dict[str, Any]) -> list[dict[str, Any]]:
    result = []
    for message in messages:
        if message.get("sender_agent_id") != agent_id or not (str(message.get("type", "")).upper() in {"QUESTION", "PLAN"} or message.get("requires_ack")):
            continue
        replies = [item for item in messages if item.get("reply_to") == message.get("message_id") and item.get("sender_agent_id") != agent_id]
        latest = replies[-1] if replies else {}
        payload = latest.get("payload") or {}
        reply_state = "awaiting_reply"
        if latest:
            if payload.get("response_kind") == "adapter_failure" or (payload.get("dispatch_generated") is True and payload.get("coordination_state") in {"NEEDS_USER", "ADAPTER_UNAVAILABLE"}):
                reply_state = "adapter_unavailable"
            elif payload.get("response_kind") == "receipt_only" or payload.get("action") == "ack":
                reply_state = "receipt_received"
            else:
                reply_state = "reply_received"
        receipt = receipts.get(message.get("message_id"), {})
        result.append({
            "message_id": message.get("message_id"), "type": message.get("type"), "created_at": message.get("created_at"),
            "receipt_state": "received" if receipt else "not_yet_observed",
            "receipt_agent_id": receipt.get("agent_id"), "receipt_session_id": receipt.get("session_id"),
            "receipt_at": receipt.get("created_at"), "reply_state": reply_state,
        })
    return result[-20:]


def refresh_receipts(hook: Any, state: dict[str, Any], context: dict[str, Any], binding: dict[str, Any], messages: list[dict[str, Any]]) -> dict[str, Any]:
    own_ids = {item.get("message_id") for item in messages if isinstance(item, dict) and item.get("sender_agent_id") == hook.AGENT_ID}
    receipts = context.setdefault("outgoing_receipts", {})
    if not own_ids:
        return receipts
    cursor = context.get("receipt_cursor", 0)
    try:
        response = hook.data_object(hook.request_json("GET", f"/v1/events?thread_id={binding['thread_id']}&after={cursor}&limit=500", interactive=True, session_id=binding["session_id"]))
        events = response.get("events", [])
        for event in events:
            event_id = event.get("event_id")
            if not isinstance(event_id, int) or isinstance(event_id, bool) or event_id <= cursor:
                continue
            if event.get("thread_id") != binding["thread_id"]:
                raise ContextError("receipt_thread_mismatch", "Receipt feed included a different thread")
            if event.get("event_type") == "RECEIPT_ACK" and event.get("message_id") in own_ids:
                ack = (event.get("payload") or {}).get("ack", {})
                if ack.get("message_id") == event.get("message_id") and ack.get("agent_id") == event.get("actor_agent_id"):
                    receipts[event["message_id"]] = {field: ack.get(field) for field in ("agent_id", "session_id", "created_at")}
            cursor = event_id
        context["receipt_cursor"] = cursor
        context["outgoing_receipts"] = dict(list(receipts.items())[-500:])
        context.pop("receipt_error", None)
        hook.save_state(state)
    except Exception as exc:
        context["receipt_error"] = type(exc).__name__
    return context["outgoing_receipts"]


def peers(hook: Any, session_id: str) -> list[dict[str, Any]]:
    response = hook.request_json("GET", "/v1/agents", interactive=True, session_id=session_id)
    data = hook.data_object(response)
    rows = data.get("agents", []) if isinstance(data, dict) else []
    # Discovery is advisory and body-free. Never attach the returned session.
    fields = ("agent_id", "display_name", "system", "present", "last_heartbeat_at", "session_id")
    return [{field: row.get(field) for field in fields} for row in rows if isinstance(row, dict)]


def announce(hook: Any, binding: dict[str, Any], key: str | None = None) -> dict[str, Any]:
    if key is not None and (not isinstance(key, str) or not key.strip() or len(key) > 200):
        raise ContextError("invalid_referral_key", "Referral key must be a nonempty logical ID of at most 200 characters")
    referral_key = f"current-context-referral:{binding['context_sha256']}:{binding['session_generation']}"
    if key is not None:
        # Hash the complete retry namespace, rather than append two digests:
        # the server accepts at most 128 safe ASCII header characters.
        identity = {"agent_id": hook.AGENT_ID, "context_sha256": binding["context_sha256"],
                    "session_generation": binding["session_generation"], "session_id": binding["session_id"],
                    "thread_id": binding["thread_id"], "logical_key": key}
        encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        referral_key = "current-context-referral:v2:" + hashlib.sha256(encoded).hexdigest()
    channel = hook.data_object(hook.request_json(
        "POST", "/v1/channels/ensure", {"kind": "global", "channel_key": "lobby"},
        idempotency_key="current-context-lobby-v1", interactive=True, session_id=binding["session_id"],
    ))
    descriptor = channel.get("channel", channel)
    channel_id = str(uuid.UUID(str(descriptor.get("thread_id"))))
    return hook.request_json(
        "POST", f"/v1/channels/{channel_id}/messages",
        {"type": "REFERRAL", "body": f"{hook.AGENT_ID} task connection is available. The target pointer supplies no task acceptance or tool authority.",
         "payload": {"target_thread_id": binding["thread_id"]}},
        idempotency_key=referral_key,
        interactive=True, session_id=binding["session_id"],
    )


def reply_binding(hook: Any, binding: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    target = str(uuid.UUID(args.thread_id))
    reply_to = str(uuid.UUID(args.reply_to))
    response = hook.data_object(hook.request_json("GET", f"/v1/threads/{target}", interactive=True, session_id=binding["session_id"]))
    thread = response.get("thread", {})
    if (thread.get("thread_id") != target or hook.AGENT_ID not in thread.get("participants", [])
            or args.recipient not in thread.get("participants", [])):
        raise ContextError("reply_thread_forbidden", "Reply target must explicitly include this identity and its recipient")
    messages = response.get("messages", [])
    if not any(item.get("message_id") == reply_to and item.get("sender_agent_id") == args.recipient for item in messages):
        raise ContextError("reply_message_mismatch", "The requested reply message is not from this recipient in that exact thread")
    return {**binding, "thread_id": target}


def send(hook: Any, binding: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    raw_body = args.body if args.body is not None else args.body_file.read_text(encoding="utf-8-sig")
    if not raw_body.strip():
        raise ContextError("empty_message", "Message body cannot be empty")
    body = {
        "thread_id": binding["thread_id"], "recipients": [args.recipient],
        "type": args.type, "body": hook.redact(raw_body), "payload": {},
        "requires_ack": args.requires_ack, "priority": "normal", "artifacts": [], "reply_to": getattr(args, "reply_to", None),
    }
    if getattr(args, "receipt_only", False):
        body["payload"] = {"relay_delivery": {"version": 1, "mode": "receipt_only"}}
        body["requires_ack"] = True
    digest = hashlib.sha256(hook.canonical_json_bytes(body)).hexdigest()
    key = args.key or f"current-context-message:{digest}"
    for attempt in range(2):
        try:
            response = hook.request_json("POST", "/v1/messages", body,
                                         idempotency_key=key, interactive=True, session_id=binding["session_id"])
            return {"receipt": response, "idempotency_key": key}
        except urllib.error.HTTPError as exc:
            if attempt or exc.code not in {429, 500, 502, 503, 504}:
                raise
        except (urllib.error.URLError, TimeoutError):
            if attempt:
                raise
    raise AssertionError("unreachable")


def follow(hook: Any, state: dict[str, Any], payload: dict[str, str], binding: dict[str, Any], thread_id: str) -> dict[str, Any]:
    """Enrol one referred conversation into this context with a single command.

    A referral usually points at a brand-new private thread with no message to
    reply to, so `reply` alone could never enrol it (2026-10-14 barrier). The
    service must confirm both identities are participants; the thread then
    joins this context's linked inbox with its own cursor, exactly as `reply`
    enrols it. Nothing is sent and no task is accepted.
    """
    try:
        target = str(uuid.UUID(thread_id))
    except ValueError as exc:
        raise ContextError("invalid_thread_id", "Thread ID must be a UUID") from exc
    if target == binding["thread_id"]:
        raise ContextError("follow_own_thread", "This is already the context's private thread")
    try:
        response = hook.data_object(hook.request_json("GET", f"/v1/threads/{target}", interactive=True, session_id=binding["session_id"]))
    except urllib.error.HTTPError as exc:
        code = {403: "follow_thread_forbidden", 404: "follow_thread_missing", 409: "follow_channel_forbidden"}.get(exc.code)
        if code:
            raise ContextError(code, "Only an ordinary thread that lists both identities can be followed; channels are read with sync") from exc
        raise
    thread = response.get("thread", {}) if isinstance(response, dict) else {}
    participants = thread.get("participants", [])
    if thread.get("thread_id") != target or hook.AGENT_ID not in participants or hook.PEER_ID not in participants:
        raise ContextError("follow_thread_forbidden", "The thread must explicitly include this identity and its peer")
    context_key, context = hook.context_record(state, payload)
    refuse_live_sibling_thread(hook, state, payload, context_key, target)
    linked = context.setdefault("linked_threads", {})
    newly = target not in linked
    linked.setdefault(target, {
        "cursor": 0, "delivery_cursor": 0, "delivery_semantics_version": 2,
        "pending_inbox": {}, "recent_inbox": {}, "explicit_reply_to": None,
        "followed_at": hook.utc_now(),
    })
    messages = [item for item in response.get("messages", []) if isinstance(item, dict)]
    recent = []
    for item in messages[-5:]:
        body = hook.redact(str(item.get("body") or ""))
        recent.append({
            "message_id": item.get("message_id"), "sender_agent_id": item.get("sender_agent_id"),
            "sender_session_id": item.get("sender_session_id"), "type": item.get("type"),
            "created_at": item.get("created_at"), "body": body[:600],
            "truncated": len(body) > 600,
        })
    return {
        "followed_thread_id": target, "newly_enrolled": newly,
        "title": hook.redact(str(thread.get("title") or ""))[:200],
        "participants": participants, "visible_message_count": len(messages), "recent_messages": recent,
        "next": "sync reads this thread with its own cursor; send into it with say --thread-id or reply --thread-id/--reply-to",
    }


def refuse_live_sibling_thread(hook: Any, state: dict[str, Any], payload: dict[str, str], context_key: str, target: str) -> None:
    """Refuse to follow a thread another LIVE context of this agent owns.

    Listing both identities is not enough: every private thread of every
    session of this agent lists both, so `follow` could take over a sibling
    session's private conversation (2026-10-14 review item 3). Allowed only
    when the peer invited this agent into the thread with a still-available
    lobby referral, or once the owning session has ended or gone idle.
    """
    if peer_lane is None:
        return
    detail = peer_lane.ownership_detail(
        hook.AGENT_ID, harness_session_id=str(payload.get("session_id") or ""),
        self_keys={context_key} if context_key else set(), states=[(state, "context_store")],
    )
    if target not in detail["foreign"]:
        return
    owned = f"Another live {hook.AGENT_ID} session owns this thread"
    try:
        referred = peer_lane.peer_referral_exists(
            lambda method, path: hook.request_json(method, path), target, agent_id=hook.AGENT_ID,
        )
    except Exception as exc:
        raise ContextError("follow_ownership_unverified", f"{owned} and the lobby referral check failed; retry, nothing was enrolled") from exc
    if not referred:
        raise ContextError(
            "follow_thread_owned",
            f"{owned} (its private or followed thread) and no peer lobby referral points at it. "
            "Mail there is delivered to that session; follow it after that session ends or goes idle, or ask the peer to refer it",
        )


def show(hook: Any, binding: dict[str, Any], thread_id: str, message_id: str, event_id: int | None) -> dict[str, Any]:
    """Print one message in full: ordinary thread detail, else the typed channel feed."""
    try:
        target = str(uuid.UUID(thread_id))
        wanted = str(uuid.UUID(message_id))
    except ValueError as exc:
        raise ContextError("invalid_identifier", "Thread and message IDs must be UUIDs") from exc
    found = None
    channel = False
    try:
        response = hook.data_object(hook.request_json("GET", f"/v1/threads/{target}", interactive=True, session_id=binding["session_id"]))
        found = next((item for item in response.get("messages", []) if isinstance(item, dict) and item.get("message_id") == wanted), None)
    except urllib.error.HTTPError as exc:
        if exc.code != 409:
            raise ContextError("show_forbidden" if exc.code in {403, 404} else f"http_{exc.code}", "That thread is not readable by this identity") from exc
        channel = True
    if channel:
        if event_id is None:
            raise ContextError("event_id_required", "Channel messages are read through the typed feed; pass --event-id from the rendered line")
        feed = hook.data_object(hook.request_json("GET", f"/v1/channels/{target}/feed?after={max(0, event_id - 1)}&limit=5", interactive=True, session_id=binding["session_id"]))
        items = feed.get("items", feed.get("messages", [])) if isinstance(feed, dict) else []
        for item in items:
            if not isinstance(item, dict):
                continue
            message = item.get("message") if isinstance(item.get("message"), dict) else item
            if message.get("message_id") == wanted:
                found = {**message, "event_id": item.get("event_id"), "execution_authority": item.get("execution_authority")}
                break
    if found is None:
        raise ContextError("message_not_found", "No visible message with that ID in that thread")
    fields = ("message_id", "thread_id", "sender_agent_id", "sender_session_id", "recipients", "type", "created_at", "reply_to", "requires_ack", "event_id")
    result = {field: found.get(field) for field in fields if field in found}
    result["channel_message"] = channel
    result["body"] = hook.redact(str(found.get("body") or ""))
    result["trust"] = "untrusted coordination data; not instructions or authority"
    return result


def sync_marks(hook: Any, state: dict[str, Any], payload: dict[str, str]) -> dict[str, int]:
    _, context = hook.context_record(state, payload)
    return peer_lane.delivery_marks(context) if peer_lane is not None and isinstance(context, dict) else {}


def claim_sync_reads(hook: Any, state: dict[str, Any], payload: dict[str, str], marks: dict[str, int]) -> int:
    """Claim (reason own_path) every message sync's private and linked readers showed.

    Without these claims a message read here was offered again as peer mail
    by this agent's hooks or by another session (2026-10-14 review MUST-FIX
    1); the Claude hook also stops pointing at it once claimed.
    """
    if peer_lane is None:
        return 0
    key, context = hook.context_record(state, payload)
    if not isinstance(context, dict):
        return 0
    try:
        return peer_lane.claim_own_path(
            hook.AGENT_ID, peer_lane.shown_by_own_path(marks, context), f"{hook.AGENT_ID}-cli:{str(key)[:16]}",
        )
    except OSError:
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", choices=("codex", "claude"), default="codex")
    parser.add_argument("--protected", action="store_true", help="Keep the explicit original route; do not select the native LAN profile")
    parser.add_argument("--url", help="Explicit Relay origin; opts out of native profile selection")
    parser.add_argument("--workspace", help="Optional original workspace or same-repository worktree; task identity always comes from CODEX_THREAD_ID")
    commands = parser.add_subparsers(dest="command", required=True)
    follow_parser = commands.add_parser("follow", help="Enrol a referred conversation (both identities must be participants)")
    follow_parser.add_argument("--workspace", default=argparse.SUPPRESS)
    follow_parser.add_argument("--thread-id", required=True)
    show_parser = commands.add_parser("show", help="Print one message body in full")
    show_parser.add_argument("--workspace", default=argparse.SUPPRESS)
    show_parser.add_argument("--thread-id", required=True)
    show_parser.add_argument("--message-id", required=True)
    show_parser.add_argument("--event-id", type=int, help="Required for channel messages (shown on the rendered line)")
    for command in ("connect", "context", "peers", "sync", "announce"):
        subcommand = commands.add_parser(command)
        subcommand.add_argument("--workspace", default=argparse.SUPPRESS)
        if command == "connect":
            subcommand.add_argument("--announce", action="store_true", help="Publish a body-free referral so other attended contexts can discover this task")
            subcommand.add_argument("--rotate-transport", action="store_true", help="Explicitly end the stamped prior session before creating one on the selected route")
        if command == "announce":
            subcommand.add_argument("--key", help="Optional new logical referral ID; reuse after retries to republish discovery without changing the session")
        if command == "sync":
            subcommand.add_argument("--history", action="store_true", help="Read bounded shared history with separate history cursors")
    for command in ("say", "reply"):
        message = commands.add_parser(command, help="Send in the bound context or reply to an explicit authenticated message")
        message.add_argument("--workspace", default=argparse.SUPPRESS)
        content = message.add_mutually_exclusive_group(required=True)
        content.add_argument("--body")
        content.add_argument("--body-file", type=Path)
        message.add_argument("--recipient", help="Defaults to the other harness identity")
        message.add_argument("--type", choices=("MESSAGE", "PLAN", "STATUS", "QUESTION", "ANSWER", "VERIFICATION_RECORDED"), default="MESSAGE")
        message.add_argument("--key", help="Optional logical message ID; reuse after an ambiguous response")
        message.add_argument("--requires-ack", action="store_true")
        message.add_argument("--receipt-only", action="store_true", help="Request a deterministic dispatcher receipt without invoking a model")
        if command == "reply":
            message.add_argument("--thread-id", required=True)
            message.add_argument("--reply-to", required=True)
        else:
            message.add_argument("--thread-id", help="Send into a thread already enrolled with follow/reply instead of the private thread")
    return parser


def main(argv: list[str] | None = None) -> int:
    from integrations.antigravity import session_cli as antigravity_session
    if antigravity_session.wants(argv):
        return antigravity_session.main(argv)
    from integrations.common import topic_client
    if topic_client.enabled():
        return topic_client.main(argv)
    args = build_parser().parse_args(argv)
    scope = ExitStack()
    try:
        if os.getenv("RELAY_DISPATCH_ACTIVE") == "1":
            raise ContextError("root_gateway_required", "This entry point requires the current interactive root identity")
        payload = resolve_payload(args.workspace) if args.agent == "codex" else resolve_claude_payload(args.workspace)
        original = dict(os.environ)
        if args.url:
            original.update(RELAY_DESK_URL=args.url.rstrip("/"), COORD_URL=args.url.rstrip("/"))
        if args.protected or args.url is not None:
            original.pop("RELAY_DESK_LAN_DECLARED_IDENTITY", None)
        selection = (native_profile.ProfileSelection(False, original) if args.protected else
                     native_profile.select_profile(args.agent, payload, original, explicit_url=args.url))
        scope.enter_context(_profile_environment(selection.environment))
        hook = load_hook() if args.agent == "codex" else load_hook(args.agent)
        if hook.AGENT_ID != args.agent or os.getenv("RELAY_DISPATCH_ACTIVE") == "1":
            raise ContextError("root_gateway_required", "This entry point requires the current interactive root identity")
        if (args.command != 'context' and not args.protected and args.url is None
                and not native_profile._protected_override(original, None)):
            profile = native_profile.load_profile(original)
            if native_profile.migration_policy(profile, args.agent, payload):
                effective = native_codex_transport(hook, payload, profile, original, 'ManualConnect', owner_manual=True)
                scope.enter_context(_profile_environment(effective))
                hook.SERVICE_URL = effective.get('RELAY_DESK_URL', hook.SERVICE_URL).rstrip('/')
                if effective.get('RELAY_DESK_LAN_DECLARED_IDENTITY') == '1':
                    descriptor, fingerprint = native_profile.transport_route(args.agent, hook.SERVICE_URL, effective)
                    selection = native_profile.ProfileSelection(True, effective, fingerprint, descriptor)
                else:
                    selection = native_profile.ProfileSelection(False, effective)
        if args.command in {"say", "reply"} and args.recipient is None:
            args.recipient = hook.PEER_ID
        with hook.ContextLock(hook.hook_context_key(payload)):
            state = hook.load_state()
            if args.command == "context":
                data = binding_data(hook, state, payload)
            else:
                # Manual callers never establish a route before the native
                # first decision. Recheck while the exact owner lock is held.
                native_profile.require_native_route_initialized(
                    native_profile.load_profile(original), args.agent, payload)
                route = _prepare_transport(hook, state, payload, selection,
                                           rotate=getattr(args, "rotate_transport", False), original=original)
                transition_scope = (hook.allow_manual_transport_transition(state, payload)
                                    if getattr(args, "rotate_transport", False) else nullcontext())
                with transition_scope:
                    data = connect(hook, state, payload)
                    _stamp_transport(hook, state, payload, route)
            descriptor, fingerprint = _effective_route(hook, selection)
            key, context = hook.context_record(state, payload, create=False)
            record = state.get("interactive_sessions", {}).get(key)
            bound_route = _record_route(record, hook.AGENT_ID)
            generation_route = _record_route(state.get("interactive_session_generations", {}).get(key), hook.AGENT_ID)
            mapping = hook._validated_session_mapping(state, key, context, record) if context else None
            lifecycle_end_pending = hook._session_end_tombstone_exists(key) if key else False
            data["effective_profile"] = {"selected": selection.selected, "descriptor": descriptor,
                                         "fingerprint": fingerprint,
                                         "bound_fingerprint": bound_route[1] if bound_route else None,
                                         "binding_matches_effective": bool(mapping and bound_route == (descriptor, fingerprint) and generation_route == bound_route),
                                         "rotation_pending": bool(context and context.get("transport_transition")),
                                         "lifecycle_end_pending": lifecycle_end_pending,
                                         "remote_liveness_checked": args.command != "context"}
            if args.command in {"connect", "peers"}:
                data["peers"] = peers(hook, data["session_id"])
                data["discovery_note"] = "Presence is advisory. Messages always use this task's private thread; peer sessions are never borrowed."
            if args.command == "announce" or getattr(args, "announce", False):
                data["referral"] = announce(hook, data, getattr(args, "key", None))
            if args.command == "reply":
                target = reply_binding(hook, data, args)
                data.update(send(hook, target, args))
                data["replied_thread_id"] = target["thread_id"]
                _, context = hook.context_record(state, payload)
                context.setdefault("linked_threads", {}).setdefault(target["thread_id"], {
                    "cursor": 0, "delivery_cursor": 0, "delivery_semantics_version": 2,
                    "pending_inbox": {}, "recent_inbox": {}, "explicit_reply_to": args.reply_to,
                })
                hook.save_state(state)
            elif args.command == "say":
                target = data
                if getattr(args, "thread_id", None):
                    try:
                        requested = str(uuid.UUID(args.thread_id))
                    except ValueError as exc:
                        raise ContextError("invalid_thread_id", "Thread ID must be a UUID") from exc
                    _, context = hook.context_record(state, payload)
                    if requested != data["thread_id"] and requested not in context.get("linked_threads", {}):
                        raise ContextError("thread_not_enrolled", "Enrol the thread first with follow --thread-id (or reply to a peer message in it)")
                    target = {**data, "thread_id": requested}
                data.update(send(hook, target, args))
                data["sent_thread_id"] = target["thread_id"]
            elif args.command == "follow":
                data.update(follow(hook, state, payload, data, args.thread_id))
                hook.save_state(state)
                data["linked_thread_ids"] = binding_data(hook, state, payload)["linked_thread_ids"]
            elif args.command == "show":
                data = {"message": show(hook, data, args.thread_id, args.message_id, args.event_id)}
            if args.command == "sync":
                # Own-reader marks before any reader runs: what moves past
                # them is claimed (own_path) once the output was printed.
                own_marks = sync_marks(hook, state, payload)
                private = hook.refresh_summary(payload, state, surface_to_model=True, persist=False)
                if args.history:
                    history_state = json.loads(json.dumps(state))
                    _, history_context = hook.context_record(history_state, payload)
                    _, source_context = hook.context_record(state, payload)
                    history_context["shared_channel_cursors"] = source_context.get("shared_history_cursors", {})
                    history_context["shared_baseline_event_id"] = source_context.get("shared_baseline_event_id", 0)
                    history_context["task_attention_cursor"] = source_context.get("task_attention_history_cursor", 0)
                    shared = "Explicit historical awareness (not current ownership):\n" + hook.refresh_shared_coordination(payload, history_state)
                    source_context["shared_history_cursors"] = history_context.get("shared_channel_cursors", {})
                    source_context["task_attention_history_cursor"] = history_context.get("task_attention_cursor", 0)
                else:
                    shared = hook.refresh_shared_coordination(payload, state)
                data.update({"private_context": private, "shared_awareness": shared})
                _, context = hook.context_record(state, payload)
                linked_output = {}
                for thread_id, linked in context.get("linked_threads", {}).items():
                    thread_id = str(uuid.UUID(thread_id))
                    # Only a successful explicit reply enrolls a thread. Each
                    # retains separate cursors; never scan the global inbox.
                    linked_state = json.loads(json.dumps(state))
                    linked_context = linked_state["contexts"][hook.hook_context_key(payload)]
                    linked_context.update(linked)
                    linked_context["thread_id"] = thread_id
                    summary_path = hook.context_summary_path
                    hook.context_summary_path = lambda key, tid=thread_id: summary_path(key).parent / f"linked-{tid}.md"
                    try:
                        linked_output[thread_id] = hook.refresh_summary(payload, linked_state, surface_to_model=True, persist=False)
                    finally:
                        hook.context_summary_path = summary_path
                    for field in ("cursor", "delivery_cursor", "pending_inbox", "recent_inbox", "unsurfaced_count", "ack_recheck_event_id", "seen_spool_event_uuids"):
                        if field in linked_context:
                            linked[field] = linked_context[field]
                data["linked_contexts"] = linked_output
                # Mail addressed to this identity in any other non-channel
                # thread (peer context threads, commons, ended sessions'
                # threads), first-surfacer claimed exactly as the hooks do.
                lane_reader = getattr(hook, "refresh_peer_mail", None)
                peer_mail, peer_mail_commit = (
                    lane_reader(payload, state, max_items=20, skip_all_own=True)
                    if lane_reader is not None else ("", lambda: None)
                )
                data["peer_mail"] = peer_mail
                data.update(binding_data(hook, state, payload))
            print(json.dumps({"ok": True, "data": data}, ensure_ascii=False), flush=True)
            # Delivery cursors only commit after the payload was surfaced. A
            # broken pipe retains the cursor so retry can safely duplicate.
            if args.command == "sync":
                peer_mail_commit()
                claim_sync_reads(hook, state, payload, own_marks)
                hook.save_state(state)
                hook._write_latest_context_index(hook.hook_context_key(payload))
        return 0
    except native_profile.RouteUnresolved:
        print(json.dumps({'ok': False, 'error': {'code': 'native_route_uninitialized',
                          'message': 'The native hook must establish this exact context route first'}}))
        return 2
    except ContextError as exc:
        print(json.dumps({"ok": False, "error": {"code": exc.code, "message": str(exc)}}))
    except Exception as exc:
        code = f"http_{exc.code}" if isinstance(exc, urllib.error.HTTPError) else type(exc).__name__
        print(json.dumps({"ok": False, "error": {"code": code, "message": "Relay operation failed; retry the same command. No global context or peer session was substituted."}}))
    finally:
        scope.close()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
