"""Inactive-by-default native routing, shared by hooks and exact-session CLIs.

Loading this module installs nothing. Manual selection requires a payload from
the supported exact-context resolver. It never looks up another task or session.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from dataclasses import dataclass, field
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
from typing import Mapping
import urllib.request
from urllib.parse import urlsplit
import uuid

# The LAN deployment's values come from the environment (see .env.example). Left blank, the LAN route is
# unconfigured: every comparison against them fails and callers stay on the loopback route.
PIN = os.environ.get('RELAY_DESK_LAN_CERT_SHA256', '').strip().lower()
RELAY_ORIGIN = os.environ.get('RELAY_DESK_LAN_ORIGIN', '').strip().rstrip('/')
MEMORY_ORIGIN = os.environ.get('RELAY_DESK_MEMORY_ORIGIN', '').strip().rstrip('/')
LAN_DATABASE = os.environ.get('RELAY_DESK_LAN_DATABASE', 'agent_memory').strip()
FIELDS = ('session_id', 'sessionId', 'conversation_id', 'conversationId', 'thread_id', 'threadId')
LEDGER_ROOT = Path.home() / '.relay-desk/route-ledger'
STATE_LIMIT = 8 * 1024 * 1024
LEDGER_LIMIT = 16384
TRANSCRIPT_LIMIT = 65536
READY_LIMIT = 16384
NATIVE_EVENTS = frozenset({'SessionStart', 'UserPromptSubmit', 'PreToolUse', 'PostToolUse',
                           'PostToolUseFailure', 'Stop', 'StopFailure', 'PreCompact', 'SessionEnd'})
NEW_SESSION_FIELDS = frozenset({'enabled', 'agents', 'from_utc', 'require_lan_ready',
                               'codex_session_roots', 'claude_transcript_roots'})
EXISTING_SESSION_FIELDS = frozenset({'enabled', 'agents', 'context_ids', 'authorization_id',
                                    'protected_origin', 'require_lan_ready'})
PROTECTED_ORIGIN = 'http://127.0.0.1:27831'


class RouteUnresolved(RuntimeError):
    """No safe route can be proved; Relay must wait, while memory continues."""


def _uuid(value):
    if not isinstance(value, str):
        return ''
    try:
        result = str(uuid.UUID(value))
    except ValueError:
        return ''
    return result if result == value.lower() else ''


def _utc(value):
    if not isinstance(value, str):
        raise ValueError('Timezone-aware timestamp required')
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('Timezone-aware timestamp required')
    return result.astimezone(timezone.utc)


def _path(value):
    if not isinstance(value, str) or not value:
        raise ValueError('Path required')
    # Native Windows hooks emit extended DOS paths; do not treat them as a
    # different transcript or let a device/UNC namespace bypass reviewed roots.
    if value.startswith('\\\\?\\'):
        value = value[4:]
    if value.startswith(('\\\\', '//')):
        raise ValueError('Local transcript path required')
    return Path(value.replace('\\', '/'))


def validate_new_sessions(profile):
    rule = profile.get('new_sessions')
    if rule is None:
        return None
    if not isinstance(rule, dict) or set(rule) - NEW_SESSION_FIELDS:
        raise ValueError('Invalid new-session rule fields')
    if type(rule.get('enabled')) is not bool or rule.get('require_lan_ready') is not True:
        raise ValueError('Explicit admission and readiness booleans required')
    agents = rule.get('agents')
    if (not isinstance(agents, list) or not agents
            or any(not isinstance(agent, str) or agent not in {'codex', 'claude'} for agent in agents)
            or len(set(agents)) != len(agents)):
        raise ValueError('Canonical unique agents required')
    _utc(rule.get('from_utc'))
    for field in ('codex_session_roots', 'claude_transcript_roots'):
        roots = rule.get(field)
        if roots is not None and (not isinstance(roots, list) or not roots or len(roots) > 8
                                  or any(not _path(root).is_absolute() for root in roots)):
            raise ValueError('Bounded absolute transcript roots required')
    return rule


def _read_json(path, limit):
    with path.open('rb') as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('Metadata exceeds read bound')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('Metadata object required')
    return value


def read_route_ledger(agent, native_id):
    if agent not in {'codex', 'claude'} or not _uuid(native_id):
        return None
    path = LEDGER_ROOT / agent / (native_id + '.json')
    try:
        value = _read_json(path, LEDGER_LIMIT)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        raise RouteUnresolved('Route ledger unavailable') from error
    if (value.get('version') != 1 or value.get('agent') != agent
            or value.get('context_id') != native_id or value.get('route') not in {'lan', 'protected'}):
        raise RouteUnresolved('Route ledger identity invalid')
    if 'descriptor' in value:
        try:
            descriptor = value['descriptor']
            checked = _stamp({'transport_descriptor': descriptor, 'transport_fingerprint': _fingerprint(descriptor)}, agent)
            if (checked['mode'] == 'lan_declared') != (value['route'] == 'lan'):
                raise ValueError('Ledger descriptor mode mismatch')
        except (TypeError, ValueError, KeyError) as error:
            raise RouteUnresolved('Route ledger descriptor invalid') from error
    return value


def _publish_immutable(value, path, reader):
    """Publish a complete immutable file; an O_EXCL writer is never visible."""
    temporary = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(prefix='.route-', suffix='.tmp', dir=path.parent)
        with os.fdopen(descriptor, 'wb') as handle:
            handle.write((json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode())
            handle.flush()
            os.fsync(handle.fileno())
        try:
            # A same-filesystem hard-link is atomic and refuses an existing
            # destination on NTFS/POSIX. Readers see all bytes or no file.
            os.link(temporary, path)
        except FileExistsError:
            pass
        winner = reader()
        if winner is None:
            raise RouteUnresolved('Published route unavailable')
        return winner
    except (OSError, ValueError) as error:
        raise RouteUnresolved('Route publication failed') from error
    finally:
        if temporary is not None:
            try:
                Path(temporary).unlink(missing_ok=True)
            except OSError:
                pass  # A committed winner cannot change because cleanup failed.


def _publish_route(value):
    path = LEDGER_ROOT / value['agent'] / (value['context_id'] + '.json')
    return _publish_immutable(value, path, lambda: read_route_ledger(value['agent'], value['context_id']))


def _state_paths(agent):
    if agent == 'codex':
        return [(Path.home() / '.codex/relay-desk-hook-state.json', 'v2')]
    return [(Path.home() / '.relay-desk/current/claude/state.json', 'v2'),
            (Path.home() / '.claude/relay-desk/state.json', 'claude')]


def _fingerprint(descriptor):
    return hashlib.sha256(json.dumps(descriptor, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _stamp(record, agent):
    if 'transport_descriptor' not in record and 'transport_fingerprint' not in record:
        return None
    route = record.get('transport_descriptor')
    if (not isinstance(route, dict) or any(not isinstance(v, str) for v in route.values())
            or route.get('agent_id') != agent or route.get('mode') not in {'protected', 'lan_declared'}
            or record.get('transport_fingerprint') != _fingerprint(route)):
        raise ValueError('Invalid saved route stamp')
    origin = urlsplit(route.get('origin', ''))
    if (origin.scheme not in {'http', 'https'} or not origin.hostname or origin.username is not None
            or origin.password is not None or origin.query or origin.fragment or origin.path not in {'', '/'}):
        raise ValueError('Invalid saved route origin')
    if route['mode'] == 'lan_declared' and (route['origin'] != RELAY_ORIGIN
            or route.get('certificate_sha256') != PIN or not _path(route.get('ca_file', '')).is_absolute()):
        raise ValueError('Invalid saved LAN route')
    return route


def _existing_binding_impl(agent, payload, paths=None, *, native_transition=False):
    """Read only exact binding metadata; never search a latest/live session."""
    native_id = _uuid(context_id(payload))
    if not native_id or agent not in {'codex', 'claude'}:
        return None
    cwd = payload.get('cwd') if isinstance(payload, dict) else None
    v2_key = None
    if isinstance(cwd, str) and _path(cwd).is_absolute():
        normalized = os.path.normcase(str(_path(cwd).resolve())).replace('\\', '/').rstrip('/').casefold()
        v2_key = hashlib.sha256(('relay-hook-context-v2\x1f' + agent + '\x1f' + native_id + '\x1f' + normalized).encode()).hexdigest()
    routes = []
    for path, kind in (_state_paths(agent) if paths is None else paths):
        try:
            state = _read_json(path, STATE_LIMIT)
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            return 'unknown'
        key = hashlib.sha256(('claude\x1f' + native_id).encode()).hexdigest() if kind == 'claude' else v2_key
        if key is None:
            # No workspace proof: do not inspect an unrelated context or allow
            # a first admission while a matching v2 binding could exist.
            if state.get('interactive_sessions'):
                return 'unknown'
            continue
        table = state.get('interactive_sessions', {})
        generations = state.get('session_generations' if kind == 'claude' else 'interactive_session_generations', {})
        if not isinstance(table, dict) or not isinstance(generations, dict):
            return 'unknown'
        if key not in table and key not in generations:
            continue
        record, durable = table.get(key), generations.get(key)
        if not isinstance(durable, dict):
            return 'unknown'
        number, nonce = durable.get('generation'), durable.get('creation_nonce')
        if type(number) is not int or number < 1 or not _uuid(nonce):
            return 'unknown'
        if record is not None:
            if (not isinstance(record, dict) or not _uuid(record.get('relay_session_id'))
                    or type(record.get('session_generation')) is not int
                    or record.get('session_generation') != number or record.get('creation_nonce') != nonce):
                return 'unknown'
            if kind == 'v2' and record.get('context_binding_sha256', record.get('harness_session_sha256')) != key:
                return 'unknown'
        if kind == 'v2':
            contexts = state.get('contexts', {})
            context = contexts.get(key) if isinstance(contexts, dict) else None
            if (not isinstance(context, dict) or context.get('context_sha256') != key
                    or context.get('harness_identity_sha256', hashlib.sha256(native_id.encode()).hexdigest()) != hashlib.sha256(native_id.encode()).hexdigest()
                    or context.get('workspace_sha256') != hashlib.sha256(normalized.encode()).hexdigest()
                    or (context.get('transport_transition') and not native_transition)):
                return 'unknown'
            transition = context.get('transport_transition')
            if transition and native_transition:
                auth = transition.get('native_authorization_id', '') if isinstance(transition, dict) else ''
                if (not isinstance(auth, str) or len(auth) != 64 or any(c not in '0123456789abcdef' for c in auth)
                        or transition.get('phase') not in {'ending', 'ended'}):
                    return 'unknown'
                target = _stamp({'transport_descriptor': transition.get('target_descriptor'),
                                 'transport_fingerprint': transition.get('target_fingerprint')}, agent)
                if not target or target['mode'] != 'lan_declared': return 'unknown'
        try:
            saved = _stamp(record, agent) if record is not None else None
            reserved = _stamp(durable, agent)
            if record is not None and saved != reserved:
                return 'unknown'
        except (ValueError, TypeError):
            return 'unknown'
        routes.append(reserved)
    stamped = [route for route in routes if route is not None]
    if stamped and any(route != stamped[0] for route in stamped):
        return 'unknown'
    return stamped[0] if stamped else ('legacy' if routes else None)


def _existing_binding(agent, payload):
    try:
        return _existing_binding_impl(agent, payload)
    except (OSError, ValueError, TypeError, AttributeError):
        return 'unknown'


def existing_route(agent, payload):
    value = _existing_binding(agent, payload)
    return ('lan' if value['mode'] == 'lan_declared' else 'protected') if isinstance(value, dict) else value


def validate_existing_sessions(profile):
    policy = profile.get('existing_sessions')
    if policy is None:
        return None
    if not isinstance(policy, dict) or set(policy) != EXISTING_SESSION_FIELDS:
        raise RouteUnresolved('Invalid existing-session policy fields')
    agents = policy.get('agents'); contexts = policy.get('context_ids')
    if (type(policy.get('enabled')) is not bool or policy.get('require_lan_ready') is not True
            or policy.get('protected_origin') != PROTECTED_ORIGIN
            or not isinstance(agents, list) or not agents
            or any(not isinstance(agent, str) or agent not in {'codex', 'claude'} for agent in agents)
            or len(set(agents)) != len(agents) or not isinstance(contexts, dict) or set(contexts) != set(agents)):
        raise RouteUnresolved('Invalid existing-session policy')
    authorization = policy.get('authorization_id', '')
    if (not isinstance(authorization, str) or len(authorization) != 64
            or any(character not in '0123456789abcdef' for character in authorization)):
        raise RouteUnresolved('Reviewed migration authorization required')
    for agent, values in contexts.items():
        if (not isinstance(values, list) or any(not _uuid(value) for value in values)
                or len(values) != len(set(values))
                or not set(values).issubset(profile.get('eligible_contexts', {}).get(agent, []))):
            raise RouteUnresolved('Explicit eligible migration contexts required')
    return policy


def migration_policy(profile, agent, payload):
    policy = validate_existing_sessions(profile)
    return policy if (policy and context_id(payload) in policy['context_ids'].get(agent, [])) else None


def native_source_binding(agent, payload):
    """Read this native binding only; a shared manual Claude mapping is separate."""
    paths = [(path, kind) for path, kind in _state_paths(agent)
             if agent == 'codex' or kind == 'claude']
    try:
        descriptor = _existing_binding_impl(agent, payload, paths, native_transition=True)
        if descriptor == 'unknown':
            raise ValueError('Invalid exact native mapping')
        native_id = _uuid(context_id(payload))
        for path, kind in paths:
            try:
                state = _read_json(path, STATE_LIMIT)
            except FileNotFoundError:
                continue
            if kind == 'claude':
                key = hashlib.sha256(('claude\x1f' + native_id).encode()).hexdigest()
            else:
                normalized = os.path.normcase(str(_path(payload['cwd']).resolve())).replace('\\', '/').rstrip('/').casefold()
                key = hashlib.sha256(('relay-hook-context-v2\x1f' + agent + '\x1f' + native_id + '\x1f' + normalized).encode()).hexdigest()
            record = state.get('interactive_sessions', {}).get(key)
            if record is not None:
                return {'session_id': record['relay_session_id'], 'generation': record['session_generation'],
                        'creation_nonce': record['creation_nonce'], 'context_sha256': key,
                        'descriptor': descriptor if isinstance(descriptor, dict) else None}
        return None
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        raise RouteUnresolved('Exact native source unavailable') from error


def migration_intent(agent, native_id):
    path = LEDGER_ROOT / agent / (native_id + '.migration.json')
    try:
        value = _read_json(path, LEDGER_LIMIT)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        raise RouteUnresolved('Migration intent unavailable') from error
    if (value.get('version') != 1 or value.get('agent') != agent or value.get('context_id') != native_id
            or value.get('target_origin') != RELAY_ORIGIN or value.get('certificate_sha256') != PIN
            or type(value.get('source_absent')) is not bool
            or type(value.get('source_generation')) is not int
            or not isinstance(value.get('authorization_id'), str) or len(value['authorization_id']) != 64
            or any(c not in '0123456789abcdef' for c in value['authorization_id'])):
        raise RouteUnresolved('Migration intent identity invalid')
    if value['source_absent']:
        if value.get('source_session_id') is not None or value['source_generation'] != 0 or value.get('source_creation_nonce') is not None:
            raise RouteUnresolved('Absent source intent invalid')
    elif (not _uuid(value.get('source_session_id')) or value['source_generation'] < 1
            or not _uuid(value.get('source_creation_nonce'))):
        raise RouteUnresolved('Migration intent source invalid')
    return value


def publish_migration_intent(profile, agent, payload, source):
    policy = migration_policy(profile, agent, payload)
    if not policy or not policy['enabled']:
        raise RouteUnresolved('Migration policy inactive')
    native_id = _uuid(context_id(payload))
    value = {'version': 1, 'agent': agent, 'context_id': native_id,
             'authorization_id': policy['authorization_id'], 'source_absent': source is None,
             'source_session_id': source['session_id'] if source else None,
             'source_generation': source['generation'] if source else 0,
             'source_creation_nonce': source['creation_nonce'] if source else None,
             'target_origin': RELAY_ORIGIN, 'certificate_sha256': PIN,
             'started_at_utc': datetime.now(timezone.utc).isoformat()}
    path = LEDGER_ROOT / agent / (native_id + '.migration.json')
    return _publish_immutable(value, path, lambda: migration_intent(agent, native_id))


def _migration_helper():
    path = Path(__file__).resolve().parents[2] / 'cli/current_session.py'
    if not path.is_file():
        path = Path(__file__).resolve().parent / 'cli-source-candidate/platform/cli/current_session.py'
    spec = importlib.util.spec_from_file_location('relay_native_migration_helper', path)
    if spec is None or spec.loader is None:
        raise RouteUnresolved('Migration helper unavailable')
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def source_environment(profile, agent, descriptor, original):
    descriptor = descriptor or {'origin': PROTECTED_ORIGIN, 'mode': 'protected', 'agent_id': agent}
    result = dict(original)
    result.update(RELAY_DESK_URL=descriptor['origin'], COORD_URL=descriptor['origin'],
                  RELAY_DESK_AGENT_ID=agent, COORD_AGENT_ID=agent)
    result.pop('RELAY_DESK_LAN_DECLARED_IDENTITY', None)
    result.pop('RELAY_DESK_CA_FILE', None)
    if original.get('RELAY_DESK_LAN_DECLARED_IDENTITY') == '1': result.pop('SSL_CERT_FILE', None)
    if descriptor.get('ca_file'):
        result['RELAY_DESK_CA_FILE'] = result['SSL_CERT_FILE'] = descriptor['ca_file']
    if descriptor['mode'] == 'lan_declared': result['RELAY_DESK_LAN_DECLARED_IDENTITY'] = '1'
    return _direct_memory_environment(profile, result)


def _migration_environment(profile, agent, payload, original, *, native, event):
    policy = migration_policy(profile, agent, payload)
    if not policy or not component_enabled(profile, 'relay'):
        return None
    if original.get('RELAY_DISPATCH_ACTIVE') == '1':
        return dict(original)
    source = native_source_binding(agent, payload) if native else None
    # Codex's owned hook performs teardown/replacement under ContextLock. The
    # outer prefix never changes its source before that work completes.
    if agent == 'codex' and native:
        if source and source['descriptor'] and source['descriptor']['mode'] == 'lan_declared':
            return None
        return source_environment(profile, agent, source.get('descriptor') if source else None, original)
    if not native:
        if policy['enabled']:
            return None  # The resolved owner CLI performs its guarded transition.
        saved = _existing_binding(agent, payload)
        if isinstance(saved, dict) and saved['mode'] == 'lan_declared': return None
        return source_environment(profile, agent, saved if isinstance(saved, dict) else None, original)
    # Claude's own client replaces only its mapping after authoritative LAN403.
    # A durable shared intent keeps an in-progress rotation on LAN after pause.
    intent = migration_intent(agent, _uuid(context_id(payload)))
    if intent:
        if source and not intent['source_absent'] and (source['generation'] < intent['source_generation']
                or source['generation'] == intent['source_generation'] and (
                    source['session_id'] != intent['source_session_id']
                    or source['creation_nonce'] != intent['source_creation_nonce'])):
            raise RouteUnresolved('Migration intent source changed')
        return None
    if source and isinstance(source.get('descriptor'), dict) and source['descriptor']['mode'] == 'lan_declared':
        return None
    source_env = source_environment(profile, agent, source.get('descriptor') if source else None, original)
    if not policy['enabled'] or event in {'SessionEnd', 'StopFailure'}:
        return source_env
    try:
        if not _lan_ready(profile, agent): return source_env
        helper = _migration_helper()
        if source and not helper.native_source_idle(agent, source['session_id'], source_env): return source_env
        current = native_source_binding(agent, payload)
        if current != source: return source_env
        publish_migration_intent(profile, agent, payload, source)
        return None
    except RouteUnresolved:
        raise
    except Exception:
        return source_env


def _native_root(agent, payload, event):
    if not isinstance(payload, dict) or event not in NATIVE_EVENTS:
        return False
    if payload.get('hook_event_name', event) != event:
        return False
    native_id = _uuid(context_id(payload))
    if not native_id or any(_uuid(payload[key]) != native_id for key in FIELDS if key in payload):
        return False
    child_keys = ('agent_id', 'agentId', 'parent_session_id', 'parentSessionId',
                  'parent_thread_id', 'parentThreadId', 'agent_transcript_path')
    if any(payload.get(key) not in (None, '') for key in child_keys):
        return False
    if agent == 'codex' and any(key in payload for key in ('agent_id', 'agent_type', 'agentId', 'agentType')):
        return False
    return True


def session_start_evidence(profile, agent, payload):
    """Bounded transcript metadata only; no filename/mtime/current-time guess."""
    rule = validate_new_sessions(profile)
    native_id = _uuid(context_id(payload))
    cwd = _path(payload.get('cwd', ''))
    if not cwd.is_absolute() or not native_id:
        raise ValueError('Exact absolute native workspace required')
    raw_path = payload.get('transcript_path') or payload.get('session_path')
    supplied = _path(raw_path)
    roots = rule.get('codex_session_roots' if agent == 'codex' else 'claude_transcript_roots')
    roots = [_path(value).resolve() for value in roots] if roots else [Path.home() / ('.codex/sessions' if agent == 'codex' else '.claude/projects')]
    if '..' in supplied.parts:
        raise ValueError('Transcript traversal refused')
    if not supplied.is_absolute():
        if agent != 'codex' or not supplied.parts or supplied.parts[0].casefold() != 'sessions':
            raise ValueError('Only rooted Codex sessions paths may be relative')
        candidates = [(root / Path(*supplied.parts[1:])).resolve() for root in roots]
    else:
        candidates = [supplied.resolve()]
    candidates = [path for path in dict.fromkeys(candidates)
                  if path.exists() and any(path.is_relative_to(root) for root in roots)]
    if len(candidates) != 1:
        raise ValueError('Exactly one reviewed transcript required')
    path = candidates[0]
    if path.suffix.casefold() != '.jsonl' or any(part.casefold() == 'subagents' for part in path.parts):
        raise ValueError('Root JSONL transcript required')
    if agent == 'claude' and path.stem != native_id:
        raise ValueError('Claude transcript identity mismatch')
    with path.open('rb') as handle:
        raw = handle.read(TRANSCRIPT_LIMIT)
    lines = raw.splitlines(keepends=True)
    records = []
    for line in lines:
        if not line.endswith((b'\n', b'\r')):
            break
        record = json.loads(line.decode('utf-8-sig'))
        if not isinstance(record, dict):
            raise ValueError('Transcript record object required')
        records.append(record)
        if agent == 'codex':
            break
    if not records:
        raise ValueError('Complete metadata record required')
    if agent == 'codex':
        record = records[0]; metadata = record.get('payload', {})
        if (record.get('type') != 'session_meta' or not isinstance(metadata, dict) or metadata.get('id') != native_id
                or metadata.get('session_id', native_id) != native_id
                or metadata.get('source') not in ('cli', 'vscode', 'exec', 'appServer')
                or metadata.get('thread_source', 'user') not in {'user', 'agent_created_thread'}
                or any(metadata.get(key) for key in ('parent_thread_id', 'parentThreadId', 'agent_path'))
                or _path(metadata.get('cwd', '')).resolve() != cwd.resolve()):
            raise ValueError('Codex root metadata identity mismatch')
        started = _utc(metadata.get('timestamp'))
    else:
        stamps = []
        workspace_verified = False
        for record in records:
            if record.get('sessionId') not in (None, native_id) or record.get('isSidechain') is True:
                raise ValueError('Claude root metadata identity mismatch')
            if record.get('sessionId') == native_id and record.get('cwd'):
                if _path(record['cwd']).resolve() != cwd.resolve():
                    raise ValueError('Claude workspace mismatch')
                workspace_verified = True
            if (record.get('sessionId') == native_id and record.get('timestamp')
                    and record.get('type') in {'queue-operation', 'user', 'assistant', 'system', 'summary'}):
                stamps.append(_utc(record['timestamp']))
        if not stamps or not workspace_verified:
            raise ValueError('Bound Claude start metadata unavailable')
        started = min(stamps)
    if (started - datetime.now(timezone.utc)).total_seconds() > 30:
        raise ValueError('Future native creation time refused')
    return started


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        fp.close()
        raise ValueError('Readiness redirects refused')


def _lan_ready(profile, agent):
    if not RELAY_ORIGIN or not PIN:
        raise ValueError('RELAY_DESK_LAN_ORIGIN and RELAY_DESK_LAN_CERT_SHA256 are not configured')
    if profile.get('relay_origin') != RELAY_ORIGIN or profile.get('server_certificate_der_sha256') != PIN:
        raise ValueError('Reviewed LAN endpoint and pin required')
    ca = _path(profile['ca_file'])
    if not ca.is_absolute():
        raise ValueError('Absolute per-client CA required')
    pem = ca.read_text(encoding='ascii')
    if hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest() != PIN:
        raise ValueError('Reviewed CA required')
    context = ssl.create_default_context(cadata=pem)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=context), _NoRedirect())
    request = urllib.request.Request(RELAY_ORIGIN + '/readyz', headers={'X-Agent-ID': agent})
    with opener.open(request, timeout=2.0) as response:
        raw = response.read(READY_LIMIT + 1)
    if len(raw) > READY_LIMIT:
        return False
    value = json.loads(raw)
    return (isinstance(value, dict) and value.get('ok') is True and isinstance(value.get('data'), dict)
            and value['data'].get('database') == LAN_DATABASE and value['data'].get('schema_ready') is True)


def _decision(profile, agent, payload, *, native=False, event=None):
    native_id = _uuid(context_id(payload))
    if not native_id:
        return None
    # A verified saved route preserves even a damaged/missing ledger. Legacy
    # unstamped records never become permission to reconsider a running session.
    rule = validate_new_sessions(profile)
    saved = _existing_binding(agent, payload) if rule else None
    try:
        ledger = read_route_ledger(agent, native_id)
    except RouteUnresolved:
        saved = _existing_binding(agent, payload)
        if isinstance(saved, dict):
            return {'route': 'lan' if saved['mode'] == 'lan_declared' else 'protected', 'descriptor': saved}
        raise
    if ledger is not None:
        saved = _existing_binding(agent, payload)
        if isinstance(saved, dict):
            return {'route': 'lan' if saved['mode'] == 'lan_declared' else 'protected', 'descriptor': saved}
        if saved == 'unknown':
            raise RouteUnresolved('Existing binding cannot be verified')
        return ledger
    if not rule:
        return None
    if saved == 'unknown':
        raise RouteUnresolved('Existing binding cannot be verified')
    if saved == 'legacy':
        if _legacy_preexisting(profile, agent, payload):
            return None  # Preserve its existing route; never relabel or admit it.
        raise RouteUnresolved('Unstamped existing route requires reconciliation')
    if not native or not _native_root(agent, payload, event):
        if isinstance(saved, dict):
            return {'route': 'lan' if saved['mode'] == 'lan_declared' else 'protected', 'descriptor': saved}
        return None
    exclusions = profile.get('excluded_contexts', {})
    if not isinstance(exclusions, dict) or any(not isinstance(v, list) for v in exclusions.values()):
        raise ValueError('Invalid excluded contexts')
    reason, started = 'no_start_evidence', None
    if isinstance(saved, dict):
        reason = 'existing_binding'
    elif not rule['enabled']:
        reason = 'rule_disabled'
    elif native_id in exclusions.get(agent, []):
        reason = 'excluded'
    elif agent not in rule['agents']:
        reason = 'agent_not_in_rule'
    else:
        try:
            started = session_start_evidence(profile, agent, payload)
        except (OSError, ValueError, TypeError) as error:
            raise RouteUnresolved('Native creation evidence pending') from error
        if started is not None:
            reason = 'pre_existing' if started < _utc(rule['from_utc']) else 'lan_unavailable'
            if reason == 'lan_unavailable':
                try:
                    if _lan_ready(profile, agent):
                        reason = 'new_session'
                except Exception:
                    pass
    value = {'version': 1, 'agent': agent, 'context_id': native_id,
             'route': 'lan' if reason == 'new_session' or isinstance(saved, dict) and saved['mode'] == 'lan_declared' else 'protected', 'reason': reason,
             'session_started_utc': started.isoformat() if started else None,
             'rule_from_utc': rule['from_utc'], 'decided_at_utc': datetime.now(timezone.utc).isoformat(),
             'event': event, 'profile_sha256': hashlib.sha256(json.dumps(profile,sort_keys=True,separators=(',',':')).encode()).hexdigest()}
    if isinstance(saved, dict):
        value['descriptor'] = saved
    return _publish_route(value)


def _new_route(profile, agent, payload, *, native=False, event=None):
    decision = _decision(profile, agent, payload, native=native, event=event)
    return bool(decision and decision['route'] == 'lan')


def _legacy_preexisting(profile, agent, payload):
    rule = validate_new_sessions(profile)
    if context_id(payload) in profile.get('excluded_contexts', {}).get(agent, []):
        return True
    try:
        return bool(rule and session_start_evidence(profile, agent, payload) < _utc(rule['from_utc']))
    except (OSError, ValueError, TypeError):
        return True  # Exact legacy binding preserves today's route, never admits.


def require_native_route_initialized(profile, agent, payload):
    """Manual callers may read a decision, never race to create its opposite."""
    rule = validate_new_sessions(profile)
    if (not profile.get('enabled') or not rule
            or context_id(payload) in profile.get('eligible_contexts', {}).get(agent, [])):
        return
    saved = _existing_binding(agent, payload)
    if saved == 'unknown':
        raise RouteUnresolved('Existing binding cannot be verified')
    if isinstance(saved, dict):
        return
    ledger = read_route_ledger(agent, _uuid(context_id(payload)))
    if ledger is None and saved == 'legacy' and _legacy_preexisting(profile, agent, payload):
        return
    if ledger is None:
        raise RouteUnresolved('native_route_uninitialized')


def context_id(payload):
    if isinstance(payload, dict):
        for key in FIELDS:
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return ''


def load_profile(original=None):
    original = os.environ if original is None else original
    configured = original.get('RELAY_DESK_NATIVE_PROFILE', '').strip()
    path = Path(configured) if configured else Path.home() / '.relay-desk/native-http-profile.json'
    if not path.exists() and not configured:
        return {'version': 1, 'enabled': False}
    with path.open('rb') as handle:
        raw = handle.read(65537)
    if len(raw) > 65536:
        raise ValueError('Native profile exceeds configuration bound')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('Native profile must be an object')
    return value


def _eligible(profile, agent, native_id, *, payload=None, native=False, event=None):
    if profile.get('enabled') is not True or not native_id or agent not in {'codex', 'claude'}:
        return False
    contexts = profile.get('eligible_contexts', {})
    if not isinstance(contexts, dict):
        raise ValueError('Explicit contexts must be an object')
    selected = contexts.get(agent, [])
    if not isinstance(selected, list) or any(not isinstance(x, str) or not x for x in selected):
        raise ValueError('Invalid explicit contexts')
    if native_id in selected:
        return True
    if payload is None:
        ledger = read_route_ledger(agent, _uuid(native_id))
        return bool(ledger and ledger['route'] == 'lan')
    return _new_route(profile, agent, payload, native=native, event=event)


def component_enabled(profile, component):
    """Legacy v1 profiles select both; explicit routing must name both booleans."""
    if 'components' not in profile:
        return True
    components = profile['components']
    if (not isinstance(components, dict) or set(components) != {'relay', 'memory'}
            or any(type(value) is not bool for value in components.values())):
        raise ValueError('Components must explicitly select relay and memory with booleans')
    return components[component]


def _protected_override(original, explicit_url):
    if explicit_url is not None:
        return True
    return any(original.get(name, '').strip() and original[name].rstrip('/') != RELAY_ORIGIN
               for name in ('COORD_URL', 'RELAY_DESK_URL'))


def candidate_for(agent, original=None, *, profile=None, explicit_url=None):
    """Cheap eligibility only; callers must still verify their exact payload."""
    original = os.environ if original is None else original
    if _protected_override(original, explicit_url):
        return False
    raw = (original.get('CODEX_THREAD_ID', '') if agent == 'codex' else
           original.get('CLAUDE_CODE_SESSION_ID') or original.get('CLAUDE_SESSION_ID', ''))
    try:
        native_id = str(uuid.UUID(raw.strip()))
    except (ValueError, AttributeError):
        return False
    profile = load_profile(original) if profile is None else profile
    if not component_enabled(profile, 'relay') or profile.get('enabled') is not True:
        return False
    # Cheap read-only gate: the exact-context resolver/selection must either
    # read an established decision or defer; this call never decides or probes.
    return (_eligible(profile, agent, native_id)
            or validate_new_sessions(profile) is not None)


def _validated_ca_file(value):
    ca = Path(value)
    if not ca.is_absolute():
        raise ValueError('Absolute per-client CA path required')
    der = ssl.PEM_cert_to_DER_cert(ca.read_text(encoding='ascii'))
    if hashlib.sha256(der).hexdigest() != PIN:
        raise ValueError('Public certificate changed')
    return str(ca)


def transport_route(agent, origin, original=None):
    """Describe the actual child transport without native metadata discovery."""
    original = os.environ if original is None else original
    origin = origin.rstrip('/')
    parsed = urlsplit(origin)
    if (parsed.scheme not in {'http', 'https'} or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment):
        raise ValueError('Transport origin must not contain credentials, query text, or a fragment')
    if original.get('RELAY_DESK_LAN_DECLARED_IDENTITY') == '1':
        if agent not in {'codex', 'claude'} or origin != RELAY_ORIGIN:
            raise ValueError('Reviewed declared LAN origin and canonical agent required')
        ca = _validated_ca_file(original.get('RELAY_DESK_CA_FILE') or original.get('SSL_CERT_FILE', ''))
        descriptor = {'mode': 'lan_declared', 'origin': origin, 'agent_id': agent,
                      'ca_file': ca, 'certificate_sha256': PIN}
    else:
        descriptor = {'mode': 'protected', 'origin': origin, 'agent_id': agent}
        if original.get('RELAY_DESK_CA_FILE', '').strip():
            descriptor['ca_file'] = original['RELAY_DESK_CA_FILE'].strip()
    fingerprint = hashlib.sha256(json.dumps(descriptor, sort_keys=True,
                                           separators=(',', ':')).encode()).hexdigest()
    return descriptor, fingerprint


def environment(profile, agent, payload, original, *, native=False, event=None, migration_target=False):
    """Candidate hook launcher contract: exact allowlist and child-only env."""
    result = dict(original)
    if profile.get('version') != 1:
        raise ValueError('Unsupported native profile version')
    if native and not _native_root(agent, payload, event):
        raise RouteUnresolved('Native root identity required')
    if profile.get('enabled') is not True:
        return result
    fixed = context_id(payload) in profile.get('eligible_contexts', {}).get(agent, [])
    if fixed and not migration_target:
        migration_env = _migration_environment(profile, agent, payload, original, native=native, event=event)
        if migration_env is not None:
            return migration_env
    decision = None if fixed else _decision(profile, agent, payload, native=native, event=event)
    if not fixed and not (decision and decision['route'] == 'lan'):
        if decision and decision['route'] == 'protected':
            descriptor = decision.get('descriptor', {'mode': 'protected', 'origin': 'http://127.0.0.1:27831', 'agent_id': agent})
            result.update(RELAY_DESK_URL=descriptor['origin'], COORD_URL=descriptor['origin'],
                          RELAY_DESK_AGENT_ID=agent, COORD_AGENT_ID=agent)
            result.pop('RELAY_DESK_LAN_DECLARED_IDENTITY', None)
            result.pop('RELAY_DESK_CA_FILE', None)
            if original.get('RELAY_DESK_LAN_DECLARED_IDENTITY') == '1':
                result.pop('SSL_CERT_FILE', None)
            if descriptor.get('ca_file'):
                result['RELAY_DESK_CA_FILE'] = descriptor['ca_file']
                result['SSL_CERT_FILE'] = descriptor['ca_file']
            return _direct_memory_environment(profile, result)
        return result
    relay_selected = component_enabled(profile, 'relay')
    memory_selected = component_enabled(profile, 'memory')
    if ((relay_selected and profile.get('relay_origin') != RELAY_ORIGIN)
            or (memory_selected and profile.get('memory_origin') != MEMORY_ORIGIN)):
        error = RouteUnresolved if decision or validate_new_sessions(profile) else ValueError
        raise error('Reviewed LAN origins required')
    if profile.get('server_certificate_der_sha256') != PIN:
        error = RouteUnresolved if decision or validate_new_sessions(profile) else ValueError
        raise error('Reviewed public certificate pin required')
    try:
        ca = _validated_ca_file(profile['ca_file'])
    except Exception as error:
        if validate_new_sessions(profile) is not None or decision:
            raise RouteUnresolved('Established LAN trust unavailable') from error
        raise
    if relay_selected:
        result.update(RELAY_DESK_URL=RELAY_ORIGIN, RELAY_DESK_LAN_DECLARED_IDENTITY='1',
                      RELAY_DESK_CA_FILE=str(ca), RELAY_DESK_AGENT_ID=agent,
                      COORD_URL=RELAY_ORIGIN, COORD_AGENT_ID=agent, SSL_CERT_FILE=str(ca))
        for name in ('COORD_TOKEN', 'COORD_ADMIN_TOKEN', 'COORD_SESSION_ID',
                     'RELAY_DESK_TOKEN', 'RELAY_DESK_INTERACTIVE_TOKEN'):
            result.pop(name, None)
    if memory_selected:
        result.update(AGENT_MEMORY_API_URL=MEMORY_ORIGIN, AGENT_MEMORY_API_CA_FILE=str(ca),
                      AGENT_MEMORY_API_AGENT_ID=agent, SSL_CERT_FILE=str(ca))
        result.pop('AGENT_MEMORY_API_DISABLE', None)
    else:
        # Explicit Relay-only selection keeps capture and inline replay on the
        # existing direct PostgreSQL route, despite inherited API configuration.
        for name in ('AGENT_MEMORY_API_URL', 'AGENT_MEMORY_API_CA_FILE',
                     'AGENT_MEMORY_API_AGENT_ID', 'AGENT_MEMORY_API_CONFIG'):
            result.pop(name, None)
        result['AGENT_MEMORY_API_DISABLE'] = '1'
    return result


@dataclass(frozen=True)
class ProfileSelection:
    selected: bool
    environment: Mapping[str, str] = field(repr=False)
    fingerprint: str = ''
    descriptor: Mapping[str, str] = field(default_factory=dict)


def select_profile(agent, payload, original=None, *, explicit_url=None, profile=None):
    """Manual routing preserves a complete explicit protected-route override."""
    original = dict(os.environ if original is None else original)
    if _protected_override(original, explicit_url):
        return ProfileSelection(False, original)
    profile = load_profile(original) if profile is None else profile
    require_native_route_initialized(profile, agent, payload)
    eligible = _eligible(profile, agent, context_id(payload), payload=payload)
    effective = environment(profile, agent, payload, original)
    if not eligible or effective.get('RELAY_DESK_LAN_DECLARED_IDENTITY') != '1' or not component_enabled(profile, 'relay'):
        return ProfileSelection(False, effective)
    descriptor = {'mode': 'lan_declared', 'origin': RELAY_ORIGIN, 'agent_id': agent,
                  'ca_file': effective['RELAY_DESK_CA_FILE'], 'certificate_sha256': PIN}
    fingerprint = hashlib.sha256(json.dumps(descriptor, sort_keys=True,
                                           separators=(',', ':')).encode()).hexdigest()
    return ProfileSelection(True, effective, fingerprint, descriptor)


def _note(error, stage):
    """Sanitized one-line diagnostic; never an exit status of its own."""
    print(json.dumps({'ok': False, 'error': 'native_profile_dispatch_fallback', 'stage': stage,
                      'error_type': type(error).__name__}), file=sys.stderr)


def _split(argv):
    """Launcher options before `--`, the unchanged original command after it."""
    if '--' in argv:
        index = argv.index('--')
        return argv[:index], argv[index + 1:]
    return argv, []


def native_command(command, agent):
    """Only installed native commands supply first-decision event provenance."""
    if not command or agent not in {'codex', 'claude'} or command.count('--event') != 1:
        return '', None
    index = command.index('--event')
    if index + 1 >= len(command) or command[index + 1] not in NATIVE_EVENTS:
        return '', None
    scripts = [value for value in command[1:index] if value.lower().endswith('.py')]
    if len(scripts) != 1:
        return '', None
    try:
        script = _path(scripts[0]).resolve()
    except (OSError, ValueError):
        return '', None
    integration = Path(__file__).resolve().parent.parent
    known = {integration / agent / 'relay_hook.py': 'relay',
             Path.home() / '.claude/memory_backend/agent_memory_hook.py': 'memory'}
    if agent == 'codex':
        known[integration / agent / 'hook_fanout.py'] = 'fanout'
    return known.get(script, ''), command[index + 1]


def _direct_memory_environment(profile, original):
    result = dict(original)
    if not component_enabled(profile, 'memory'):
        for name in ('AGENT_MEMORY_API_URL','AGENT_MEMORY_API_CA_FILE','AGENT_MEMORY_API_AGENT_ID','AGENT_MEMORY_API_CONFIG'):
            result.pop(name, None)
        result['AGENT_MEMORY_API_DISABLE'] = '1'
    return result


def main(argv=None):
    """Fail open: any launcher problem runs the original command unchanged.

    Claude Code treats hook exit status 2 as "block": it stops PreToolUse tool
    calls, rejects UserPromptSubmit prompts, keeps Stop from stopping and blocks
    PreCompact. So this wrapper never produces 2 itself. Only the original
    command's own exit status is returned.
    """
    options, command = _split(list(sys.argv[1:] if argv is None else argv))
    parser = argparse.ArgumentParser(description=__doc__, add_help=False)
    parser.add_argument('--profile', default='')
    parser.add_argument('--agent', default='')
    parser.add_argument('--describe', action='store_true')
    try:
        args, unknown = parser.parse_known_args(options)
        if unknown:
            raise ValueError('Unknown launcher options')
    except (SystemExit, ValueError) as error:
        args = argparse.Namespace(profile='', agent='', describe=False)
        _note(error, 'arguments')
    try:
        raw = sys.stdin.buffer.read()
    except Exception as error:  # noqa: BLE001 - never block the harness
        raw = b''
        _note(error, 'stdin')
    child_env = dict(os.environ)
    selected = False
    kind, event = native_command(command, args.agent)
    try:
        if args.profile and args.agent in {'codex', 'claude'}:
            try:
                payload = json.loads(raw)
            except (ValueError, UnicodeDecodeError):
                payload = {}
            profile = load_profile({'RELAY_DESK_NATIVE_PROFILE': args.profile})
            # Topic routing is agent-authenticated and independent of native
            # session identity. Intercept only our exact Relay hook command.
            # Combined fanout and memory invocations still run their originals.
            if isinstance(profile.get('topic_routing'), dict) and profile.get('enabled') is True and profile['topic_routing'].get('enabled') is True and kind:
                if args.describe:
                    print(json.dumps({'ok': True, 'agent': args.agent, 'topic_routing': True,
                                      'command_executed': False, 'native_binding_required': False}))
                    return 0
                if kind == 'relay':
                    try:
                        import topic_client
                        return topic_client.hook_main(args.agent, event, payload, profile=profile)
                    except Exception as error:
                        _note(error, 'topic_delivery')
                        return 0
                child_env = _direct_memory_environment(profile, os.environ)
                return subprocess.run(command, input=raw, env=child_env,
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0)).returncode
            child_env = environment(profile, args.agent, payload, os.environ,
                                    native=bool(kind) and not args.describe, event=event)
            selected = child_env != dict(os.environ)
    except RouteUnresolved as error:
        _note(error, 'route_unresolved')
        if kind == 'relay' and not args.describe:
            return 0
        # Never skip the combined Codex fanout or a memory child. The direct
        # Codex Relay entry repeats the decision and skips only its own handler.
        child_env = _direct_memory_environment(profile, os.environ) if kind in {'memory', 'fanout'} else dict(os.environ)
        selected = False
    except Exception as error:  # noqa: BLE001 - fall back to today's route
        child_env = dict(os.environ)
        selected = False
        _note(error, 'profile')
    if args.describe:
        print(json.dumps({'ok': True, 'agent': args.agent, 'profile_selected': selected,
                          'relay_origin': child_env.get('RELAY_DESK_URL') if selected else None,
                          'memory_origin': child_env.get('AGENT_MEMORY_API_URL') if selected else None,
                          'command_executed': False, 'secret_values_output': False}))
        return 0
    if not command:
        _note(ValueError('no original command after --'), 'command')
        return 0
    try:
        return subprocess.run(command, input=raw, env=child_env,
                              creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0)).returncode
    except Exception as error:  # noqa: BLE001 - e.g. original interpreter missing
        _note(error, 'spawn')
        return 1


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except BaseException as error:  # noqa: BLE001 - last resort, still non-blocking
        _note(error, 'unexpected')
        raise SystemExit(1)
