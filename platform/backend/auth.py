"""Bearer and explicitly enabled loopback development authentication."""

from __future__ import annotations

import hashlib
import hmac
import uuid
from dataclasses import dataclass

from aiohttp import web

from .config import Config
from .db import Database
from .errors import ApiError
from .validation import validate_agent_id


@dataclass(frozen=True, slots=True)
class AuthContext:
    agent_id: str
    session_id: uuid.UUID | None = None
    is_admin: bool = False
    scopes: tuple[str, ...] = ()
    token_id: uuid.UUID | None = None
    session_kind: str | None = None
    session_fresh: bool = False
    lan_ordinary: bool = False


def session_kind_for_scopes(scopes: tuple[str, ...]) -> str:
    if scopes == ("dispatcher",):
        return "dispatcher"
    if scopes == ("interactive",):
        return "interactive"
    if scopes == ("agent",):
        return "legacy"
    raise ApiError(
        403,
        "invalid_token_scopes",
        "Agent credentials require exactly one interactive or dispatcher scope",
    )


def _bearer(request: web.Request) -> str:
    raw = request.headers.get("Authorization", "")
    scheme, separator, token = raw.partition(" ")
    if not separator or scheme.lower() != "bearer" or not token.strip():
        return ""
    return token.strip()


def session_free_path(path: str) -> bool:
    """Topic/resource authority is independent of native or Relay sessions."""
    return any(path == prefix or path.startswith(prefix + "/") for prefix in (
        "/v1/topics", "/v1/subscriptions", "/v1/operations", "/v1/resource-leases"
    ))


async def _authenticate(request: web.Request) -> AuthContext:
    config: Config = request.app["config"]
    database: Database = request.app["database"]
    token = _bearer(request)
    context: AuthContext | None = None

    if config.lan_declared_identity:
        # No credential is accepted or issued in this mode. Preserve native
        # legacy-session semantics; token-bound authoritative operations deny.
        agent_id = validate_agent_id(request.headers.get('X-Agent-ID','').strip().lower())
        if agent_id in {'admin','human-admin','dispatcher'}:
            raise ApiError(403,'reserved_identity','LAN declarations have no administrator/dispatcher authority')
        pool = database.require_pool()
        async with pool.acquire() as connection:
            await connection.execute("""INSERT INTO agent_coordination.agents(agent_id,display_name,system)
                VALUES($1,$1,'LAN declared identity; unverified') ON CONFLICT(agent_id) DO NOTHING""",agent_id)
            enabled = await connection.fetchval('SELECT enabled FROM agent_coordination.agents WHERE agent_id=$1',agent_id)
        if enabled:
            context=AuthContext(agent_id,scopes=('agent',))
    elif token and config.admin_token and hmac.compare_digest(token, config.admin_token):
        context = AuthContext("human-admin", is_admin=True, scopes=("admin",))
    elif token:
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        pool = database.require_pool()
        async with pool.acquire() as connection:
            row = await connection.fetchrow(
                """
                SELECT t.token_id, t.agent_id, t.scopes
                FROM agent_coordination.agent_tokens t
                JOIN agent_coordination.agents a ON a.agent_id = t.agent_id
                WHERE t.token_sha256 = $1
                  AND t.active = true
                  AND a.enabled = true
                """,
                token_hash,
            )
        if row:
            scopes = tuple(row["scopes"])
            session_kind_for_scopes(scopes)
            context = AuthContext(
                row["agent_id"], scopes=scopes, token_id=row["token_id"]
            )
    elif config.dev_identity_headers:
        raw_agent = request.headers.get("X-Agent-ID", "").strip().lower()
        if raw_agent in {"admin", "human-admin"}:
            context = AuthContext("human-admin", is_admin=True, scopes=("admin",))
        elif raw_agent:
            agent_id = validate_agent_id(raw_agent)
            pool = database.require_pool()
            async with pool.acquire() as connection:
                exists = await connection.fetchval(
                    "SELECT enabled FROM agent_coordination.agents WHERE agent_id = $1",
                    agent_id,
                )
            if exists:
                context = AuthContext(agent_id, scopes=("agent",))

    if context is None:
        raise ApiError(
            401, "authentication_required", "Valid agent authentication is required"
        )

    # A stale, moved, ended, or malformed native-session header must not
    # prevent topic access or affect the authenticated agent on these routes.
    if session_free_path(request.path):
        return context

    session_raw = request.headers.get("X-Session-ID", "").strip()
    if session_raw:
        try:
            session_id = uuid.UUID(session_raw)
        except ValueError as exc:
            raise ApiError(
                401, "invalid_session", "X-Session-ID is not a UUID"
            ) from exc
        pool = database.require_pool()
        allow_ended = request.path == f"/v1/sessions/{session_id}/end"
        async with pool.acquire() as connection:
            session = await connection.fetchrow(
                """
                SELECT session_id, auth_token_id, session_kind,
                       last_heartbeat_at > clock_timestamp()
                           - ($3::integer * interval '1 second') AS heartbeat_fresh
                FROM agent_coordination.sessions
                WHERE session_id = $1
                  AND agent_id = $2
                  AND (ended_at IS NULL OR $4::boolean)
                """,
                session_id,
                context.agent_id,
                config.presence_seconds,
                allow_ended,
            )
        if not session:
            raise ApiError(
                401, "invalid_session", "Session does not belong to this identity"
            )
        expected_kind = session_kind_for_scopes(context.scopes)
        bound_token_id = session["auth_token_id"]
        if bound_token_id is not None:
            if context.token_id != bound_token_id:
                raise ApiError(
                    401,
                    "session_token_mismatch",
                    "Session is bound to a different credential",
                )
            if session["session_kind"] != expected_kind:
                raise ApiError(
                    401,
                    "session_scope_mismatch",
                    "Credential scope no longer matches the session kind",
                )
        elif not (
            context.token_id is None and session["session_kind"] == "legacy"
        ):
            raise ApiError(
                401,
                "session_token_mismatch",
                "Legacy unbound sessions cannot carry token authority",
            )
        lan_ordinary=False
        if config.lan_declared_identity and config.lan_trusted_ordinary and bound_token_id is None and session['session_kind']=='legacy':
            from .lan_identity import peer_ip
            async with pool.acquire() as connection:
                lan_ordinary=bool(await connection.fetchval('''SELECT true FROM agent_coordination.lan_session_attribution
                    WHERE session_id=$1 AND declared_agent_id=$2 AND source_ip=$3::inet''',session_id,context.agent_id,peer_ip(request)))
            if not lan_ordinary:
                raise ApiError(403,'lan_session_source_mismatch','This trusted LAN session was not issued to this socket source and declaration')
        context = AuthContext(
            context.agent_id,
            session_id=session_id,
            is_admin=context.is_admin,
            scopes=context.scopes,
            token_id=context.token_id,
            session_kind=session["session_kind"],
            session_fresh=bool(session["heartbeat_fresh"]),
            lan_ordinary=lan_ordinary,
        )
    return context


@web.middleware
async def auth_middleware(request: web.Request, handler):
    public = not request.path.startswith("/v1/") or request.path in {
        "/healthz",
        "/readyz",
    }
    if not public:
        request["auth"] = await _authenticate(request)
    return await handler(request)


def auth_context(request: web.Request) -> AuthContext:
    context = request.get("auth")
    if not isinstance(context, AuthContext):
        raise ApiError(401, "authentication_required", "Authentication is required")
    return context


def require_admin(request: web.Request) -> AuthContext:
    context = auth_context(request)
    if not context.is_admin and "admin" not in context.scopes:
        raise ApiError(403, "admin_required", "An admin-scoped identity is required")
    return context


def require_session(request: web.Request) -> AuthContext:
    context = auth_context(request)
    if context.session_id is None:
        raise ApiError(
            422, "session_required", "X-Session-ID is required for this mutation"
        )
    return context


def require_topic_operator(request: web.Request) -> AuthContext:
    """Resource capabilities require the agent's ordinary authority, no session.

    Trusted LAN declarations retain their explicit unverified attribution and
    socket-source restriction. They are never promoted to verified identities.
    """
    context = auth_context(request)
    if context.scopes == ("interactive",) and context.token_id is not None:
        return context
    config = request.app.get("config")
    if (getattr(config, "lan_declared_identity", False) is True
            and getattr(config, "lan_trusted_ordinary", False) is True
            and context.scopes == ("agent",) and not context.is_admin):
        from .lan_identity import attribution, peer_ip
        marker = attribution.get()
        source = peer_ip(request)
        if (marker and marker.get("ordinary_authority") == "trusted-lan"
                and marker.get("verified") is False
                and marker.get("source_ip") == source
                and marker.get("declared_agent_id") == context.agent_id
                and source in config.lan_allowed_sources):
            return context
    raise ApiError(403, "operation_authority_required",
                   "Interactive agent authority or explicitly trusted LAN authority is required")


def require_interactive_session(
    request: web.Request, *, require_fresh: bool = True
) -> AuthContext:
    context = auth_context(request)
    if getattr(request.app.get('config'),'lan_declared_identity',False) is True:
        if getattr(request.app.get('config'),'lan_trusted_ordinary',False) is True and context.lan_ordinary:
            context=require_session(request)
            if require_fresh and not context.session_fresh:
                raise ApiError(409,'session_stale','The trusted LAN session heartbeat is stale')
            return context
        raise ApiError(403,'token_bound_operation_unavailable','This native operation requires a verified token-bound interactive session; unavailable in unverified LAN mode')
    if "dispatcher" in context.scopes:
        raise ApiError(
            403,
            "dispatcher_forbidden",
            "Dispatcher credentials cannot perform authoritative mutations",
        )
    if context.is_admin or context.scopes != ("interactive",):
        raise ApiError(
            403,
            "interactive_scope_required",
            "A token-bound interactive identity is required",
        )
    context = require_session(request)
    if context.token_id is None or context.session_kind != "interactive":
        raise ApiError(
            403,
            "interactive_session_required",
            "A token-bound interactive session is required",
        )
    if require_fresh and not context.session_fresh:
        raise ApiError(
            409,
            "session_stale",
            "The interactive session heartbeat is stale",
        )
    return context


def require_interactive_or_admin(request: web.Request) -> AuthContext:
    context = auth_context(request)
    if context.is_admin or "admin" in context.scopes:
        return context
    return require_interactive_session(request)
