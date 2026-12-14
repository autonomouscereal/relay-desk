"""aiohttp application factory and service runner."""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import sys
from urllib.parse import urlsplit

import asyncpg
from aiohttp import web

from . import (
    api_attention,
    api_bounded,
    api_channels,
    api_collaboration,
    api_common,
    api_contracts,
    api_coordination,
    api_governance,
    api_topics,
    api_leases,
)
from .auth import auth_middleware
from .lan_identity import lan_boundary
from .config import Config
from .db import Database, apply_migrations
from .errors import ApiError, error_middleware

LOG = logging.getLogger("coordd")


@web.middleware
async def database_reconnect_middleware(request: web.Request, handler):
    database: Database = request.app["database"]
    needs_database = request.path == "/readyz" or request.path.startswith("/v1/")
    if needs_database and database.pool is None:
        try:
            await database.connect()
        except (asyncpg.PostgresError, OSError, RuntimeError) as exc:
            LOG.warning("PostgreSQL reconnect failed (%s)", type(exc).__name__)
    return await handler(request)


def _loopback_host(host: str) -> bool:
    try:
        name = urlsplit("//" + host).hostname or ""
    except ValueError:
        return False
    if name == "localhost":
        return True
    try:
        return ipaddress.ip_address(name).is_loopback
    except ValueError:
        return False


@web.middleware
async def development_host_middleware(request: web.Request, handler):
    """With development identity headers on, answer only requests addressed to a loopback host.

    In that mode X-Agent-ID alone names the caller, admin included. A web page that points its own host name at
    127.0.0.1 (DNS rebinding) is same-origin to the browser and could send that header. A browser always sends the
    page's host name in Host, so those requests are refused here before authentication.
    """
    config: Config = request.app["config"]
    host = request.headers.get("Host")
    if config.dev_identity_headers and host is not None and not _loopback_host(host):
        raise ApiError(421, "host_not_allowed", "Development identity mode answers loopback hosts only")
    return await handler(request)


async def _database_context(app: web.Application):
    config: Config = app["config"]
    database: Database = app["database"]
    if config.auto_migrate:
        try:
            applied = await apply_migrations(config.database_dsn, config.migrations_dir)
            if applied:
                LOG.info("Applied migrations: %s", ", ".join(applied))
        except (asyncpg.PostgresError, OSError, RuntimeError) as exc:
            LOG.warning("Automatic migrations could not run (%s)", type(exc).__name__)
    try:
        await database.connect()
    except (asyncpg.PostgresError, OSError, RuntimeError) as exc:
        # Keep process health available; /readyz and authenticated routes fail closed.
        LOG.warning("Starting without a PostgreSQL connection (%s)", type(exc).__name__)
    yield
    await database.close()


def create_app(config: Config | None = None) -> web.Application:
    config = config or Config.from_env()
    application = web.Application(
        middlewares=[lan_boundary, error_middleware, development_host_middleware, database_reconnect_middleware,
                     auth_middleware],
        client_max_size=max(
            config.max_json_bytes,
            ((config.max_artifact_bytes + 2) // 3) * 4 + config.max_json_bytes,
        ),
    )
    application["config"] = config
    application["database"] = Database(config)
    application.cleanup_ctx.append(_database_context)
    application.add_routes(
        [
            web.get("/", api_common.index),
            web.get("/assets/{path:.*}", api_common.static_asset),
            web.get("/healthz", api_common.healthz),
            web.get("/readyz", api_common.readyz),
            web.get("/v1/snapshot", api_common.snapshot),
            web.get("/v1/contracts", api_contracts.contracts),
            web.get("/v1/openapi.json", api_contracts.openapi),
            web.get('/v1/topics', api_topics.list_topics),
            web.post('/v1/topics', api_topics.create_topic),
            web.get('/v1/topics/{topic_id}', api_topics.get_topic),
            web.get('/v1/topics/{topic_id}/messages', api_topics.messages),
            web.get('/v1/topics/{topic_id}/messages/{message_id}', api_topics.get_message),
            web.post('/v1/topics/{topic_id}/messages', api_topics.post_message),
            web.post('/v1/topics/{topic_id}/members', api_topics.change_member),
            web.post('/v1/topics/{topic_id}/resources', api_topics.link_resource),
            web.delete('/v1/topics/{topic_id}/resources', api_topics.link_resource),
            web.get('/v1/subscriptions', api_topics.list_topics),
            web.put('/v1/subscriptions/{topic_id}', api_topics.subscription),
            web.delete('/v1/subscriptions/{topic_id}', api_topics.subscription),
            web.post('/v1/operations', api_leases.create_operation),
            web.get('/v1/operations/{operation_id}', api_leases.get_operation),
            web.post('/v1/resource-leases/acquire', api_leases.acquire),
            web.get('/v1/resource-leases/{lease_id}', api_leases.get_lease),
            web.post('/v1/resource-leases/{lease_id}/renew', api_leases.mutate_lease),
            web.post('/v1/resource-leases/{lease_id}/release', api_leases.mutate_lease),
            web.get("/v1/events", api_common.events),
            web.get("/v1/events/stream", api_common.event_stream),
            web.post("/v1/agents/register", api_common.register_agent),
            web.post("/v1/agents/{agent_id}/sessions", api_common.start_session),
            web.post(
                "/v1/sessions/{session_id}/heartbeat", api_common.heartbeat_session
            ),
            web.post("/v1/sessions/{session_id}/end", api_common.end_session),
            web.get("/v1/agents", api_common.list_agents),
            web.post("/v1/threads", api_common.create_thread),
            web.get("/v1/threads", api_common.list_threads),
            web.get("/v1/threads/{thread_id}", api_common.get_thread),
            web.get("/v1/threads/{thread_id}/messages", api_bounded.thread_messages),
            web.post("/v1/channels/ensure", api_channels.ensure_channel),
            web.get("/v1/channels", api_channels.list_channels),
            web.get("/v1/channels/feed", api_channels.aggregate_channel_feed),
            web.get(
                "/v1/channels/{thread_id}/feed", api_channels.channel_feed
            ),
            web.post(
                "/v1/channels/{thread_id}/messages",
                api_channels.post_channel_message,
            ),
            web.post("/v1/messages", api_coordination.post_message),
            web.get("/v1/inbox", api_coordination.inbox),
            web.post("/v1/messages/{message_id}/ack", api_coordination.ack_message),
            web.get("/v1/attention/tasks", api_attention.task_attention),
            web.post("/v1/tasks", api_coordination.create_task),
            web.get("/v1/tasks", api_coordination.list_tasks),
            web.get("/v1/tasks/{task_id}", api_coordination.get_task),
            web.post(
                "/v1/tasks/{task_id}/transition", api_coordination.transition_task
            ),
            web.post("/v1/claims/acquire", api_coordination.acquire_claim),
            web.post("/v1/claims/{claim_set_id}/renew", api_coordination.renew_claim),
            web.post(
                "/v1/claims/{claim_set_id}/release", api_coordination.release_claim
            ),
            web.post(
                "/v1/claims/{claim_set_id}/recovery-request",
                api_coordination.recovery_request,
            ),
            web.post(
                "/v1/claims/{claim_set_id}/recovery-decision",
                api_coordination.decide_recovery,
            ),
            web.get("/v1/claims", api_coordination.list_claims),
            web.post(
                "/v1/collaboration-windows", api_collaboration.create_window
            ),
            web.get(
                "/v1/collaboration-windows", api_collaboration.list_windows
            ),
            web.get(
                "/v1/collaboration-windows/{window_id}",
                api_collaboration.get_window,
            ),
            web.post(
                "/v1/collaboration-windows/{window_id}/attest",
                api_collaboration.attest_window,
            ),
            web.post(
                "/v1/collaboration-windows/{window_id}/preflight",
                api_collaboration.preflight_window,
            ),
            web.post(
                "/v1/collaboration-windows/{window_id}/revoke",
                api_collaboration.revoke_window,
            ),
            web.post("/v1/artifacts", api_governance.create_artifact),
            web.get("/v1/artifacts/{artifact_id}", api_governance.get_artifact),
            web.post("/v1/approvals", api_governance.request_approval),
            web.post(
                "/v1/approvals/{approval_id}/decision",
                api_governance.decide_approval,
            ),
            web.get("/v1/audit", api_governance.audit),
        ]
    )
    return application


def create_service_loop() -> asyncio.AbstractEventLoop:
    """Use socket-based accept on Windows without changing other processes.

    Proactor AcceptEx can close the listener after a client reset (WinError 64).
    This HTTP/PostgreSQL process uses no asyncio subprocesses or pipes. Windows
    SelectorEventLoop supports its sockets, with a 512-socket platform limit;
    the separate dispatcher retains its normal Proactor subprocess support.
    """
    if sys.platform == "win32":
        return asyncio.SelectorEventLoop()
    return asyncio.new_event_loop()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    config = Config.from_env()
    loop = create_service_loop()
    LOG.info("HTTP service event loop: %s", type(loop).__name__)
    try:
        web.run_app(
            create_app(config),
            host=config.host,
            port=config.port,
            access_log=LOG if config.access_log_enabled else None,
            loop=loop,
        )
    finally:
        # run_app normally closes it; also cover application/startup failures.
        if not loop.is_closed():
            loop.close()


if __name__ == "__main__":
    main()
