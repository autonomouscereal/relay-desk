"""Structured HTTP errors and middleware for coordd."""

from __future__ import annotations

import logging
from typing import Any

import asyncpg
from aiohttp import web

LOG = logging.getLogger("coordd")


class ApiError(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        *,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}
        self.headers = headers or {}

    def response(self) -> web.Response:
        return web.json_response(
            {
                "ok": False,
                "error": {
                    "code": self.code,
                    "message": self.message,
                    "details": self.details,
                },
            },
            status=self.status,
            headers=self.headers,
        )


def success(data: Any, event_id: int | None = None, status: int = 200) -> web.Response:
    body: dict[str, Any] = {"ok": True, "data": data}
    if event_id is not None:
        body["event_id"] = event_id
    return web.json_response(body, status=status)


@web.middleware
async def error_middleware(request: web.Request, handler):
    try:
        response = await handler(request)
    except ApiError as exc:
        response = exc.response()
    except web.HTTPException as exc:
        response = ApiError(
            exc.status,
            "http_error",
            exc.reason or "HTTP request failed",
        ).response()
    except (asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError) as exc:
        LOG.warning("PostgreSQL unavailable (%s)", type(exc).__name__)
        response = ApiError(
            503,
            "database_unavailable",
            "PostgreSQL is unavailable",
        ).response()
    except (TimeoutError, asyncpg.QueryCanceledError) as exc:
        LOG.warning("PostgreSQL request timed out (%s)", type(exc).__name__)
        response = ApiError(
            504,
            "database_timeout",
            "Database request timed out",
        ).response()
    except asyncpg.UniqueViolationError as exc:
        LOG.info("Uniqueness conflict: %s", exc.constraint_name)
        response = ApiError(
            409,
            "conflict",
            "The requested record already exists",
            {"constraint": exc.constraint_name or "unknown"},
        ).response()
    except asyncpg.ForeignKeyViolationError as exc:
        response = ApiError(
            422,
            "invalid_reference",
            "A referenced record does not exist",
            {"constraint": exc.constraint_name or "unknown"},
        ).response()
    except Exception:
        LOG.exception("Unhandled coordd request failure")
        response = ApiError(
            500,
            "internal_error",
            "The server could not complete the request",
        ).response()

    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "no-referrer")
    response.headers.setdefault("Cache-Control", "no-store")
    return response
