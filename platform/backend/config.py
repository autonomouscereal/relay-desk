"""Environment-only configuration for coordd."""

from __future__ import annotations

import ipaddress
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path


def _flag(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _csv(name: str) -> tuple[str, ...]:
    return tuple(x.strip() for x in os.environ.get(name, '').split(',') if x.strip())


def _integer(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    value = int(raw)
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


@dataclass(frozen=True, slots=True)
class Config:
    database_dsn: str = field(repr=False)
    host: str = "127.0.0.1"
    port: int = 27831
    dev_identity_headers: bool = False
    lan_declared_identity: bool = False
    lan_trusted_ordinary: bool = False
    lan_allowed_sources: tuple[str, ...] = ()
    # Post-only LAN sources: each may send one kind of request, a STATUS post to a listed topic as a listed agent.
    lan_post_only_sources: tuple[str, ...] = ()
    lan_post_only_topics: tuple[str, ...] = ()
    lan_post_only_agents: tuple[str, ...] = ()
    admin_token: str = field(default="", repr=False)
    token_derivation_secret: str = field(default="", repr=False)
    tls_terminated: bool = False
    auto_migrate: bool = False
    access_log_enabled: bool = False
    static_dir: Path | None = None
    max_json_bytes: int = 1_048_576
    max_artifact_bytes: int = 8_388_608
    pool_min_size: int = 1
    pool_max_size: int = 10
    command_timeout_seconds: int = 30
    pool_acquire_timeout_seconds: int = 5
    presence_seconds: int = 45
    channel_message_rate_limit: int = 60
    channel_lock_timeout_ms: int = 3_000
    sse_poll_seconds: float = 1.0
    sse_heartbeat_seconds: float = 15.0

    @classmethod
    def from_env(cls) -> "Config":
        static_raw = os.environ.get("COORD_STATIC_DIR", "").strip()
        config = cls(
            database_dsn=os.environ.get("COORD_DATABASE_DSN", "").strip(),
            host=os.environ.get("COORD_HOST", "127.0.0.1").strip(),
            port=_integer("COORD_PORT", 27831, 1, 65535),
            dev_identity_headers=_flag("COORD_DEV_IDENTITY_HEADERS"),
            lan_declared_identity=_flag("COORD_LAN_DECLARED_IDENTITY"),
            lan_trusted_ordinary=_flag('COORD_LAN_TRUSTED_ORDINARY'),
            lan_allowed_sources=tuple(x.strip() for x in os.environ.get('COORD_LAN_ALLOWED_SOURCES','').split(',') if x.strip()),
            lan_post_only_sources=_csv('COORD_LAN_POST_ONLY_SOURCES'),
            lan_post_only_topics=_csv('COORD_LAN_POST_ONLY_TOPICS'),
            lan_post_only_agents=_csv('COORD_LAN_POST_ONLY_AGENTS'),
            admin_token=os.environ.get("COORD_ADMIN_TOKEN", ""),
            token_derivation_secret=os.environ.get(
                "COORD_TOKEN_DERIVATION_SECRET",
                os.environ.get("COORD_ADMIN_TOKEN", ""),
            ),
            tls_terminated=_flag("COORD_TLS_TERMINATED"),
            auto_migrate=_flag("COORD_AUTO_MIGRATE"),
            access_log_enabled=_flag("COORD_ACCESS_LOG"),
            static_dir=Path(static_raw).resolve() if static_raw else None,
            max_json_bytes=_integer(
                "COORD_MAX_JSON_BYTES", 1_048_576, 1024, 16_777_216
            ),
            max_artifact_bytes=_integer(
                "COORD_MAX_ARTIFACT_BYTES", 8_388_608, 1024, 134_217_728
            ),
            pool_min_size=_integer("COORD_POOL_MIN_SIZE", 1, 1, 50),
            pool_max_size=_integer("COORD_POOL_MAX_SIZE", 10, 1, 100),
            command_timeout_seconds=_integer(
                "COORD_COMMAND_TIMEOUT_SECONDS", 30, 1, 300
            ),
            pool_acquire_timeout_seconds=_integer(
                "COORD_POOL_ACQUIRE_TIMEOUT_SECONDS", 5, 1, 60
            ),
            presence_seconds=_integer("COORD_PRESENCE_SECONDS", 45, 5, 3600),
            channel_message_rate_limit=_integer(
                "COORD_CHANNEL_MESSAGE_RATE_LIMIT", 60, 1, 1000
            ),
            channel_lock_timeout_ms=_integer(
                "COORD_CHANNEL_LOCK_TIMEOUT_MS", 3_000, 100, 30_000
            ),
        )
        config.validate()
        return config

    def validate(self) -> None:
        if self.lan_trusted_ordinary and not self.lan_declared_identity:
            raise ValueError('Trusted LAN ordinary authority requires explicit LAN declared mode')
        if self.lan_declared_identity:
            if self.dev_identity_headers or not self.lan_allowed_sources:
                raise ValueError('LAN declared mode requires explicit source allowlist and dev mode disabled')
            for source in self.lan_allowed_sources:
                address=ipaddress.ip_address(source)
                if not address.is_private or address.is_unspecified:
                    raise ValueError('LAN mode allows explicit private source addresses only')
        self._validate_post_only()
        if self.pool_min_size > self.pool_max_size:
            raise ValueError("COORD_POOL_MIN_SIZE cannot exceed COORD_POOL_MAX_SIZE")
        try:
            is_loopback = ipaddress.ip_address(self.host).is_loopback
        except ValueError:
            is_loopback = self.host.lower() == "localhost"
        if not is_loopback and (not self.admin_token or not self.tls_terminated):
            raise ValueError(
                "Non-loopback binding requires COORD_ADMIN_TOKEN and "
                "COORD_TLS_TERMINATED=1"
            )
        if self.dev_identity_headers and not is_loopback:
            raise ValueError("Development identity headers require loopback binding")

    def _validate_post_only(self) -> None:
        """Post-only sources need LAN declared mode and all three lists; they stay out of the full allowlist."""
        lists = (self.lan_post_only_sources, self.lan_post_only_topics, self.lan_post_only_agents)
        if not any(lists):
            return
        if not all(lists):
            raise ValueError('COORD_LAN_POST_ONLY_SOURCES, _TOPICS and _AGENTS are set together or not at all')
        if not self.lan_declared_identity:
            raise ValueError('Post-only LAN sources require explicit LAN declared mode')
        for source in self.lan_post_only_sources:
            address = ipaddress.ip_address(source)
            if not address.is_private or address.is_unspecified:
                raise ValueError('Post-only LAN sources must be explicit private addresses')
            if source in self.lan_allowed_sources:
                raise ValueError('A post-only LAN source cannot also be in COORD_LAN_ALLOWED_SOURCES')
        for topic in self.lan_post_only_topics:
            try:
                canonical = str(uuid.UUID(topic))
            except ValueError as exc:
                raise ValueError('COORD_LAN_POST_ONLY_TOPICS takes topic UUIDs') from exc
            if topic != canonical:
                raise ValueError('COORD_LAN_POST_ONLY_TOPICS takes lowercase hyphenated topic UUIDs')
        from .validation import AGENT_ID_RE
        for agent in self.lan_post_only_agents:
            if not AGENT_ID_RE.fullmatch(agent) or agent in {'admin', 'human-admin', 'dispatcher'}:
                raise ValueError('COORD_LAN_POST_ONLY_AGENTS takes ordinary agent ids only')

    @property
    def migrations_dir(self) -> Path:
        return Path(__file__).resolve().parent.parent / "migrations"
