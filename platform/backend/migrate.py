"""Apply checksum-protected coordd SQL migrations."""

from __future__ import annotations

import asyncio

from .config import Config
from .db import apply_migrations


async def _run() -> None:
    config = Config.from_env()
    applied = await apply_migrations(config.database_dsn, config.migrations_dir)
    if applied:
        print("Applied: " + ", ".join(applied))
    else:
        print("Migrations are current")


def main() -> None:
    asyncio.run(_run())


if __name__ == "__main__":
    main()
