"""Apply numbered SQL migrations from migrations/."""

from __future__ import annotations

import logging
from pathlib import Path

import asyncpg

from awear_sync.config import get_settings

logger = logging.getLogger("awear_sync.migrate")


def migrations_dir() -> Path:
    candidates = [
        Path(__file__).resolve().parents[2] / "migrations",
        Path("/app/migrations"),
    ]
    for path in candidates:
        if path.is_dir():
            return path
    raise RuntimeError("migrations/ directory not found")


def _normalize_dsn(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql://" + url.removeprefix("postgres://")
    return url


async def apply_migrations(dsn: str | None = None) -> list[str]:
    settings = get_settings()
    url = dsn or settings.database_url
    if not url:
        raise RuntimeError("DATABASE_URL is not set")

    applied: list[str] = []
    conn = await asyncpg.connect(_normalize_dsn(url), statement_cache_size=0)
    try:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
              version     TEXT PRIMARY KEY,
              applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        rows = await conn.fetch("SELECT version FROM schema_migrations")
        done = {r["version"] for r in rows}

        files = sorted(migrations_dir().glob("*.sql"))
        if not files:
            logger.warning("no migration files in %s", migrations_dir())
            return applied

        for path in files:
            version = path.name
            if version in done:
                logger.info("skip %s (already applied)", version)
                continue
            sql = path.read_text(encoding="utf-8")
            logger.info("applying %s", version)
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (version) VALUES ($1)",
                    version,
                )
            applied.append(version)
            logger.info("applied %s", version)
    finally:
        await conn.close()
    return applied
