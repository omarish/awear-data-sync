"""Entrypoint: migrate, then loop sync cycles."""

from __future__ import annotations

import asyncio
import logging
import sys

from awear_sync import db
from awear_sync.client import AwearClient
from awear_sync.config import get_settings
from awear_sync.migrate import apply_migrations
from awear_sync.sync import run_cycle

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("awear_sync")

# Consecutive zero-insert cycles before we start complaining.
EMPTY_CYCLE_WARN = 3


async def _async_main() -> None:
    settings = get_settings()
    if not settings.database_url:
        raise SystemExit("DATABASE_URL is required")
    if not settings.awear_api_key:
        raise SystemExit("AWEAR_API_KEY is required")

    applied = await apply_migrations()
    if applied:
        logger.info("migrations applied: %s", applied)
    else:
        logger.info("migrations up to date")

    await db.connect_pool()
    client = AwearClient(settings)
    empty_cycles = 0
    try:
        while True:
            logger.info("starting sync cycle")
            try:
                detail = await run_cycle(client, settings)
                parts = detail.get("participants") or []
                total_records = sum(p.get("records") or 0 for p in parts)
                missing = sum(p.get("missing_records") or 0 for p in parts)
                logger.info(
                    "cycle done participants=%s inserted=%s missing_vs_api=%s",
                    len(parts),
                    total_records,
                    missing,
                )
                # A quiet syncer and a broken syncer look identical in the logs
                # otherwise — this is the check that would have caught the
                # coverage bug on day one.
                empty_cycles = empty_cycles + 1 if total_records == 0 else 0
                if empty_cycles >= EMPTY_CYCLE_WARN and missing:
                    logger.warning(
                        "no rows inserted for %s consecutive cycles while the API "
                        "reports %s records we do not hold",
                        empty_cycles,
                        missing,
                    )
            except Exception:
                # Stay up across transient API/auth failures (e.g. key not set yet).
                logger.exception("cycle failed; will retry after sleep")
                if settings.once:
                    raise
            if settings.once:
                break
            logger.info("sleeping %.0fs", settings.sync_interval_seconds)
            await asyncio.sleep(settings.sync_interval_seconds)
    finally:
        await client.aclose()
        await db.close_pool()


def main() -> None:
    asyncio.run(_async_main())


if __name__ == "__main__":
    main()
