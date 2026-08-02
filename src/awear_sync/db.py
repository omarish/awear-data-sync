"""Postgres access via asyncpg (PgBouncer transaction mode safe)."""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

import asyncpg

from awear_sync.config import get_settings

logger = logging.getLogger("awear_sync.db")

# PgBouncer transaction pooling breaks prepared statements.
_POOL_KWARGS: dict[str, Any] = {
    "min_size": 1,
    "max_size": 5,
    "command_timeout": 120,
    "statement_cache_size": 0,
}

_pool: asyncpg.Pool | None = None


def _normalize_dsn(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql://" + url.removeprefix("postgres://")
    return url


async def connect_pool(dsn: str | None = None) -> asyncpg.Pool:
    global _pool
    url = dsn or get_settings().database_url
    if not url:
        raise RuntimeError("DATABASE_URL is not set")
    _pool = await asyncpg.create_pool(_normalize_dsn(url), **_POOL_KWARGS)
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("database pool is not initialized")
    return _pool


async def upsert_member(member: dict[str, Any]) -> None:
    pool = get_pool()
    pid = member["participantId"]
    joined = parse_ts(member.get("joinedAt"))
    await pool.execute(
        """
        INSERT INTO members (
          participant_id, status, joined_at, access_state, device_id, has_slot, raw, synced_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, now())
        ON CONFLICT (participant_id) DO UPDATE SET
          status = EXCLUDED.status,
          joined_at = EXCLUDED.joined_at,
          access_state = EXCLUDED.access_state,
          device_id = EXCLUDED.device_id,
          has_slot = EXCLUDED.has_slot,
          raw = EXCLUDED.raw,
          synced_at = now()
        """,
        pid,
        member.get("status"),
        joined,
        member.get("accessState"),
        member.get("deviceId"),
        member.get("hasSlot"),
        json.dumps(member),
    )


async def upsert_member_stats(participant_id: str, stats: dict[str, Any]) -> None:
    pool = get_pool()
    await pool.execute(
        """
        INSERT INTO member_stats (
          participant_id, total_samples, total_hours, first_record, last_record, raw, synced_at
        ) VALUES ($1, $2, $3, $4, $5, $6::jsonb, now())
        ON CONFLICT (participant_id) DO UPDATE SET
          total_samples = EXCLUDED.total_samples,
          total_hours = EXCLUDED.total_hours,
          first_record = EXCLUDED.first_record,
          last_record = EXCLUDED.last_record,
          raw = EXCLUDED.raw,
          synced_at = now()
        """,
        participant_id,
        stats.get("totalSamples"),
        stats.get("totalHours"),
        parse_ts(stats.get("firstRecord")),
        parse_ts(stats.get("lastRecord")),
        json.dumps(stats),
    )


async def upsert_session(participant_id: str, session: dict[str, Any]) -> bool:
    """Upsert one session row. Returns False if the row was unusable."""
    pool = get_pool()
    date_raw = session.get("date")
    if isinstance(date_raw, date) and not isinstance(date_raw, datetime):
        session_date = date_raw
    elif isinstance(date_raw, str):
        session_date = date.fromisoformat(date_raw[:10])
    else:
        raise ValueError(f"session missing/invalid date: {date_raw!r}")
    start_time = parse_ts(session.get("startTime"))
    if start_time is None:
        # start_time is part of the primary key; nothing sane to store.
        logger.warning(
            "skip session without startTime participant=%s date=%s",
            participant_id,
            session_date,
        )
        return False
    await pool.execute(
        """
        INSERT INTO sessions (
          participant_id, device_id, session_date, start_time, end_time,
          sample_count, raw, synced_at
        ) VALUES ($1, $2, $3::date, $4, $5, $6, $7::jsonb, now())
        ON CONFLICT (participant_id, device_id, session_date, start_time) DO UPDATE SET
          end_time = EXCLUDED.end_time,
          sample_count = EXCLUDED.sample_count,
          raw = EXCLUDED.raw,
          synced_at = now()
        """,
        participant_id,
        session.get("deviceId") or "",
        session_date,
        start_time,
        parse_ts(session.get("endTime")),
        session.get("sampleCount"),
        json.dumps(session),
    )
    return True


# One round trip per batch, and RETURNING lets us count rows that were actually
# inserted rather than merely attempted — the difference matters, because the
# unsettled tail is re-fetched every cycle and would otherwise report as new.
# Waveforms travel as jsonb because unnest() flattens a 2-D float array.
_INSERT_READINGS_SQL = """
INSERT INTO awear_tp10_256hz_readings (participant_id, device_id, ts, waveform)
SELECT $1,
       r.device_id,
       r.ts,
       ARRAY(
         SELECT s::double precision
         FROM jsonb_array_elements_text(r.waveform) AS s
       )
FROM unnest($2::text[], $3::timestamptz[], $4::jsonb[])
     AS r(device_id, ts, waveform)
ON CONFLICT (participant_id, device_id, ts) DO NOTHING
RETURNING 1
"""


async def insert_readings(
    participant_id: str,
    rows: Sequence[dict[str, Any]],
    *,
    default_device_id: str | None = None,
    batch_size: int = 500,
) -> tuple[int, int]:
    """Insert raw data records.

    Returns (inserted, skipped) where `inserted` counts rows new to the table —
    conflicts are not counted, so a re-scan of already-stored data reports 0.
    """
    if not rows:
        return 0, 0
    pool = get_pool()
    device_ids: list[str] = []
    timestamps: list[datetime] = []
    waveforms: list[str] = []
    skipped = 0
    for row in rows:
        ts = parse_ts(row.get("timestamp"))
        if ts is None:
            logger.warning("skip row without timestamp participant=%s", participant_id)
            skipped += 1
            continue
        waveform = row.get("waveform")
        if not isinstance(waveform, list):
            logger.warning("skip row without waveform list ts=%s", ts)
            skipped += 1
            continue
        # Coerce to floats for double precision[]
        try:
            samples = [float(x) for x in waveform]
        except (TypeError, ValueError) as exc:
            logger.warning("skip bad waveform ts=%s err=%s", ts, exc)
            skipped += 1
            continue
        # device_id is part of the primary key. Storing a blank sentinel would
        # let the same reading land twice under two different keys.
        device_id = row.get("device_id") or default_device_id or ""
        if not str(device_id).strip():
            logger.warning(
                "skip row without device_id participant=%s ts=%s", participant_id, ts
            )
            skipped += 1
            continue
        device_ids.append(str(device_id).strip())
        timestamps.append(ts)
        waveforms.append(json.dumps(samples))

    inserted = 0
    for lo in range(0, len(timestamps), batch_size):
        hi = lo + batch_size
        returned = await pool.fetch(
            _INSERT_READINGS_SQL,
            participant_id,
            device_ids[lo:hi],
            timestamps[lo:hi],
            waveforms[lo:hi],
        )
        inserted += len(returned)
    return inserted, skipped


async def ensure_coverage_row(participant_id: str) -> None:
    pool = get_pool()
    await pool.execute(
        """
        INSERT INTO sync_coverage (participant_id)
        VALUES ($1)
        ON CONFLICT DO NOTHING
        """,
        participant_id,
    )


async def remaining_ranges(
    participant_id: str,
    start: datetime,
    end: datetime,
) -> list[tuple[datetime, datetime]]:
    """Half-open gaps inside [start, end) not yet in covered multirange."""
    if end <= start:
        return []
    pool = get_pool()
    rows = await pool.fetch(
        """
        SELECT lower(r) AS lo, upper(r) AS hi
        FROM unnest(
          tstzmultirange(tstzrange($2::timestamptz, $3::timestamptz, '[)'))
          - COALESCE(
              (SELECT covered FROM sync_coverage WHERE participant_id = $1),
              '{}'::tstzmultirange
            )
        ) AS r
        ORDER BY lo
        """,
        participant_id,
        start,
        end,
    )
    out: list[tuple[datetime, datetime]] = []
    for r in rows:
        lo, hi = r["lo"], r["hi"]
        if lo is None or hi is None:
            continue
        out.append((lo, hi))
    return out


async def mark_covered(
    participant_id: str,
    start: datetime,
    end: datetime,
) -> None:
    """Union [start, end) into covered.

    Only ever called for windows that are old enough to be settled — see
    `settle_seconds`. Marking a window that the wearable has not uploaded yet
    permanently hides that data from future cycles.
    """
    if end <= start:
        return
    pool = get_pool()
    await ensure_coverage_row(participant_id)
    await pool.execute(
        """
        UPDATE sync_coverage
        SET covered = covered + tstzmultirange(tstzrange($2::timestamptz, $3::timestamptz, '[)')),
            updated_at = now()
        WHERE participant_id = $1
        """,
        participant_id,
        start,
        end,
    )


async def sessions_overlapping(
    participant_id: str,
    start: datetime,
    end: datetime,
) -> list[dict[str, Any]]:
    """Cached sessions that intersect [start, end).

    A session with a NULL end_time is still recording; treat it as open-ended.
    """
    pool = get_pool()
    rows = await pool.fetch(
        """
        SELECT device_id, start_time, COALESCE(end_time, now()) AS end_time, sample_count
        FROM sessions
        WHERE participant_id = $1
          AND start_time < $3
          AND COALESCE(end_time, now()) >= $2
        ORDER BY start_time
        """,
        participant_id,
        start,
        end,
    )
    return [dict(r) for r in rows]


async def count_readings(
    participant_id: str,
    start: datetime,
    end: datetime,
    *,
    device_id: str | None = None,
) -> int:
    pool = get_pool()
    row = await pool.fetchrow(
        """
        SELECT count(*) AS n
        FROM awear_tp10_256hz_readings
        WHERE participant_id = $1
          AND ts >= $2
          AND ts < $3
          AND ($4::text IS NULL OR device_id = $4)
        """,
        participant_id,
        start,
        end,
        device_id,
    )
    return int(row["n"]) if row else 0


async def reading_totals(participant_id: str) -> tuple[int, datetime | None]:
    """(row count, newest ts) — for reconciling against the API's own stats."""
    pool = get_pool()
    row = await pool.fetchrow(
        """
        SELECT count(*) AS n, max(ts) AS last_ts
        FROM awear_tp10_256hz_readings
        WHERE participant_id = $1
        """,
        participant_id,
    )
    if row is None:
        return 0, None
    return int(row["n"]), row["last_ts"]


async def start_sync_run() -> int:
    pool = get_pool()
    row = await pool.fetchrow(
        """
        INSERT INTO sync_runs (status, detail)
        VALUES ('running', '{}'::jsonb)
        RETURNING id
        """
    )
    assert row is not None
    return int(row["id"])


async def finish_sync_run(
    run_id: int,
    status: str,
    detail: dict[str, Any] | None = None,
) -> None:
    pool = get_pool()
    await pool.execute(
        """
        UPDATE sync_runs
        SET finished_at = now(), status = $2, detail = $3::jsonb
        WHERE id = $1
        """,
        run_id,
        status,
        json.dumps(detail or {}),
    )


def parse_ts(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    # fromisoformat handles "2026-03-01T09:15:32.000+01:00" and "...Z" after fix
    s = value.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        logger.warning("unparseable timestamp: %r", value)
        return None
