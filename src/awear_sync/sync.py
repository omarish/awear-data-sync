"""One full sync cycle: members → stats/sessions → gap-fill raw data.

Time is split into two regions per participant:

* **settled** — older than `settle_seconds`. Scanned once, then recorded in the
  `sync_coverage` multirange and never scanned again.
* **unsettled tail** — the trailing `settle_seconds` of wall clock. Never
  recorded as covered, because the wearable uploads in batches: a window that
  returns zero records now may fill in minutes later. It is re-planned every
  cycle from the cached session list, so we only spend quota where the API says
  there are records we do not hold yet.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from awear_sync import db
from awear_sync.client import AwearAPIError, AwearClient
from awear_sync.config import Settings

logger = logging.getLogger("awear_sync.sync")


def _now() -> datetime:
    """Wall clock, as a seam for tests."""
    return datetime.now(UTC)


def _floor_ms(dt: datetime) -> datetime:
    """Truncate to whole milliseconds — the precision the API wire format carries.

    Query windows and coverage bookkeeping must use the *same* instants. The
    serializer emits milliseconds, so a microsecond-precision boundary would be
    recorded as covered while only the truncated prefix was ever requested,
    leaving a permanent sub-millisecond hole at every chunk boundary.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    dt = dt.astimezone(UTC)
    return dt.replace(microsecond=(dt.microsecond // 1000) * 1000)


def _iso(dt: datetime) -> str:
    return _floor_ms(dt).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _split_chunk(
    start: datetime,
    end: datetime,
    max_hours: float,
) -> list[tuple[datetime, datetime]]:
    start = _floor_ms(start)
    end = _floor_ms(end)
    if end <= start:
        return []
    max_delta = timedelta(hours=max_hours)
    out: list[tuple[datetime, datetime]] = []
    cur = start
    while cur < end:
        nxt = _floor_ms(min(cur + max_delta, end))
        if nxt <= cur:
            break
        out.append((cur, nxt))
        cur = nxt
    return out


def _merge_windows(
    windows: list[tuple[datetime, datetime]],
) -> list[tuple[datetime, datetime]]:
    """Sort and coalesce overlapping/adjacent half-open windows."""
    ordered = sorted((s, e) for s, e in windows if e > s)
    out: list[tuple[datetime, datetime]] = []
    for start, end in ordered:
        if out and start <= out[-1][1]:
            if end > out[-1][1]:
                out[-1] = (out[-1][0], end)
            continue
        out.append((start, end))
    return out


async def sync_sessions(
    client: AwearClient,
    participant_id: str,
    *,
    start: datetime | None,
    end: datetime | None,
) -> int:
    """Page through sessions and upsert. Returns count upserted."""
    offset = 0
    limit = 500
    total = 0
    while True:
        payload = await client.list_sessions(
            participant_id,
            start=_iso(start) if start else None,
            end=_iso(end) if end else None,
            limit=limit,
            offset=offset,
        )
        sessions = payload.get("sessions") or []
        for s in sessions:
            if await db.upsert_session(participant_id, s):
                total += 1
        if len(sessions) < limit:
            break
        offset += len(sessions)
    return total


def resolve_device_id(member: dict[str, Any], stats: dict[str, Any]) -> str | None:
    """Pick a fallback device_id for readings whose row omits one."""
    for key in ("deviceId", "device_id"):
        val = member.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    devices = stats.get("devices") or []
    for d in devices:
        if isinstance(d, str) and d.strip():
            return d.strip()
        if isinstance(d, dict):
            for key in ("deviceId", "device_id"):
                val = d.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
    return None


async def fetch_data_window(
    client: AwearClient,
    settings: Settings,
    participant_id: str,
    start: datetime,
    end: datetime,
    *,
    device_id: str | None,
    mark_covered: bool,
) -> tuple[int, int]:
    """
    Pull all pages for [start, end) and insert.
    Returns (records_inserted, unexpected_len_count).
    Marks coverage only after the full window succeeds, and only when the
    window is settled (`mark_covered`).
    """
    offset = 0
    limit = settings.page_limit
    inserted = 0
    bad_len = 0
    pages = 0
    while True:
        payload = await client.get_data(
            participant_id,
            start=_iso(start),
            end=_iso(end),
            limit=limit,
            offset=offset,
        )
        data = payload.get("data") or []
        if settings.strict_waveform_len:
            for row in data:
                w = row.get("waveform")
                if isinstance(w, list) and len(w) != 256:
                    raise RuntimeError(
                        f"unexpected waveform length {len(w)} at {row.get('timestamp')}"
                        " (STRICT_WAVEFORM_LEN is on; this window stays uncovered"
                        " and will be retried every cycle until resolved)"
                    )
        else:
            for row in data:
                w = row.get("waveform")
                if isinstance(w, list) and len(w) != 256:
                    bad_len += 1
                    logger.warning(
                        "unexpected waveform len=%s ts=%s participant=%s",
                        len(w),
                        row.get("timestamp"),
                        participant_id,
                    )

        n, skipped = await db.insert_readings(
            participant_id,
            data,
            default_device_id=device_id,
            batch_size=settings.insert_batch_size,
        )
        inserted += n
        if skipped:
            logger.warning(
                "skipped %s unusable rows participant=%s window=[%s, %s)",
                skipped,
                participant_id,
                start.isoformat(),
                end.isoformat(),
            )

        if not data:
            break
        pagination = payload.get("pagination") or {}
        has_more = bool(pagination.get("hasMore"))
        if not has_more and len(data) < limit:
            break
        # Advance by what we actually received: the server may cap a page below
        # the requested limit, and stepping by `limit` would skip the remainder.
        offset += len(data)
        total = pagination.get("total")
        if isinstance(total, int) and offset >= total:
            break
        pages += 1
        if pages >= settings.max_pages_per_window:
            raise RuntimeError(
                f"pagination did not terminate after {pages} pages "
                f"participant={participant_id} window=[{start.isoformat()}, "
                f"{end.isoformat()}) offset={offset}"
            )

    if mark_covered:
        await db.mark_covered(participant_id, start, end)
    return inserted, bad_len


async def plan_tail_windows(
    settings: Settings,
    participant_id: str,
    start: datetime,
    end: datetime,
) -> list[tuple[datetime, datetime]]:
    """Sub-windows of the unsettled tail worth spending a /data request on.

    The tail is never marked covered, so a naive re-scan of the whole thing
    every cycle would multiply GB scanned by (settle_seconds / interval) — with
    a 6h tail and a 5m interval that is a 72× amplification against the monthly
    quota. Instead, use the cached session rows: `sampleCount` is a record
    count (one record ≈ 1s), so a session whose stored rows already match is
    complete and can be skipped entirely.
    """
    if end <= start:
        return []

    windows: list[tuple[datetime, datetime]] = []

    # The freshest slice always gets scanned: newly uploaded data may not have
    # a session row yet, so there is nothing to compare against.
    fresh_start = max(start, _floor_ms(end - timedelta(seconds=settings.min_tail_scan_seconds)))
    if end > fresh_start:
        windows.append((fresh_start, end))

    sessions = await db.sessions_overlapping(participant_id, start, end)
    for s in sessions:
        s_start = _floor_ms(s["start_time"])
        # endTime is the last record's timestamp; make the window half-open.
        s_end = _floor_ms(s["end_time"]) + timedelta(seconds=1)
        if s_end <= s_start:
            continue
        expected = s["sample_count"]
        if expected is not None:
            # Count over the whole session, not just its tail slice, or a
            # session straddling the settle boundary always looks short.
            stored = await db.count_readings(
                participant_id,
                s_start,
                s_end,
                device_id=s["device_id"] or None,
            )
            if stored >= int(expected):
                continue
        w_start = max(s_start, start)
        w_end = min(s_end, end)
        if w_end > w_start:
            windows.append((w_start, w_end))

    return _merge_windows(windows)


async def sync_participant(
    client: AwearClient,
    settings: Settings,
    member: dict[str, Any],
) -> dict[str, Any]:
    pid = member["participantId"]
    summary: dict[str, Any] = {
        "participant_id": pid,
        "records": 0,
        "unexpected_len": 0,
        "sessions": 0,
        "gaps": 0,
        "tail_windows": 0,
        "error": None,
    }
    try:
        await db.upsert_member(member)
        stats = await client.get_stats(pid)
        await db.upsert_member_stats(pid, stats)

        first = db.parse_ts(stats.get("firstRecord"))
        last = db.parse_ts(stats.get("lastRecord"))
        if first is None or last is None:
            logger.info("participant=%s has no records yet; skip data", pid)
            return summary

        # Only a fallback now: each row carries its own device_id, and coverage
        # is per participant because /data is not filtered by device.
        device_id = resolve_device_id(member, stats)
        summary["device_id"] = device_id
        if not device_id:
            logger.warning(
                "participant=%s has no device_id on member/stats; "
                "relying on per-row device_id",
                pid,
            )

        now = _floor_ms(_now())
        first = _floor_ms(first)
        # end exclusive: go a bit past last/now so in-flight seconds land
        target_end = max(_floor_ms(last) + timedelta(seconds=1), now)
        settle_cutoff = _floor_ms(now - timedelta(seconds=settings.settle_seconds))

        try:
            sessions_n = await sync_sessions(client, pid, start=first, end=target_end)
            summary["sessions"] = sessions_n
        except Exception:
            # Sessions are a cache for planning; do not block raw data ingest.
            logger.exception("sessions sync failed participant=%s; continuing data", pid)
            summary["sessions_error"] = True

        await db.ensure_coverage_row(pid)

        # --- settled region: fetch each gap once, then record it -------------
        settled_end = min(target_end, settle_cutoff)
        gaps = await db.remaining_ranges(pid, first, settled_end)
        summary["gaps"] = len(gaps)

        # --- unsettled tail: replanned every cycle, never recorded -----------
        tail_start = max(first, settled_end)
        tail = await plan_tail_windows(settings, pid, tail_start, target_end)
        summary["tail_windows"] = len(tail)

        logger.info(
            "participant=%s device=%s first=%s end=%s settle=%s gaps=%s tail_windows=%s",
            pid,
            device_id,
            first.isoformat(),
            target_end.isoformat(),
            settle_cutoff.isoformat(),
            len(gaps),
            len(tail),
        )

        plan = [(w, True) for w in gaps] + [(w, False) for w in tail]
        for (w_start, w_end), settled in plan:
            for c_start, c_end in _split_chunk(w_start, w_end, settings.chunk_hours):
                got, bad = await fetch_data_window(
                    client,
                    settings,
                    pid,
                    c_start,
                    c_end,
                    device_id=device_id,
                    mark_covered=settled,
                )
                summary["records"] += got
                summary["unexpected_len"] += bad
                logger.info(
                    "participant=%s device=%s chunk [%s, %s) settled=%s inserted=%s",
                    pid,
                    device_id,
                    c_start.isoformat(),
                    c_end.isoformat(),
                    settled,
                    got,
                )

        await _reconcile(pid, stats, summary)
    except AwearAPIError as exc:
        summary["error"] = str(exc)
        logger.exception("API error participant=%s", pid)
    except Exception as exc:
        summary["error"] = str(exc)
        logger.exception("sync failed participant=%s", pid)
    return summary


async def _reconcile(
    participant_id: str,
    stats: dict[str, Any],
    summary: dict[str, Any],
) -> None:
    """Compare what we hold against what the API says exists.

    `totalSamples` is a record count (totalSamples / 3600 == totalHours), so it
    lines up directly with our row count. A persistent shortfall means data
    landed in a window we had already settled — the one failure mode this
    design cannot self-heal.
    """
    db_rows, db_last = await db.reading_totals(participant_id)
    api_total = stats.get("totalSamples")
    api_last = db.parse_ts(stats.get("lastRecord"))
    summary["db_rows"] = db_rows
    summary["api_records"] = api_total
    logger.info(
        "reconcile participant=%s api_records=%s db_rows=%s api_last=%s db_last=%s",
        participant_id,
        api_total,
        db_rows,
        api_last.isoformat() if api_last else None,
        db_last.isoformat() if db_last else None,
    )
    if isinstance(api_total, int) and db_rows < api_total:
        summary["missing_records"] = api_total - db_rows
        logger.warning(
            "participant=%s is short %s records vs API stats "
            "(unsubscribed devices also show up here); "
            "if this does not shrink, reset sync_coverage for the affected range",
            participant_id,
            api_total - db_rows,
        )


async def run_cycle(client: AwearClient, settings: Settings) -> dict[str, Any]:
    run_id = await db.start_sync_run()
    detail: dict[str, Any] = {"participants": [], "usage": None}
    status = "ok"
    try:
        try:
            detail["usage"] = await client.get_usage()
        except AwearAPIError as exc:
            logger.warning("usage fetch failed: %s", exc)

        members_payload = await client.list_members()
        members = members_payload.get("members") or []
        logger.info("members count=%s", len(members))

        for member in members:
            summary = await sync_participant(client, settings, member)
            detail["participants"].append(summary)
            if summary.get("error"):
                status = "error"

        await db.finish_sync_run(run_id, status, detail)
    except Exception as exc:
        status = "error"
        detail["fatal"] = str(exc)
        logger.exception("cycle failed")
        await db.finish_sync_run(run_id, status, detail)
        raise
    return detail
