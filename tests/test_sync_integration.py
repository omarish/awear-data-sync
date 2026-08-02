"""End-to-end against a real Postgres.

Skipped unless TEST_DATABASE_URL points at a throwaway PG14+ database
(tstzmultirange). For example:

    docker run -d --rm --name awear-pgtest -e POSTGRES_PASSWORD=test \\
      -e POSTGRES_DB=awear -p 55432:5432 postgres:16
    TEST_DATABASE_URL=postgresql://postgres:test@localhost:55432/awear pytest
"""

import os
from datetime import UTC, datetime, timedelta

import pytest

TEST_DSN = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not TEST_DSN, reason="TEST_DATABASE_URL not set")

if TEST_DSN:
    os.environ.setdefault("DATABASE_URL", TEST_DSN)
    os.environ.setdefault("AWEAR_API_KEY", "awr_sk_test")

from awear_sync import db, sync  # noqa: E402
from awear_sync.config import Settings  # noqa: E402
from awear_sync.migrate import apply_migrations  # noqa: E402

PID = "P-TEST01"
DEV = "AWEAR-DEV1"
START = datetime(2026, 8, 1, 12, 0, 0, tzinfo=UTC)
CYCLE = timedelta(minutes=5)
RECORDED_FOR = timedelta(hours=3)


@pytest.fixture
async def pool():
    await apply_migrations(TEST_DSN)
    await db.connect_pool(TEST_DSN)
    for table in ("awear_tp10_256hz_readings", "sessions", "sync_coverage", "member_stats"):
        await db.get_pool().execute(f"DELETE FROM {table} WHERE participant_id = $1", PID)
    yield db.get_pool()
    await db.close_pool()


class LaggingAPI:
    """A wearable that uploads in batches: records appear `lag` after recording."""

    def __init__(self, clock, *, lag):
        self.clock = clock
        self.lag = lag
        self.scanned = timedelta(0)

    def _visible(self):
        horizon = min(self.clock["t"] - self.lag, START + RECORDED_FOR)
        return [START + timedelta(seconds=i)
                for i in range(max(0, int((horizon - START).total_seconds())))]

    async def get_stats(self, pid, **kw):
        vis = self._visible()
        if not vis:
            return {"totalSamples": 0, "firstRecord": None, "lastRecord": None}
        return {"totalSamples": len(vis), "totalHours": len(vis) / 3600,
                "firstRecord": vis[0].isoformat(), "lastRecord": vis[-1].isoformat(),
                "devices": [{"deviceId": DEV}]}

    async def list_sessions(self, pid, *, offset=0, **kw):
        vis = self._visible()
        if not vis or offset:
            return {"sessions": []}
        return {"sessions": [{"date": vis[0].date().isoformat(), "deviceId": DEV,
                              "sampleCount": len(vis),
                              "startTime": vis[0].isoformat(),
                              "endTime": vis[-1].isoformat()}]}

    async def get_data(self, pid, *, start, end, limit, offset, **kw):
        s = datetime.fromisoformat(start.replace("Z", "+00:00"))
        e = datetime.fromisoformat(end.replace("Z", "+00:00"))
        self.scanned += e - s
        window = [t for t in self._visible() if s <= t < e]
        page = window[offset:offset + limit]
        return {"data": [{"timestamp": t.isoformat(), "device_id": DEV,
                          "waveform": [0.0] * 256} for t in page],
                "pagination": {"total": len(window), "hasMore": offset + len(page) < len(window)}}


async def drive(monkeypatch, *, lag, settle_seconds, cycles=60):
    clock = {"t": START}
    monkeypatch.setattr(sync, "_now", lambda: clock["t"])
    settings = Settings(database_url="x", awear_api_key="y",
                        settle_seconds=settle_seconds, chunk_hours=1.0)
    api = LaggingAPI(clock, lag=lag)
    member = {"participantId": PID, "deviceId": DEV}
    for _ in range(cycles):
        await sync.sync_participant(api, settings, member)
        clock["t"] += CYCLE
    stored, _ = await db.reading_totals(PID)
    return stored, api


@pytest.mark.asyncio
async def test_batch_uploaded_data_is_eventually_captured(pool, monkeypatch):
    """The reported bug: recent readings were missing from the database.

    With a settle window wider than the upload lag, nothing is lost.
    """
    stored, _ = await drive(monkeypatch, lag=timedelta(minutes=40), settle_seconds=21600.0)
    assert stored == int(RECORDED_FOR.total_seconds())


@pytest.mark.asyncio
async def test_no_settle_window_loses_almost_everything(pool, monkeypatch):
    """Regression guard for the original behaviour.

    settle_seconds=0 marks coverage right up to wall-clock now, so every window
    is recorded as synced while the wearable has not uploaded it yet.
    """
    stored, _ = await drive(monkeypatch, lag=timedelta(minutes=40), settle_seconds=0.0)
    assert stored < 0.05 * RECORDED_FOR.total_seconds()


@pytest.mark.asyncio
async def test_settled_history_is_not_rescanned(pool, monkeypatch):
    """Re-scanning is metered in GB, so coverage must actually stop the bleeding."""
    _, api = await drive(monkeypatch, lag=timedelta(minutes=40), settle_seconds=3600.0)
    # Bounded by the settle window, not by the length of history.
    assert api.scanned < 15 * RECORDED_FOR


@pytest.mark.asyncio
async def test_coverage_survives_a_device_swap(pool, monkeypatch):
    """Coverage is per participant: /data is not filtered by device.

    Keying it on the bound device meant a swap orphaned all coverage and forced
    a full-history re-scan.
    """
    await db.mark_covered(PID, START, START + timedelta(hours=2))
    monkeypatch.setattr(sync, "_now", lambda: START + timedelta(hours=3))
    gaps = await db.remaining_ranges(PID, START, START + timedelta(hours=2))
    assert gaps == []
