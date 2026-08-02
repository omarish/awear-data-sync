"""Pagination and coverage rules in fetch_data_window (no database needed)."""

from datetime import UTC, datetime, timedelta

import pytest

from awear_sync import db, sync
from awear_sync.config import Settings

T0 = datetime(2026, 8, 1, 12, 0, 0, tzinfo=UTC)


class FakeAPI:
    """Serves `total` records, optionally capping pages below the asked limit."""

    def __init__(self, total, *, page_cap=None, omit_pagination=False):
        self.total = total
        self.page_cap = page_cap
        self.omit_pagination = omit_pagination
        self.offsets = []

    async def get_data(self, pid, *, start, end, limit, offset, **kw):
        self.offsets.append(offset)
        size = min(limit, self.page_cap or limit)
        rows = [
            {"timestamp": (T0 + timedelta(seconds=i)).isoformat(),
             "device_id": "AWR-1",
             "waveform": [0.0] * 256}
            for i in range(offset, min(offset + size, self.total))
        ]
        payload = {"data": rows}
        if not self.omit_pagination:
            payload["pagination"] = {
                "total": self.total,
                "limit": size,
                "offset": offset,
                "hasMore": offset + len(rows) < self.total,
            }
        return payload


@pytest.fixture
def collected(monkeypatch):
    """Capture inserts and coverage instead of touching Postgres."""
    state = {"rows": [], "covered": []}

    async def fake_insert(pid, rows, *, default_device_id=None, batch_size=500):
        state["rows"].extend(rows)
        return len(rows), 0

    async def fake_mark(pid, start, end):
        state["covered"].append((start, end))

    monkeypatch.setattr(db, "insert_readings", fake_insert)
    monkeypatch.setattr(db, "mark_covered", fake_mark)
    return state


def settings(**kw):
    return Settings(database_url="x", awear_api_key="y", **kw)


@pytest.mark.asyncio
async def test_paginates_through_every_record(collected):
    api = FakeAPI(total=12_000)
    got, _ = await sync.fetch_data_window(
        api, settings(page_limit=5000), "P-1", T0, T0 + timedelta(hours=1),
        device_id="AWR-1", mark_covered=True)
    assert got == 12_000
    assert len(collected["rows"]) == 12_000
    assert api.offsets == [0, 5000, 10_000]


@pytest.mark.asyncio
async def test_server_capped_page_does_not_skip_records(collected):
    """Advancing the offset by the *requested* limit silently drops the rest.

    A server free to return fewer rows than asked would leave holes that are
    then marked covered forever.
    """
    api = FakeAPI(total=1000, page_cap=137)
    got, _ = await sync.fetch_data_window(
        api, settings(page_limit=5000), "P-1", T0, T0 + timedelta(hours=1),
        device_id="AWR-1", mark_covered=True)
    assert got == 1000
    timestamps = {r["timestamp"] for r in collected["rows"]}
    assert len(timestamps) == 1000  # no gaps, no repeats
    assert api.offsets == [0, 137, 274, 411, 548, 685, 822, 959]


@pytest.mark.asyncio
async def test_terminates_without_pagination_block(collected):
    api = FakeAPI(total=300, omit_pagination=True)
    got, _ = await sync.fetch_data_window(
        api, settings(page_limit=5000), "P-1", T0, T0 + timedelta(hours=1),
        device_id="AWR-1", mark_covered=True)
    assert got == 300


@pytest.mark.asyncio
async def test_runaway_pagination_raises_instead_of_looping(collected):
    class NeverEnds:
        async def get_data(self, pid, *, start, end, limit, offset, **kw):
            return {"data": [{"timestamp": T0.isoformat(), "device_id": "A",
                              "waveform": [0.0]}] * limit,
                    "pagination": {"hasMore": True}}

    with pytest.raises(RuntimeError, match="pagination did not terminate"):
        await sync.fetch_data_window(
            NeverEnds(), settings(page_limit=10, max_pages_per_window=5),
            "P-1", T0, T0 + timedelta(hours=1), device_id="A", mark_covered=True)


@pytest.mark.asyncio
async def test_settled_window_is_marked_covered(collected):
    await sync.fetch_data_window(
        FakeAPI(total=10), settings(), "P-1", T0, T0 + timedelta(hours=1),
        device_id="AWR-1", mark_covered=True)
    assert collected["covered"] == [(T0, T0 + timedelta(hours=1))]


@pytest.mark.asyncio
async def test_unsettled_window_is_never_marked_covered(collected):
    """The core fix: an empty recent window must stay re-fetchable.

    The wearable uploads in batches, so zero records now does not mean zero
    records ever.
    """
    await sync.fetch_data_window(
        FakeAPI(total=0), settings(), "P-1", T0, T0 + timedelta(hours=1),
        device_id="AWR-1", mark_covered=False)
    assert collected["covered"] == []


@pytest.mark.asyncio
async def test_failed_window_is_not_marked_covered(collected):
    class Boom:
        async def get_data(self, *a, **kw):
            raise RuntimeError("API down")

    with pytest.raises(RuntimeError):
        await sync.fetch_data_window(
            Boom(), settings(), "P-1", T0, T0 + timedelta(hours=1),
            device_id="AWR-1", mark_covered=True)
    assert collected["covered"] == []


@pytest.mark.asyncio
async def test_strict_waveform_len_aborts_before_covering(collected):
    class Ragged:
        async def get_data(self, *a, **kw):
            return {"data": [{"timestamp": T0.isoformat(), "device_id": "A",
                              "waveform": [0.0] * 128}]}

    with pytest.raises(RuntimeError, match="unexpected waveform length"):
        await sync.fetch_data_window(
            Ragged(), settings(strict_waveform_len=True), "P-1", T0,
            T0 + timedelta(hours=1), device_id="A", mark_covered=True)
    assert collected["covered"] == []
