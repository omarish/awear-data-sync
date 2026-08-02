"""Window arithmetic: the part that decides what we ask the API for."""

from datetime import UTC, datetime, timedelta

from awear_sync.sync import (
    _floor_ms,
    _iso,
    _merge_windows,
    _split_chunk,
    resolve_device_id,
)

T0 = datetime(2026, 8, 1, 12, 0, 0, tzinfo=UTC)


def test_floor_ms_truncates_to_milliseconds():
    assert _floor_ms(T0.replace(microsecond=551998)).microsecond == 551000
    assert _floor_ms(T0.replace(microsecond=999)).microsecond == 0


def test_floor_ms_normalizes_tz():
    naive = datetime(2026, 8, 1, 12, 0, 0)
    assert _floor_ms(naive) == T0
    assert _floor_ms(naive).tzinfo is UTC


def test_iso_matches_floored_instant():
    """The serialized window and the recorded window must be the same instant.

    Otherwise the sub-millisecond remainder is marked covered without ever
    having been requested, leaving a permanent hole at every chunk boundary.
    """
    dt = T0.replace(microsecond=551998)
    assert _iso(dt) == "2026-08-01T12:00:00.551Z"
    assert _iso(_floor_ms(dt)) == _iso(dt)


def test_split_chunk_boundaries_are_contiguous_and_floored():
    chunks = _split_chunk(T0.replace(microsecond=551998), T0 + timedelta(hours=3), 1.0)
    assert chunks[0][0] == T0.replace(microsecond=551000)
    assert chunks[-1][1] == T0 + timedelta(hours=3)
    assert len(chunks) == 3
    for (_, prev_end), (next_start, _) in zip(chunks, chunks[1:], strict=False):
        assert prev_end == next_start  # no gap between chunks
    for start, end in chunks:
        assert start.microsecond % 1000 == 0
        assert end.microsecond % 1000 == 0


def test_split_chunk_rejects_empty_and_inverted():
    assert _split_chunk(T0, T0, 1.0) == []
    assert _split_chunk(T0 + timedelta(hours=1), T0, 1.0) == []


def test_split_chunk_sub_millisecond_window_does_not_loop():
    assert _split_chunk(T0, T0 + timedelta(microseconds=500), 1.0) == []


def test_merge_windows_coalesces_touching_and_overlapping():
    hour = timedelta(hours=1)
    merged = _merge_windows([
        (T0 + 2 * hour, T0 + 3 * hour),   # out of order
        (T0, T0 + hour),
        (T0 + hour, T0 + 90 * timedelta(minutes=1)),  # touches the previous
        (T0 + 2 * hour, T0 + 4 * hour),   # overlaps
    ])
    assert merged == [(T0, T0 + 90 * timedelta(minutes=1)), (T0 + 2 * hour, T0 + 4 * hour)]


def test_merge_windows_keeps_a_real_gap_separate():
    hour = timedelta(hours=1)
    merged = _merge_windows([(T0, T0 + hour), (T0 + 10 * hour, T0 + 11 * hour)])
    assert merged == [(T0, T0 + hour), (T0 + 10 * hour, T0 + 11 * hour)]


def test_merge_windows_drops_empty():
    assert _merge_windows([(T0, T0)]) == []


def test_resolve_device_id_prefers_member():
    assert resolve_device_id({"deviceId": " AWR-1 "}, {}) == "AWR-1"


def test_resolve_device_id_falls_back_to_stats():
    assert resolve_device_id({}, {"devices": [{"deviceId": "AWR-2"}]}) == "AWR-2"
    assert resolve_device_id({}, {"devices": ["AWR-3"]}) == "AWR-3"


def test_resolve_device_id_none_when_blank():
    assert resolve_device_id({"deviceId": "  "}, {"devices": [{"deviceId": ""}]}) is None
