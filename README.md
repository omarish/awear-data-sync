# awear-data-sync

Long-running syncer that copies raw EEG research data from the
[AWEAR Research API](https://researchawear.com) into Postgres.

**Scope:** get the data, as close to the wire format as practical. No analysis.

## What it stores

| Table | Source | Notes |
|---|---|---|
| `members` | `GET /members` | De-identified `P-…` ids + raw JSON |
| `member_stats` | `GET /members/:id/stats` | Bounds for backfill (`firstRecord` / `lastRecord`) |
| `sessions` | `GET /members/:id/sessions` | Optional cache for planning |
| **`awear_tp10_256hz_readings`** | `GET /members/:id/data` | One row per API record: `ts`, `device_id`, `waveform double precision[]` |
| `sync_coverage` | local | `tstzmultirange` of successfully fetched windows (half-open `[)`), keyed by `participant_id` |
| `sync_runs` | local | Cycle log |

Today’s wire format is API channel **RIGHT_TEMP** (10–20 site **TP10**),
**256 samples @ 256 Hz** per record (~1 s). The table name encodes channel +
rate. If AWEAR changes either, add a new table rather than mixing rows.

**Timestamp semantics** (first vs last sample of the waveform) are **not
documented** by AWEAR. We store `timestamp` exactly as returned.

## Architecture

1. List members → upsert
2. Per participant: stats + sessions
3. Target window: `firstRecord` → now, split at the **settle line**
   (`now - SETTLE_SECONDS`)
4. **Settled region** (older than the settle line): gaps via `target - covered`
   multirange difference → fetch in ~1h chunks → union into `sync_coverage`
5. **Unsettled tail** (the trailing `SETTLE_SECONDS`): replanned from scratch
   every cycle, **never** marked covered
6. Reconcile: compare stored rows against `stats.totalSamples`
7. Sleep (`SYNC_INTERVAL_SECONDS`, default 300s) and repeat

Idempotent: `ON CONFLICT DO NOTHING` on readings; coverage is only marked after
a full chunk succeeds.

### Why the settle line exists

The wearable uploads in **batches**, so the API has no data for the last several
minutes (or hours) of wall clock. Marking those windows covered — which is what
the syncer originally did, right up to `now` — permanently hid that data from
every later cycle. Under a 40-minute upload lag this loses **~97%** of all
readings, and the logs look healthy the whole time (`records=0`, no errors).

So: **`SETTLE_SECONDS` must be larger than the device's real upload lag.** If it
is not, the shortfall shows up in the `reconcile` log line every cycle.

### Why the tail is not just re-scanned wholesale

Re-scanning is metered in GB. Naively re-reading the whole tail every cycle
multiplies scan volume by `SETTLE_SECONDS / SYNC_INTERVAL_SECONDS` — 72× at the
defaults. Instead the tail is planned from the cached `sessions` rows:
`sampleCount` is a record count (one record ≈ 1s, `totalSamples / 3600 ==
totalHours`), so a session whose stored rows already match is complete and costs
nothing. Only `MIN_TAIL_SCAN_SECONDS` of the freshest data is scanned
unconditionally, since brand-new uploads may not have a session row yet.

### Known limitation

Data that lands **after** its window has settled is not picked up automatically —
that is the one case this design cannot self-heal. It is reported by the
`reconcile` warning (`db_rows` short of `api_records`). To force a re-scan:

```sql
-- re-check the last 7 days for one participant
UPDATE sync_coverage
SET covered = covered - tstzmultirange(tstzrange(now() - interval '7 days', 'infinity'))
WHERE participant_id = 'P-XXXXXX';

-- or start over completely (safe; readings dedupe on conflict)
DELETE FROM sync_coverage WHERE participant_id = 'P-XXXXXX';
```

## Requirements

- Python 3.12+
- Postgres 14+ (the coverage tracking uses `tstzmultirange`)
- An AWEAR research API key (`awr_sk_…`)

## Deploy

The syncer is a single long-running process with no local state — everything it
needs comes from the environment (see [Config](#config-env)), and schema
migrations are applied automatically at startup.

```bash
docker build -t awear-data-sync .
docker run --rm \
  -e DATABASE_URL=postgresql://user:pass@host:5432/awear \
  -e AWEAR_API_KEY=awr_sk_... \
  awear-data-sync
```

Run **one instance only** — see [Notes](#notes).

## Local run

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e .
cp .env.example .env   # fill DATABASE_URL + AWEAR_API_KEY
ONCE=true awear-sync   # one cycle then exit
```

## Config (env)

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | Postgres DSN |
| `AWEAR_API_KEY` | required | `awr_sk_…` |
| `AWEAR_BASE_URL` | `https://researchawear.com/api/v1` | |
| `SYNC_INTERVAL_SECONDS` | `300` | Sleep between cycles |
| `ONCE` | `false` | Exit after one cycle |
| `RAW_DATA_RPM` | `50` | Client-side cap (API limit 60/min) |
| `CHUNK_HOURS` | `1` | Max query window width |
| `PAGE_LIMIT` | `5000` | Pagination page size |
| `SETTLE_SECONDS` | `21600` (6h) | Trailing window never marked covered. **Must exceed the device's upload lag.** |
| `MIN_TAIL_SCAN_SECONDS` | `900` (15m) | Freshest slice always re-scanned |
| `MAX_RETRIES` | `8` | Per request, across 429 / 5xx / transport errors |
| `MAX_PAGES_PER_WINDOW` | `500` | Runaway-pagination backstop |
| `INSERT_BATCH_SIZE` | `500` | Readings per INSERT round trip |
| `STRICT_WAVEFORM_LEN` | `false` | Fail if `len(waveform) != 256` |

## Tests

```bash
uv venv --python 3.12 && uv pip install -e ".[dev]"
pytest                              # unit tests only

# integration tests need a throwaway PG14+ (tstzmultirange)
docker run -d --rm --name awear-pgtest -e POSTGRES_PASSWORD=test \
  -e POSTGRES_DB=awear -p 55432:5432 postgres:16
TEST_DATABASE_URL=postgresql://postgres:test@localhost:55432/awear pytest
```

## Notes

- **Run a single instance.** Concurrent syncers would race on coverage
  bookkeeping; there is no chunk claiming.
- **Quota:** AWEAR meters GB scanned. Settled history is scanned exactly once;
  the unsettled tail is re-planned per cycle but skips sessions that are already
  complete.
- Rate limits: honor `Retry-After` on 429; stay under 60 raw_data req/min.
  `QUOTA_EXCEEDED` (also a 429) is *not* retried — it is the monthly GB cap, not
  request pacing.
- `STRICT_WAVEFORM_LEN=true` leaves the offending window uncovered, so it is
  retried every cycle until the data or the flag changes. That is deliberate,
  but it means the syncer will not make progress past a poisoned chunk.
