-- Coverage is per participant, and all prior coverage is discarded.
--
-- Two reasons:
--
-- 1. GET /members/:id/data is per participant and returns rows from *every*
--    subscribed device in the window — it is not filtered by device. Keying
--    coverage on a single device_id (migration 002) meant that swapping the
--    bound device orphaned all existing coverage and forced a full-history
--    re-scan, which is metered in GB.
--
-- 2. Every range recorded before this migration is untrustworthy. The syncer
--    marked windows covered right up to wall-clock now, but the wearable
--    uploads in batches — so windows that were still empty at query time were
--    permanently recorded as synced and never re-fetched. There is no way to
--    tell good ranges from bad ones after the fact, so we drop all of them and
--    let the syncer re-derive coverage.
--
-- Re-fetching is safe and idempotent (readings use ON CONFLICT DO NOTHING);
-- it costs one re-scan of history against the monthly GB quota.

DROP TABLE IF EXISTS sync_coverage;

CREATE TABLE sync_coverage (
  participant_id  TEXT PRIMARY KEY,
  covered         TSTZMULTIRANGE NOT NULL DEFAULT '{}',
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Sessions that are still recording have no endTime yet. We use them to plan
-- the unsettled tail, so store them rather than dropping the whole page.
ALTER TABLE sessions ALTER COLUMN end_time DROP NOT NULL;

-- Tail planning counts stored rows per (participant, device, ts range).
CREATE INDEX IF NOT EXISTS awear_tp10_256hz_readings_device_ts_idx
  ON awear_tp10_256hz_readings (participant_id, device_id, ts);
