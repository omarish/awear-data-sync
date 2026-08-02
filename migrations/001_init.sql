-- awear-data-sync v1 schema
-- Raw-faithful pipe from researchawear.com API → Postgres.

-- Participants (from GET /members). De-identified P-… ids.
CREATE TABLE IF NOT EXISTS members (
  participant_id  TEXT PRIMARY KEY,
  status          TEXT,
  joined_at       TIMESTAMPTZ,
  access_state    TEXT,
  device_id       TEXT,
  has_slot        BOOLEAN,
  raw             JSONB NOT NULL,
  synced_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Optional cache of GET /members/:id/sessions (planning + debugging).
CREATE TABLE IF NOT EXISTS sessions (
  participant_id  TEXT NOT NULL,
  device_id       TEXT NOT NULL,
  session_date    DATE NOT NULL,
  start_time      TIMESTAMPTZ NOT NULL,
  end_time        TIMESTAMPTZ NOT NULL,
  sample_count    BIGINT,
  raw             JSONB NOT NULL,
  synced_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (participant_id, device_id, session_date, start_time)
);

-- Latest stats snapshot per participant (from GET /members/:id/stats).
CREATE TABLE IF NOT EXISTS member_stats (
  participant_id  TEXT PRIMARY KEY,
  total_samples   BIGINT,
  total_hours     DOUBLE PRECISION,
  first_record    TIMESTAMPTZ,
  last_record     TIMESTAMPTZ,
  raw             JSONB NOT NULL,
  synced_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Raw EEG records for the current wire format.
-- API channel: RIGHT_TEMP (10–20 site TP10 — right temporal).
-- Packing: 256 samples @ 256 Hz per record (~1 s).
-- timestamp semantics (first vs last sample) are NOT documented by AWEAR;
-- stored exactly as returned. If channel, rate, or layout changes, add a new
-- table (e.g. awear_tp9_256hz_readings) rather than overloading this one.
CREATE TABLE IF NOT EXISTS awear_tp10_256hz_readings (
  participant_id  TEXT NOT NULL,
  device_id       TEXT NOT NULL,
  ts              TIMESTAMPTZ NOT NULL,
  waveform        DOUBLE PRECISION[] NOT NULL,
  sample_count    INT GENERATED ALWAYS AS (cardinality(waveform)) STORED,
  ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (participant_id, device_id, ts)
);

CREATE INDEX IF NOT EXISTS awear_tp10_256hz_readings_participant_ts_idx
  ON awear_tp10_256hz_readings (participant_id, ts);

CREATE INDEX IF NOT EXISTS awear_tp10_256hz_readings_unexpected_len_idx
  ON awear_tp10_256hz_readings (participant_id, ts)
  WHERE sample_count IS DISTINCT FROM 256;

-- Time ranges we have successfully fetched from the API (half-open [)).
-- Keyed by participant + device (real device_id, never blank).
CREATE TABLE IF NOT EXISTS sync_coverage (
  participant_id  TEXT NOT NULL,
  device_id       TEXT NOT NULL,
  covered         TSTZMULTIRANGE NOT NULL DEFAULT '{}',
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (participant_id, device_id),
  CONSTRAINT sync_coverage_device_id_nonempty CHECK (device_id <> '')
);

-- Operational log of sync cycles.
CREATE TABLE IF NOT EXISTS sync_runs (
  id              BIGSERIAL PRIMARY KEY,
  started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at     TIMESTAMPTZ,
  status          TEXT NOT NULL,  -- running | ok | error
  detail          JSONB
);
