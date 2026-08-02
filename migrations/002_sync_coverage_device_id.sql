-- Replace blank-string "all devices" sentinel with real device_id values.
-- Prefer members.device_id, then the latest reading's device_id.

UPDATE sync_coverage sc
SET device_id = COALESCE(
  NULLIF(
    (SELECT m.device_id FROM members m
     WHERE m.participant_id = sc.participant_id
       AND m.device_id IS NOT NULL
       AND m.device_id <> ''),
    ''
  ),
  (
    SELECT r.device_id
    FROM awear_tp10_256hz_readings r
    WHERE r.participant_id = sc.participant_id
      AND r.device_id <> ''
    ORDER BY r.ts DESC
    LIMIT 1
  )
)
WHERE sc.device_id = '';

-- Any row we still cannot resolve: drop so the next cycle re-establishes coverage
-- under a real device_id (re-fetch is safe via ON CONFLICT DO NOTHING).
DELETE FROM sync_coverage WHERE device_id = '';

ALTER TABLE sync_coverage
  ALTER COLUMN device_id DROP DEFAULT;

ALTER TABLE sync_coverage
  DROP CONSTRAINT IF EXISTS sync_coverage_device_id_nonempty;

ALTER TABLE sync_coverage
  ADD CONSTRAINT sync_coverage_device_id_nonempty CHECK (device_id <> '');
