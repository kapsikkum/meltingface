-- Job ownership and per-mirror serialisation.
--
-- `lease_owner` is the fencing token of the worker that holds the lease: every
-- heartbeat, completion and failure checks it, so a worker whose lease expired
-- (and whose job was reclaimed) can no longer overwrite the new owner's row.
--
-- The unique partial index keeps one active job per mirror even when several
-- processes share the database. Older duplicates are parked (lowest id wins: it
-- is the one a worker is most likely to hold); they are marked failed so their
-- history is not lost.
ALTER TABLE jobs ADD COLUMN lease_owner TEXT;

UPDATE jobs
SET state = 'failed',
    finished_at = CAST(strftime('%s', 'now') AS INTEGER),
    error = COALESCE(error, 'superseded duplicate for the same mirror')
WHERE mirror_id IS NOT NULL
  AND state IN ('queued', 'running')
  AND id NOT IN (
      SELECT MIN(id) FROM jobs
      WHERE mirror_id IS NOT NULL AND state IN ('queued', 'running')
      GROUP BY mirror_id
  );

CREATE UNIQUE INDEX jobs_one_active_per_mirror
    ON jobs (mirror_id)
    WHERE mirror_id IS NOT NULL AND state IN ('queued', 'running');
