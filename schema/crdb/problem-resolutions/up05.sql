SET LOCAL disallow_full_table_scans = off;

-- Resolved revision requests in existing sitreps are copied into
-- `problem_revision` by FM rendezvous, so they must be backfilled with the
-- same message as `problem_revision` records were in `up02.sql`.
UPDATE omicron.public.fm_problem_revision_request
    SET resolution = 'This problem was resolved before the system began '
        || 'recording resolution reasons.'
    WHERE time_resolved IS NOT NULL AND resolution IS NULL;
