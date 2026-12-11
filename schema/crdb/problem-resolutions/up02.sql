SET LOCAL disallow_full_table_scans = off;

-- Problems resolved before this migration have no recorded reason for their
-- resolution, but the `resolution_iff_resolved` constraint added in the next
-- step requires every resolved revision to have one.
UPDATE omicron.public.problem_revision
    SET resolution = 'This problem was resolved before the system began '
        || 'recording resolution reasons.'
    WHERE time_resolved IS NOT NULL AND resolution IS NULL;
