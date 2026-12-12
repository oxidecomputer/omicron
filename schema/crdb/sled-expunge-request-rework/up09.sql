CREATE UNIQUE INDEX IF NOT EXISTS lookup_unfinished_sled_expunge_request_by_sled
    ON omicron.public.sled_expunge_request (sled_id)
    WHERE state != 'done'
        AND state != 'aborted'
        AND state != 'invariant_violation';
