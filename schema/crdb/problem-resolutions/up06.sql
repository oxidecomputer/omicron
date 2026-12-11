ALTER TABLE omicron.public.fm_problem_revision_request
    ADD CONSTRAINT IF NOT EXISTS resolution_iff_resolved CHECK (
        (time_resolved IS NOT NULL AND resolution IS NOT NULL) OR
        (time_resolved IS NULL AND resolution IS NULL)
    );
