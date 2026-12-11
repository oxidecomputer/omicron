ALTER TABLE omicron.public.problem_revision
    ADD COLUMN IF NOT EXISTS resolution STRING;
