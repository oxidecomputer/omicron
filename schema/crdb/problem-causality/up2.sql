CREATE INDEX IF NOT EXISTS lookup_problem_causes
    ON omicron.public.problem_causality (consequence_id, cause_id);
