CREATE TABLE IF NOT EXISTS omicron.public.fm_problem_causality (
    sitrep_id UUID NOT NULL,
    linked_sitrep_id UUID NOT NULL,
    cause_id UUID NOT NULL,
    cause_revision INT8 NOT NULL,
    consequence_id UUID NOT NULL,
    consequence_revision INT8 NOT NULL,
    reason TEXT NOT NULL,

    CONSTRAINT cause_revision_is_non_zero CHECK (cause_revision > 0),
    CONSTRAINT consequence_revision_is_non_zero CHECK (
        consequence_revision > 0
    ),
    CONSTRAINT reason_is_non_empty CHECK (reason <> ''),
    CONSTRAINT problems_cant_cause_themselves CHECK (
        cause_id <> consequence_id
    ),

    PRIMARY KEY (sitrep_id, cause_id, consequence_id)
);
