CREATE TABLE IF NOT EXISTS omicron.public.sled_expunge_request (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    generation INT8 NOT NULL,

    rack_id UUID NOT NULL,
    sled_id UUID NOT NULL,
    hw_baseboard_id UUID NOT NULL,
    sp_slot INT4,
    sp_slot_source omicron.public.sled_expunge_sp_slot_source,

    tq_epoch INT8 NOT NULL,

    state omicron.public.sled_expunge_request_state NOT NULL,
    power_off_outcome omicron.public.sled_expunge_power_off_outcome,

    last_error TEXT,
    invariant_violation_reason TEXT,
    time_completed TIMESTAMPTZ,

    CONSTRAINT time_completed_iff_finished CHECK (
        (state != 'done'
            AND state != 'aborted'
            AND state != 'invariant_violation')
        = (time_completed IS NULL)
    ),

    CONSTRAINT invariant_violation_reason_iff_invariant_violation CHECK (
        (state = 'invariant_violation')
        = (invariant_violation_reason IS NOT NULL)
    ),

    CONSTRAINT power_off_outcome_matches_state CHECK (
        (state IN ('waiting_for_trust_quorum', 'powering_off', 'aborted')
            AND power_off_outcome IS NULL)
        OR
        (state IN ('expunging', 'done') AND power_off_outcome IS NOT NULL)
        OR
        state = 'invariant_violation'
    ),

    CONSTRAINT last_error_only_if_unfinished CHECK (
        (state != 'done'
            AND state != 'aborted'
            AND state != 'invariant_violation')
        OR
        last_error IS NULL
    ),

    CONSTRAINT sp_slot_source_iff_sp_slot CHECK (
        (sp_slot IS NULL) = (sp_slot_source IS NULL)
    ),

    CONSTRAINT sp_slot_is_sled_cubby CHECK (
        sp_slot BETWEEN 0 AND 31
    ),

    CONSTRAINT power_off_outcome_matches_sp_slot CHECK (
        power_off_outcome IS NULL
        OR
        ((power_off_outcome = 'absent_at_creation') = (sp_slot IS NULL))
    )
);
