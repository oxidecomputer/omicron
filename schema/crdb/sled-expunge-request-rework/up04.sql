ALTER TABLE omicron.public.trust_quorum_configuration
    ADD CONSTRAINT IF NOT EXISTS abort_kind_iff_aborted CHECK (
        (state = 'aborted') = (abort_kind IS NOT NULL)
    );
