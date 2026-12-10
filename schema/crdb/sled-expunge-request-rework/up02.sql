ALTER TABLE omicron.public.trust_quorum_configuration
    ADD COLUMN IF NOT EXISTS abort_kind omicron.public.trust_quorum_abort_kind;
