CREATE TYPE IF NOT EXISTS omicron.public.trust_quorum_abort_kind AS ENUM (
    'prehistoric',
    'operator',
    'coordinator_not_in_service'
);
