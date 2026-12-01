CREATE TYPE IF NOT EXISTS omicron.public.sled_expunge_power_off_outcome AS ENUM (
    'powered_off',
    'already_off',
    'not_found'
);
