ALTER TABLE omicron.public.bootstore_keys
    ADD COLUMN IF NOT EXISTS rack_id UUID;
