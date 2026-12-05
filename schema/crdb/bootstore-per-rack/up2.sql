ALTER TABLE omicron.public.bootstore_config
    ADD COLUMN IF NOT EXISTS rack_id UUID;
