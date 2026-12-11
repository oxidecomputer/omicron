ALTER TABLE omicron.public.bootstore_config
    DROP CONSTRAINT IF EXISTS bootstore_config_pkey,
    ADD CONSTRAINT IF NOT EXISTS bootstore_config_pkey_rack_id
        PRIMARY KEY (rack_id, key, generation);
