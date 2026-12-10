ALTER TABLE omicron.public.bootstore_keys
    DROP CONSTRAINT IF EXISTS bootstore_keys_pkey,
    ADD CONSTRAINT IF NOT EXISTS bootstore_keys_pkey_rack_id
        PRIMARY KEY (rack_id, key);
