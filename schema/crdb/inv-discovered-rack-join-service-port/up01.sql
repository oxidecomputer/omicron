-- Add the `join_service_port` column to `inv_discovered_rack`.
ALTER TABLE omicron.public.inv_discovered_rack
    ADD COLUMN IF NOT EXISTS join_service_port INT4 NOT NULL
        CHECK (join_service_port BETWEEN 0 AND 65535)
        DEFAULT 12345; -- This is the hardcoded sled-agent port
