ALTER TABLE omicron.public.device_access_token
    ADD COLUMN IF NOT EXISTS time_device_code_used TIMESTAMPTZ;
