ALTER TABLE omicron.public.instance
  ADD COLUMN IF NOT EXISTS virtual_platform omicron.public.instance_virtual_platform
  NOT NULL DEFAULT 'generic_v0_latest';
