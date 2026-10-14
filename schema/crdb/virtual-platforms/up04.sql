ALTER TABLE omicron.public.vmm
  ADD COLUMN IF NOT EXISTS virtual_platform omicron.public.vmm_virtual_platform
  NOT NULL DEFAULT 'initial_v1';
