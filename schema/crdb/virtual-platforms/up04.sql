ALTER TABLE omicron.public.vmm
  ADD COLUMN IF NOT EXISTS virtual_platform omicron.public.vmm_virtual_platform
  NOT NULL DEFAULT 'generic_v0_p0';
