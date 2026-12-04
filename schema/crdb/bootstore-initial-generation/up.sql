-- Nexus no longer picks a rack's first bootstore generation, so every
-- initialized rack needs one. A rack without it hasn't been written to by
-- Nexus, so it should be at the last generation written by RSS (2).
SET LOCAL disallow_full_table_scans = 'off';

INSERT INTO omicron.public.bootstore_keys (rack_id, key, generation)
    SELECT id, 'network_key', 2 FROM omicron.public.rack WHERE initialized
    ON CONFLICT (rack_id, key) DO NOTHING;
