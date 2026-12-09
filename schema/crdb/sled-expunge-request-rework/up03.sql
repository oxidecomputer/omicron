SET LOCAL disallow_full_table_scans = off;

UPDATE omicron.public.trust_quorum_configuration
    SET abort_kind = 'unknown'
    WHERE state = 'aborted' AND abort_kind IS NULL;
