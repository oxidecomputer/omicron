SET LOCAL disallow_full_table_scans = off;

-- Rows written before sled-agent reported a location for every disk have a
-- NULL location. Give them a placeholder so the column can be NOT NULL.
UPDATE omicron.public.inv_physical_disk
    SET location = 'unknown'
    WHERE location IS NULL;
