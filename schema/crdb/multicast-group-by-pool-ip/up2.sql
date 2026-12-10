CREATE INDEX IF NOT EXISTS external_multicast_by_pool ON omicron.public.multicast_group (
    ip_pool_id,
    ip_pool_range_id,
    multicast_ip
) WHERE time_deleted IS NULL;
