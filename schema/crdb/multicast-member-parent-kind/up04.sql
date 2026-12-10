CREATE VIEW IF NOT EXISTS omicron.public.instance_multicast_group_member AS
SELECT
    id,
    time_created,
    time_modified,
    time_deleted,
    external_group_id,
    parent_id AS instance_id,
    sled_id,
    state,
    version_added,
    version_removed,
    multicast_ip,
    source_ips
FROM
    omicron.public.multicast_group_member
WHERE
    parent_kind = 'instance';
