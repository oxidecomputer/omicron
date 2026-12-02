WITH
  next_external_multicast_group
    AS (
      SELECT
        $1 AS id,
        $2 AS name,
        $3 AS description,
        $4 AS time_created,
        $5 AS time_modified,
        $6 AS time_deleted,
        $7 AS vni,
        ip_pool_id,
        ip_pool_range_id,
        candidate_ip AS multicast_ip,
        $8 AS underlay_group_id,
        $9::STRING || ':' || candidate_ip::STRING AS tag,
        nextval('omicron.public.multicast_group_version') AS version_added,
        $10 AS version_removed,
        $11 AS underlay_salt,
        $12 AS state
      FROM
        (
          SELECT
            r.ip_pool_id,
            r.id AS ip_pool_range_id,
            CASE $13 BETWEEN r.first_address AND r.last_address
            WHEN true THEN $14
            ELSE NULL
            END
              AS candidate_ip
          FROM
            ip_pool_range AS r
          WHERE
            r.ip_pool_id = $15
            AND r.time_deleted IS NULL
            AND (r.first_address << '224.0.0.0/4'::INET OR r.first_address << 'ff00::/8'::INET)
        )
        LEFT JOIN multicast_group ON multicast_ip = candidate_ip AND time_deleted IS NULL
      WHERE
        candidate_ip IS NOT NULL AND multicast_ip IS NULL
      ORDER BY
        candidate_ip
      LIMIT
        1
    ),
  previously_allocated_group
    AS (SELECT * FROM multicast_group WHERE id = $16 AND time_deleted IS NULL),
  multicast_group
    AS (
      INSERT
      INTO
        multicast_group
          (
            id,
            name,
            description,
            time_created,
            time_modified,
            time_deleted,
            vni,
            ip_pool_id,
            ip_pool_range_id,
            multicast_ip,
            underlay_group_id,
            tag,
            version_added,
            version_removed,
            underlay_salt,
            state
          )
      SELECT
        id,
        name,
        description,
        time_created,
        time_modified,
        time_deleted,
        vni,
        ip_pool_id,
        ip_pool_range_id,
        multicast_ip,
        underlay_group_id,
        tag,
        version_added,
        version_removed,
        underlay_salt,
        state
      FROM
        next_external_multicast_group
      WHERE
        NOT EXISTS(SELECT 1 FROM previously_allocated_group)
      RETURNING
        id,
        name,
        description,
        time_created,
        time_modified,
        time_deleted,
        vni,
        ip_pool_id,
        ip_pool_range_id,
        multicast_ip,
        underlay_group_id,
        tag,
        version_added,
        version_removed,
        underlay_salt,
        state
    ),
  updated_pool_range
    AS (
      UPDATE
        ip_pool_range
      SET
        rcgen = rcgen + 1
      WHERE
        id = (SELECT ip_pool_range_id FROM next_external_multicast_group) AND time_deleted IS NULL
      RETURNING
        id
    )
SELECT
  id,
  name,
  description,
  time_created,
  time_modified,
  time_deleted,
  vni,
  ip_pool_id,
  ip_pool_range_id,
  multicast_ip,
  underlay_group_id,
  tag,
  version_added,
  version_removed,
  underlay_salt,
  state
FROM
  previously_allocated_group
UNION ALL
  SELECT
    id,
    name,
    description,
    time_created,
    time_modified,
    time_deleted,
    vni,
    ip_pool_id,
    ip_pool_range_id,
    multicast_ip,
    underlay_group_id,
    tag,
    version_added,
    version_removed,
    underlay_salt,
    state
  FROM
    multicast_group
