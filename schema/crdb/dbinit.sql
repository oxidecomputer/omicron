/*
 * dbinit.sql: raw SQL to initialize a database for use by Omicron
 *
 * It's not clear what the long-term story for managing the database schema will
 * be.  For now, this file can be used by the test suite and by developers (via
 * the "omicron-dev" program) to set up a local database with which to run the
 * system.
 */

/*
 * Important CockroachDB notes:
 *
 *    For timestamps, CockroachDB's docs recommend TIMESTAMPTZ rather than
 *    TIMESTAMP.  This does not change what is stored with each datum, but
 *    rather how it's interpreted when clients use it.  It should make no
 *    difference to us, so we stick with the recommendation.
 *
 *    We avoid explicit foreign keys due to this warning from the docs: "Foreign
 *    key dependencies can significantly impact query performance, as queries
 *    involving tables with foreign keys, or tables referenced by foreign keys,
 *    require CockroachDB to check two separate tables. We recommend using them
 *    sparingly."
 */

/*
 * Reduce the index backfill batch size from the default of 50,000 to 5,000.
 * This prevents OOM failures during CREATE INDEX migrations on large tables.
 * See https://github.com/oxidecomputer/omicron/issues/9874 and
 * https://github.com/oxidecomputer/omicron-9874-findings for details.
 *
 * This must be outside the transaction because SET CLUSTER SETTING cannot be
 * used inside a transaction.
 */
SET CLUSTER SETTING bulkio.index_backfill.batch_size = 5000;

BEGIN;

/*
 * We assume the database and user do not already exist so that we don't
 * inadvertently clobber what's there.  If they might exist, the user has to
 * clear this first.
 *
 * NOTE: the database and user names MUST be kept in sync with the
 * initialization code and dbwipe.sql.
 */
CREATE DATABASE IF NOT EXISTS omicron;
CREATE USER IF NOT EXISTS omicron;
ALTER DEFAULT PRIVILEGES GRANT INSERT, SELECT, UPDATE, DELETE ON TABLES to omicron;

/*
 * Configure a replication factor of 5 to ensure that the system can maintain
 * availability in the face of any two node failures.
 */
ALTER RANGE default CONFIGURE ZONE USING num_replicas = 5;

/*
 * The deployment strategy for clickhouse
 */
CREATE TYPE IF NOT EXISTS omicron.public.clickhouse_mode AS ENUM (
   -- Only deploy a single node clickhouse
   'single_node_only',

   -- Only deploy a clickhouse cluster without any single node deployments
   'cluster_only',

   -- Deploy both a single node and cluster deployment.
   -- This is the strategy for stage 1 described in RFD 468
   'both'
);

/*
 * A planning policy for clickhouse for a single multirack setup
 *
 * We currently implicitly tie this policy to a rack, as we don't yet support
 * multirack. Multiple parts of this database schema are going to have to change
 * to support multirack, so we add one more for now.
 */
CREATE TABLE IF NOT EXISTS omicron.public.clickhouse_policy (
    -- Monotonically increasing version for all policies
    --
    -- This is similar to `bp_target` which will also require being changed for
    -- multirack to associate with some sort of rack group ID.
    version INT8 PRIMARY KEY,

    clickhouse_mode omicron.public.clickhouse_mode NOT NULL,

    -- Only greater than 0 when clickhouse cluster is enabled
    clickhouse_cluster_target_servers INT2 NOT NULL,
    -- Only greater than 0 when clickhouse cluster is enabled
    clickhouse_cluster_target_keepers INT2 NOT NULL,

    time_created TIMESTAMPTZ NOT NULL
);


/*
 * The ClickHouse installation Oximeter should read from
 */
CREATE TYPE IF NOT EXISTS omicron.public.oximeter_read_mode AS ENUM (
   -- Read from the single node ClickHouse installation
   'single_node',

   -- Read from the replicated ClickHouse cluster
   'cluster'
);

/*
 * A planning policy for oximeter_read for a single multirack setup
 */
CREATE TABLE IF NOT EXISTS omicron.public.oximeter_read_policy (
    -- Monotonically increasing version for all policies
    version INT8 PRIMARY KEY,

    oximeter_read_mode omicron.public.oximeter_read_mode NOT NULL,

    time_created TIMESTAMPTZ NOT NULL
);

/*
* Oximeter read policy defaults to reading from a single node ClickHouse server.
*/
INSERT INTO omicron.public.oximeter_read_policy (
    version,
    oximeter_read_mode,
    time_created
) VALUES (
    1,
    'single_node',
    NOW()
) ON CONFLICT DO NOTHING;

/*
 * Racks
 */
CREATE TABLE IF NOT EXISTS omicron.public.rack (
    /* Identity metadata (asset) */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,

    /*
     * Identifies if rack management has been transferred from RSS -> Nexus.
     * If "false", RSS is still managing sleds, services, and DNS records.
     *
     * This value is set to "true" when RSS calls the
     * "rack_initialization_complete" endpoint on Nexus' internal interface.
     *
     * See RFD 278 for more detail.
     */
    initialized BOOL NOT NULL,

    /* The IPv6 underlay /56 prefix for the rack */
    rack_subnet INET
);

/*
 * Sleds
 */

-- The disposition for a particular sled. This is updated solely by the
-- operator, and not by Nexus.
CREATE TYPE IF NOT EXISTS omicron.public.sled_policy AS ENUM (
    -- The sled is in service, and new resources can be provisioned onto it.
    'in_service',
    -- The sled is in service, but the operator has indicated that new
    -- resources should not be provisioned onto it.
    'no_provision',
    -- The operator has marked that the sled has, or will be, removed from the
    -- rack, and it should be assumed that any resources currently on it are
    -- now permanently missing.
    'expunged'
);

-- The actual state of the sled. This is updated exclusively by Nexus.
--
-- Nexus's goal is to match the sled's state with the operator-indicated
-- policy. For example, if the sled_policy is "expunged" and the sled_state is
-- "active", Nexus will assume that the sled is gone. Based on that, Nexus will
-- reallocate resources currently on the expunged sled to other sleds, etc.
-- Once the expunged sled no longer has any resources attached to it, Nexus
-- will mark it as decommissioned.
CREATE TYPE IF NOT EXISTS omicron.public.sled_state AS ENUM (
    -- The sled has resources of any kind allocated on it, or, is available for
    -- new resources.
    --
    -- The sled can be in this state and have a different sled policy, e.g.
    -- "expunged".
    'active',

    -- The sled no longer has resources allocated on it, now or in the future.
    --
    -- This is a terminal state. This state is only valid if the sled policy is
    -- 'expunged'.
    'decommissioned'
);

-- The model of CPU installed in a particular sled, discovered by sled-agent
-- and reported to Nexus. This determines what VMs can run on a sled: instances
-- that require a specific CPU platform can only run on sleds whose CPUs support
-- all the features of that platform.
CREATE TYPE IF NOT EXISTS omicron.public.sled_cpu_family AS ENUM (
    -- Sled-agent didn't recognize the sled's CPU.
    'unknown',

    -- AMD Milan, or lab CPU close enough that sled-agent reported it as one.
    'amd_milan',

    -- AMD Turin, or lab CPU close enough that sled-agent reported it as one.
    'amd_turin',

    -- AMD Turin Dense. There are no "Turin Dense-likes", so this is precise.
    'amd_turin_dense'
);

CREATE TABLE IF NOT EXISTS omicron.public.sled (
    /* Identity metadata (asset) */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    rcgen INT NOT NULL,

    /* FK into the Rack table */
    rack_id UUID NOT NULL,

    /* Idenfities if this Sled is a Scrimlet */
    is_scrimlet BOOL NOT NULL,

    /* Baseboard information about the sled */
    serial_number STRING(63) NOT NULL,
    part_number STRING(63) NOT NULL,
    revision INT8 NOT NULL,

    /* CPU & RAM summary for the sled */
    usable_hardware_threads INT8 CHECK (usable_hardware_threads BETWEEN 0 AND 4294967295) NOT NULL,
    usable_physical_ram INT8 NOT NULL,
    reservoir_size INT8 CHECK (reservoir_size < usable_physical_ram) NOT NULL,

    /* The IP address and bound port of the sled agent server. */
    ip INET NOT NULL,
    port INT4 CHECK (port BETWEEN 0 AND 65535) NOT NULL,

    /* The last address allocated to a propolis instance on this sled. */
    last_used_address INET NOT NULL,

    /* The policy for the sled, updated exclusively by the operator */
    sled_policy omicron.public.sled_policy NOT NULL,

    /* The actual state of the sled, updated exclusively by Nexus */
    sled_state omicron.public.sled_state NOT NULL,

    /* Generation number owned and incremented by the sled-agent */
    sled_agent_gen INT8 NOT NULL DEFAULT 1,

    /* The bound port of the Repo Depot API server, running on the same IP as
       the sled agent server. */
    repo_depot_port INT4 CHECK (port BETWEEN 0 AND 65535) NOT NULL,

    /* The sled's detected CPU family. */
    cpu_family omicron.public.sled_cpu_family NOT NULL
);

-- Add an index that ensures a given physical sled (identified by serial and
-- part number) can only be a commissioned member of the control plane once.
--
-- TODO Should `sled` reference `hw_baseboard_id` instead of having its own
-- serial/part columns?
CREATE UNIQUE INDEX IF NOT EXISTS commissioned_sled_uniqueness
    ON omicron.public.sled (serial_number, part_number)
    WHERE sled_state != 'decommissioned';

/* Add an index which lets us look up sleds on a rack */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_sled_by_rack ON omicron.public.sled (
    rack_id,
    id
) WHERE time_deleted IS NULL;

/* Add an index which lets us look up sleds based on policy and state */
CREATE INDEX IF NOT EXISTS lookup_sled_by_policy_and_state ON omicron.public.sled (
    sled_policy,
    sled_state
);

CREATE TYPE IF NOT EXISTS omicron.public.sled_resource_vmm_state AS ENUM (
    -- The VMM is not currently running the instance, but the propolis process
    -- may still exist and/or the zone has not been destroyed yet, meaning it
    -- is still consuming sled resources.
    'tombstoned',

    -- This VMM either is or will be running the instance.
    --
    -- A sled resource reservation is in the active state under
    -- either of the following conditions:
    --
    -- 1. It was reserved in order to start a previously-stopped
    --    instance.
    -- 2. A migration into that VMM has completed successfully.
    'active',

    -- This VMM is a migration destination for the active VMM
    'target'
);

-- Accounting for VMMs using resources on a sled
CREATE TABLE IF NOT EXISTS omicron.public.sled_resource_vmm (
    -- Should match the UUID of the corresponding VMM
    id UUID PRIMARY KEY,

    -- The sled where resources are being consumed
    sled_id UUID NOT NULL,

    -- The maximum number of hardware threads usable by this VMM
    hardware_threads INT8 NOT NULL,

    -- The maximum amount of RSS RAM provisioned to this VMM
    rss_ram INT8 NOT NULL,

    -- The maximum amount of Reservoir RAM provisioned to this VMM
    reservoir_ram INT8 NOT NULL,

    -- The UUID of the instance to which this VMM belongs.
    --
    -- This should eventually become NOT NULL for all VMMs, but is
    -- still nullable for backwards compatibility purposes. Specifically,
    -- the "instance start" saga can create rows in this table before creating
    -- rows for "omicron.public.vmm", which we would use for back-filling.
    -- If we tried to backfill + make this column non-nullable while that saga
    -- was mid-execution, we would still have some rows in this table with nullable
    -- values that would be more complex to fix.
    instance_id UUID,

    state omicron.public.sled_resource_vmm_state NOT NULL
);

-- Allow looking up all VMM resources which reside on a sled
CREATE UNIQUE INDEX IF NOT EXISTS lookup_vmm_resource_by_sled ON omicron.public.sled_resource_vmm (
    sled_id,
    id
);

-- Allow a single VMM reservation per instance state
--
-- Note: `tombstoned` means that the propolis zone may not have been cleaned up
-- yet, and should be considered as still consuming sled resources. This should
-- not block out reserving another active VMM for an instance if the sled
-- reservation algorithm can find a spot for it, hence why this unique index
-- does not include the `tombstoned` state.
CREATE UNIQUE INDEX IF NOT EXISTS
    single_vmm_reservation_per_state
ON omicron.public.sled_resource_vmm (
    instance_id,
    state
) WHERE state != 'tombstoned';

-- Allow looking up all resources by instance
CREATE INDEX IF NOT EXISTS lookup_vmm_resource_by_instance ON omicron.public.sled_resource_vmm (
    instance_id
);

-- Table of all sled subnets allocated for sleds added to an already initialized
-- rack. The sleds in this table and their allocated subnets are created before
-- a sled is added to the `sled` table. Addition to the `sled` table occurs
-- after the sled is initialized and notifies Nexus about itself.
--
-- For simplicity and space savings, this table doesn't actually contain the
-- full subnets for a given sled, but only the octet that extends a /56 rack
-- subnet to a /64 sled subnet. The rack subnet is maintained in the `rack`
-- table.
--
-- This table does not include subnet octets allocated during RSS and therefore
-- all of the octets start at 33. This makes the data in this table purely additive
-- post-RSS, which also implies that we cannot re-use subnet octets if an original
-- sled that was part of RSS was removed from the cluster.
CREATE TABLE IF NOT EXISTS omicron.public.sled_underlay_subnet_allocation (
    -- The physical identity of the sled
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID,

    -- The rack to which a sled is being added
    -- (foreign key into `rack` table)
    --
    -- We require this because the sled is not yet part of the sled table when
    -- we first allocate a subnet for it.
    rack_id UUID NOT NULL,

    -- The sled to which a subnet is being allocated
    --
    -- Eventually will be a foreign key into the `sled` table when the sled notifies nexus
    -- about itself after initialization.
    sled_id UUID NOT NULL,

    -- The octet that extends a /56 rack subnet to a /64 sled subnet
    --
    -- Always between 33 and 255 inclusive
    subnet_octet INT2 NOT NULL UNIQUE CHECK (subnet_octet BETWEEN 33 AND 255),

    PRIMARY KEY (hw_baseboard_id, sled_id)
);

-- Add an index which allows pagination by {rack_id, sled_id} pairs.
CREATE UNIQUE INDEX IF NOT EXISTS lookup_subnet_allocation_by_rack_and_sled ON omicron.public.sled_underlay_subnet_allocation (
    rack_id,
    sled_id
);

/*
 * Switches
 */

CREATE TABLE IF NOT EXISTS omicron.public.switch (
    /* Identity metadata (asset) */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    rcgen INT NOT NULL,

    /* FK into the Rack table */
    rack_id UUID NOT NULL,

    /* Baseboard information about the switch */
    serial_number STRING(63) NOT NULL,
    part_number STRING(63) NOT NULL,
    revision INT8 NOT NULL
);

/* Add an index which lets us look up switches on a rack */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_switch_by_rack ON omicron.public.switch (
    rack_id,
    id
) WHERE time_deleted IS NULL;

/*
 * Services
 */

CREATE TYPE IF NOT EXISTS omicron.public.service_kind AS ENUM (
  'clickhouse',
  'clickhouse_keeper',
  'clickhouse_server',
  'cockroach',
  'crucible',
  'crucible_pantry',
  'dendrite',
  'external_dns',
  'internal_dns',
  'nexus',
  'ntp',
  'oximeter',
  'tfport',
  'mgd'
);

CREATE TYPE IF NOT EXISTS omicron.public.physical_disk_kind AS ENUM (
  'm2',
  'u2'
);

-- The disposition for a particular physical disk.
-- This is updated by the operator, either explicitly through an operator API,
-- or implicitly when altering sled policy.
CREATE TYPE IF NOT EXISTS omicron.public.physical_disk_policy AS ENUM (
    -- The disk is in service, and new resources can be provisioned onto it.
    'in_service',
    -- The disk has been, or will be, removed from the rack, and it should be
    -- assumed that any resources currently on it are now permanently missing.
    'expunged'
);

-- The actual state of a physical disk. This is updated exclusively by Nexus.
--
-- Nexus's goal is to match the physical disk's state with the
-- operator-indicated policy. For example, if the policy is "expunged" and the
-- state is "active", Nexus will assume that the physical disk is gone. Based
-- on that, Nexus will reallocate resources currently on the expunged disk
-- elsewhere, etc. Once the expunged disk no longer has any resources attached
-- to it, Nexus will mark it as decommissioned.
CREATE TYPE IF NOT EXISTS omicron.public.physical_disk_state AS ENUM (
    -- The disk has resources of any kind allocated on it, or, is available for
    -- new resources.
    --
    -- The disk can be in this state and have a different policy, e.g.
    -- "expunged".
    'active',

    -- The disk no longer has resources allocated on it, now or in the future.
    --
    -- This is a terminal state. This state is only valid if the policy is
    -- 'expunged'.
    'decommissioned'
);

-- A physical disk which exists inside the rack.
--
-- This is currently limited to U.2 disks, which are managed by the
-- control plane. A disk may exist within inventory, but not in this row:
-- if that's the case, it is not explicitly "managed" by Nexus.
CREATE TABLE IF NOT EXISTS omicron.public.physical_disk (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    rcgen INT NOT NULL,

    vendor STRING(63) NOT NULL,
    serial STRING(63) NOT NULL,
    model STRING(63) NOT NULL,

    variant omicron.public.physical_disk_kind NOT NULL,

    -- FK into the Sled table
    sled_id UUID NOT NULL,

    disk_policy omicron.public.physical_disk_policy NOT NULL,
    disk_state omicron.public.physical_disk_state NOT NULL,

    -- This table should be limited to U.2s, and disallow inserting
    -- other disk kinds, unless we explicitly want them to be controlled
    -- by Nexus.
    --
    -- See https://github.com/oxidecomputer/omicron/issues/8258 for additional
    -- context.
    CONSTRAINT physical_disk_variant_u2 CHECK (variant = 'u2')
);

-- This constraint only needs to be upheld for disks that are not deleted
-- nor decommissioned.
CREATE UNIQUE INDEX IF NOT EXISTS vendor_serial_model_unique on omicron.public.physical_disk (
  vendor, serial, model
) WHERE time_deleted IS NULL AND disk_state != 'decommissioned';

CREATE UNIQUE INDEX IF NOT EXISTS lookup_physical_disk_by_variant ON omicron.public.physical_disk (
    variant,
    id
) WHERE time_deleted IS NULL;

-- Make it efficient to look up physical disks by Sled.
CREATE UNIQUE INDEX IF NOT EXISTS lookup_physical_disk_by_sled ON omicron.public.physical_disk (
    sled_id,
    id
);

-- Any disk present in this table with a NULL time_deleted column
-- is eligible for adoption.
CREATE TABLE IF NOT EXISTS omicron.public.physical_disk_adoption_request (
    id UUID PRIMARY KEY,
    vendor STRING(63) NOT NULL,
    model STRING(63) NOT NULL,
    serial STRING(63) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ
);

-- Only one eligible disk with the same physical id may be present at a time
CREATE UNIQUE INDEX IF NOT EXISTS physical_disk_adoption_request_by_physical_id
ON omicron.public.physical_disk_adoption_request (
    vendor,
    model,
    serial
) WHERE time_deleted IS NULL;

-- x509 certificates which may be used by services
CREATE TABLE IF NOT EXISTS omicron.public.certificate (
    -- Identity metadata (resource)
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    -- which Silo this certificate is used for
    silo_id UUID NOT NULL,

    -- The service type which should use this certificate
    service omicron.public.service_kind NOT NULL,

    -- cert.pem file (certificate chain in PEM format) as a binary blob
    cert BYTES NOT NULL,

    -- key.pem file (private key in PEM format) as a binary blob
    key BYTES NOT NULL
);

-- Add an index which lets us look up certificates for a particular service
-- class.
CREATE UNIQUE INDEX IF NOT EXISTS lookup_certificate_by_service ON omicron.public.certificate (
    service,
    id
) WHERE
    time_deleted IS NULL;

-- Add an index which enforces that certificates have unique names, and which
-- allows pagination-by-name.
CREATE UNIQUE INDEX IF NOT EXISTS lookup_certificate_by_silo ON omicron.public.certificate (
    silo_id,
    name
) WHERE
    time_deleted IS NULL;

-- A table describing virtual resource provisioning which may be associated
-- with a collection of objects, including:
-- - Projects
-- - Silos
-- - Fleet
CREATE TABLE IF NOT EXISTS omicron.public.virtual_provisioning_collection (
    -- Should match the UUID of the corresponding collection.
    id UUID PRIMARY KEY,
    time_modified TIMESTAMPTZ NOT NULL,

    -- Identifies the type of the collection.
    collection_type STRING(63) NOT NULL,

    -- The amount of physical disk space which has been provisioned
    -- on behalf of the collection.
    virtual_disk_bytes_provisioned INT8 NOT NULL,

    -- The number of CPUs provisioned by VMs.
    cpus_provisioned INT8 NOT NULL,

    -- The amount of RAM provisioned by VMs.
    ram_provisioned INT8 NOT NULL
);

-- A table describing a single virtual resource which has been provisioned.
-- This may include:
-- - Disks
-- - Instances
-- - Snapshots
--
-- NOTE: You might think to yourself: "This table looks an awful lot like
-- the 'virtual_provisioning_collection' table, could they be condensed into
-- a single table?"
-- The answer to this question is unfortunately: "No". We use CTEs to both
-- UPDATE the collection table while INSERTing rows in the resource table, and
-- this would not be allowed if they came from the same table due to:
-- https://www.cockroachlabs.com/docs/v22.2/known-limitations#statements-containing-multiple-modification-subqueries-of-the-same-table-are-disallowed
-- However, by using separate tables, the CTE is able to function correctly.
CREATE TABLE IF NOT EXISTS omicron.public.virtual_provisioning_resource (
    -- Should match the UUID of the corresponding collection.
    id UUID PRIMARY KEY,
    time_modified TIMESTAMPTZ NOT NULL,

    -- Identifies the type of the resource.
    resource_type STRING(63) NOT NULL,

    -- The amount of physical disk space which has been provisioned
    -- on behalf of the resource.
    virtual_disk_bytes_provisioned INT8 NOT NULL,

    -- The number of CPUs provisioned.
    cpus_provisioned INT8 NOT NULL,

    -- The amount of RAM provisioned.
    ram_provisioned INT8 NOT NULL
);

-- ZPools of Storage, attached to Sleds.
-- These are backed by a single physical disk.
--
-- For information about the provisioned zpool, reference the
-- "omicron.public.inv_zpool" table, which returns information
-- that has actually been returned from the underlying sled.
CREATE TABLE IF NOT EXISTS omicron.public.zpool (
    /* Identity metadata (asset) */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    rcgen INT NOT NULL,

    /* FK into the Sled table */
    sled_id UUID NOT NULL,

    /* FK into the Physical Disk table */
    physical_disk_id UUID NOT NULL,

    /*
     * How many bytes to reserve for non-Crucible control plane storage
     */
    control_plane_storage_buffer INT NOT NULL
);

/* Create an index on the physical disk id */
CREATE INDEX IF NOT EXISTS lookup_zpool_by_disk on omicron.public.zpool (
    physical_disk_id,
    id
) WHERE physical_disk_id IS NOT NULL AND time_deleted IS NULL;

-- TODO-cleanup If modifying this enum, please remove 'update'; see
-- https://github.com/oxidecomputer/omicron/issues/8268.
CREATE TYPE IF NOT EXISTS omicron.public.dataset_kind AS ENUM (
  'crucible',
  'cockroach',
  'clickhouse',
  'clickhouse_keeper',
  'clickhouse_server',
  'external_dns',
  'internal_dns',
  'zone_root',
  'zone',
  'debug',
  'update',
  'local_storage',
  'local_storage_unencrypted'
);

/*
 * Table tracking the contact information and size used by datasets associated
 * with Crucible zones.
 *
 * This is a Reconfigurator rendezvous table: it reflects resources that
 * Reconfigurator has ensured exist. It is always possible that a resource
 * chosen from this table could be deleted after it's selected, but any
 * non-deleted row in this table is guaranteed to have been created.
 */
CREATE TABLE IF NOT EXISTS omicron.public.crucible_dataset (
    /* Identity metadata (asset) */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    rcgen INT NOT NULL,

    /* FK into the Pool table */
    pool_id UUID NOT NULL,

    /*
     * Contact information for the dataset: socket address of the Crucible
     * agent service that owns this dataset
     */
    ip INET NOT NULL,
    port INT4 CHECK (port BETWEEN 0 AND 65535) NOT NULL,

    /*
     * An upper bound on the amount of space that might be in-use
     *
     * This field is owned by Nexus. When a new row is inserted during the
     * Reconfigurator rendezvous process, this field is set to 0. Reconfigurator
     * otherwise ignores this field. It's updated by Nexus as region allocations
     * and deletions are performed using this dataset.
     *
     * Note that the value in this column is _not_ the sum of requested region
     * sizes, but sum of the size *reserved* by the Crucible agent for the
     * dataset that contains the regions (which is larger than the the actual
     * region size).
     */
    size_used INT NOT NULL,

    /* Do not consider this dataset during region allocation */
    no_provision BOOL NOT NULL
);

/* Create an index on the size usage for any Crucible dataset */
CREATE INDEX IF NOT EXISTS lookup_crucible_dataset_by_size_used ON
    omicron.public.crucible_dataset (size_used)
  WHERE time_deleted IS NULL;

/* Create an index on the zpool id */
CREATE INDEX IF NOT EXISTS lookup_crucible_dataset_by_zpool ON
    omicron.public.crucible_dataset (pool_id, id)
  WHERE time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_crucible_dataset_by_ip ON
  omicron.public.crucible_dataset (ip);

CREATE TYPE IF NOT EXISTS omicron.public.region_reservation_percent AS ENUM (
  '25'
);

/*
 * A region of space allocated to Crucible Downstairs, within a dataset.
 */
CREATE TABLE IF NOT EXISTS omicron.public.region (
    /* Identity metadata (asset) */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,

    /* FK into the dataset table */
    dataset_id UUID NOT NULL,

    /* FK into the volume table */
    volume_id UUID NOT NULL,

    /* Metadata describing the region */
    block_size INT NOT NULL,
    blocks_per_extent INT NOT NULL,
    extent_count INT NOT NULL,

    port INT4,

    read_only BOOL NOT NULL,

    deleting BOOL NOT NULL,

    /*
     * The Crucible Agent will reserve space for a region with overhead for
     * on-disk metadata that the downstairs needs to store. Record here the
     * overhead associated with a specific region as this may change or be
     * configurable in the future.
     */
    reservation_percent omicron.public.region_reservation_percent NOT NULL
);

/*
 * Allow all regions belonging to a disk to be accessed quickly.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_region_by_volume on omicron.public.region (
    volume_id,
    id
);

/*
 * Allow all regions belonging to a dataset to be accessed quickly.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_region_by_dataset on omicron.public.region (
    dataset_id,
    id
);

CREATE INDEX IF NOT EXISTS lookup_regions_missing_ports
    on omicron.public.region (id)
    WHERE port IS NULL;

CREATE INDEX IF NOT EXISTS lookup_regions_by_read_only
    on omicron.public.region (read_only);

/*
 * A snapshot of a region, within a dataset.
 */
CREATE TABLE IF NOT EXISTS omicron.public.region_snapshot (
    dataset_id UUID NOT NULL,
    region_id UUID NOT NULL,

    /* Associated higher level virtual snapshot */
    snapshot_id UUID NOT NULL,

    /*
     * Target string, for identification as part of
     * volume construction request(s)
     */
    snapshot_addr TEXT NOT NULL,

    /* How many volumes reference this? */
    volume_references INT8 NOT NULL,

    /* Is this currently part of some resources_to_delete? */
    deleting BOOL NOT NULL,

    PRIMARY KEY (dataset_id, region_id, snapshot_id)
);

/* Indexes for use during join with region table */
CREATE INDEX IF NOT EXISTS lookup_region_by_dataset on omicron.public.region_snapshot (
    dataset_id, region_id
);

CREATE INDEX IF NOT EXISTS lookup_region_snapshot_by_region_id on omicron.public.region_snapshot (
    region_id
);

CREATE INDEX IF NOT EXISTS lookup_region_snapshot_by_deleting on omicron.public.region_snapshot (
    deleting
);

/*
 * Index on volume_references and snapshot_addr for crucible
 * resource accounting lookup
 */
CREATE INDEX IF NOT EXISTS lookup_region_snapshot_by_volume_reference on omicron.public.region_snapshot (
    volume_references
);

CREATE INDEX IF NOT EXISTS lookup_region_snapshot_by_snapshot_addr on omicron.public.region_snapshot (
    snapshot_addr
);

/*
 * A volume within Crucible
 */
CREATE TABLE IF NOT EXISTS omicron.public.volume (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* child resource generation number, per RFD 192 */
    rcgen INT NOT NULL,

    /*
     * A JSON document describing the construction of the volume, including all
     * sub volumes. This is what will be POSTed to propolis, and eventually
     * consumed by some Upstairs code to perform the volume creation. The Rust
     * type of this column should be Crucible::VolumeConstructionRequest.
     */
    data TEXT NOT NULL,

    /*
     * A JSON document describing what resources to clean up when deleting this
     * volume. The Rust type of this column should be the CrucibleResources
     * enum.
     */
    resources_to_clean_up TEXT
);

/* Quickly find deleted volumes */
CREATE INDEX IF NOT EXISTS lookup_volume_by_deleted on omicron.public.volume (
    time_deleted
);

/*
 * Silos
 */

CREATE TYPE IF NOT EXISTS omicron.public.authentication_mode AS ENUM (
  'local',
  'saml'
);

CREATE TYPE IF NOT EXISTS omicron.public.user_provision_type AS ENUM (
  'api_only',
  'jit',
  'scim'
);

CREATE TABLE IF NOT EXISTS omicron.public.silo (
    /* Identity metadata */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    discoverable BOOL NOT NULL,
    authentication_mode omicron.public.authentication_mode NOT NULL,
    user_provision_type omicron.public.user_provision_type NOT NULL,

    mapped_fleet_roles JSONB NOT NULL,

    /* child resource generation number, per RFD 192 */
    rcgen INT NOT NULL,

    admin_group_name TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_silo_by_name ON omicron.public.silo (
    name
) WHERE
    time_deleted IS NULL;

/*
 * Silo users
 */
CREATE TABLE IF NOT EXISTS omicron.public.silo_user (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    silo_id UUID NOT NULL,

    -- if the user provision type is 'api_only' or 'jit', then this field must
    -- contain a value
    external_id TEXT,

    user_provision_type omicron.public.user_provision_type NOT NULL,

    -- if the user provision type is 'scim' then this field must contain a value
    user_name TEXT,

    -- if user provision type is 'scim', this field _may_ contain a value: it
    -- is not mandatory that the SCIM provisioning client support this field.
    active BOOL,

    CONSTRAINT external_id_consistency CHECK (
        CASE user_provision_type
          WHEN 'api_only' THEN external_id IS NOT NULL
          WHEN 'jit' THEN external_id IS NOT NULL
        END
    ),

    CONSTRAINT user_name_consistency CHECK (
        CASE user_provision_type
          WHEN 'scim' THEN user_name IS NOT NULL
        END
    )
);

/* These indexes let us quickly find users for a given silo, and prevents
   multiple users from having the same provision specific unique identifier. */
CREATE UNIQUE INDEX IF NOT EXISTS
  lookup_silo_user_by_silo_and_external_id
ON
  omicron.public.silo_user (silo_id, external_id)
WHERE
  time_deleted IS NULL AND
  (user_provision_type = 'api_only' OR user_provision_type = 'jit');

CREATE UNIQUE INDEX IF NOT EXISTS
  lookup_silo_user_by_silo_and_user_name_lower
ON
  omicron.public.silo_user (silo_id, LOWER(user_name))
WHERE
  time_deleted IS NULL AND user_provision_type = 'scim';

CREATE TABLE IF NOT EXISTS omicron.public.silo_user_password_hash (
    silo_user_id UUID NOT NULL,
    hash TEXT NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,

    PRIMARY KEY(silo_user_id)
);

/*
 * Silo groups
 */

CREATE TABLE IF NOT EXISTS omicron.public.silo_group (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    silo_id UUID NOT NULL,

    -- if the user provision type is 'api_only' or 'jit', then this field must
    -- contain a value
    external_id TEXT,

    user_provision_type omicron.public.user_provision_type NOT NULL,

    -- if the user provision type is 'scim' then this field must contain a value
    display_name TEXT,

    CONSTRAINT external_id_consistency CHECK (
        CASE user_provision_type
          WHEN 'api_only' THEN external_id IS NOT NULL
          WHEN 'jit' THEN external_id IS NOT NULL
        END
    ),

    CONSTRAINT display_name_consistency CHECK (
        CASE user_provision_type
          WHEN 'scim' THEN display_name IS NOT NULL
        END
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS
  lookup_silo_group_by_silo_and_external_id
ON
  omicron.public.silo_group (silo_id, external_id)
WHERE
  time_deleted IS NULL and
  (user_provision_type = 'api_only' OR user_provision_type = 'jit');

CREATE UNIQUE INDEX IF NOT EXISTS
  lookup_silo_group_by_silo_and_display_name_lower
ON
  omicron.public.silo_group (silo_id, LOWER(display_name))
WHERE
  time_deleted IS NULL AND user_provision_type = 'scim';

/*
 * Silo group membership
 */

CREATE TABLE IF NOT EXISTS omicron.public.silo_group_membership (
    silo_group_id UUID NOT NULL,
    silo_user_id UUID NOT NULL,

    PRIMARY KEY (silo_group_id, silo_user_id)
);

/*
 * The primary key lets us paginate through the users in a group.  We need to
 * index the same fields in the reverse order to be able to paginate through the
 * groups that a user is in.
 */
CREATE INDEX IF NOT EXISTS lookup_silo_group_by_user ON omicron.public.silo_group_membership (
    silo_user_id,
    silo_group_id
);

/*
 * Silo identity provider list
 */

CREATE TYPE IF NOT EXISTS omicron.public.provider_type AS ENUM (
  'saml'
);

CREATE TABLE IF NOT EXISTS omicron.public.identity_provider (
    /* Identity metadata */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    silo_id UUID NOT NULL,
    provider_type omicron.public.provider_type NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_idp_by_silo_id ON omicron.public.identity_provider (
    silo_id,
    id
) WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_idp_by_silo_name ON omicron.public.identity_provider (
    silo_id,
    name
) WHERE
    time_deleted IS NULL;

/*
 * Silo SAML identity provider
 */
CREATE TABLE IF NOT EXISTS omicron.public.saml_identity_provider (
    /* Identity metadata */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    silo_id UUID NOT NULL,

    idp_metadata_document_string TEXT NOT NULL,

    idp_entity_id TEXT NOT NULL,
    sp_client_id TEXT NOT NULL,
    acs_url TEXT NOT NULL,
    slo_url TEXT NOT NULL,
    technical_contact_email TEXT NOT NULL,

    public_cert TEXT,
    private_key TEXT,

    group_attribute_name TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_saml_idp_by_silo_id ON omicron.public.saml_identity_provider (
    silo_id,
    id
) WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_saml_idp_by_silo_name ON omicron.public.saml_identity_provider (
    silo_id,
    name
) WHERE
    time_deleted IS NULL;

/*
 * Users' public SSH keys, per RFD 44
 */
CREATE TABLE IF NOT EXISTS omicron.public.ssh_key (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* FK into silo_user table */
    silo_user_id UUID NOT NULL,

    /*
     * A 4096 bit RSA key without comment encodes to 726 ASCII characters.
     * A (256 bit) Ed25519 key w/o comment encodes to 82 ASCII characters.
     */
    public_key STRING(1023) NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_ssh_key_by_silo_user ON omicron.public.ssh_key (
    silo_user_id,
    name
) WHERE
    time_deleted IS NULL;

/**
 * Represents the SSH keys copied to an instance at create time by cloud-init.
 * Entries are added here when an instance is created (with configured SSH keys)
 * and removed when the instance is destroyed.
 *
 * TODO: Should this have time created / time deleted
 */
CREATE TABLE IF NOT EXISTS omicron.public.instance_ssh_key (
    instance_id UUID NOT NULL,
    ssh_key_id UUID NOT NULL,
    PRIMARY KEY (instance_id, ssh_key_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.silo_quotas (
    silo_id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    cpus INT8 NOT NULL,
    memory_bytes INT8 NOT NULL,
    storage_bytes INT8 NOT NULL,

    CONSTRAINT cpus_not_negative CHECK (cpus >= 0),
    CONSTRAINT memory_not_negative CHECK (memory_bytes >= 0),
    CONSTRAINT storage_not_negative CHECK (storage_bytes >= 0)
);

/**
 * A view of the amount of provisioned and allocated (set by quotas) resources
 * on a given silo.
 */
CREATE VIEW IF NOT EXISTS omicron.public.silo_utilization
AS SELECT
    c.id AS silo_id,
    s.name AS silo_name,
    c.cpus_provisioned AS cpus_provisioned,
    c.ram_provisioned AS memory_provisioned,
    c.virtual_disk_bytes_provisioned AS storage_provisioned,
    q.cpus AS cpus_allocated,
    q.memory_bytes AS memory_allocated,
    q.storage_bytes AS storage_allocated,
    s.discoverable as silo_discoverable
FROM
    omicron.public.virtual_provisioning_collection AS c
    RIGHT JOIN omicron.public.silo_quotas AS q
    ON c.id = q.silo_id
    INNER JOIN omicron.public.silo AS s
    ON c.id = s.id
WHERE
    c.collection_type = 'Silo'
AND
    s.time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.silo_auth_settings (
    silo_id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,

    -- null means no max: users can tokens that never expire
    device_token_max_ttl_seconds INT8 CHECK (device_token_max_ttl_seconds > 0),
    agreement_text STRING(8192)
);

/*
 * Fleet-wide networking settings. Singleton row; see `db_metadata` for an
 * explanation of the singleton pattern.
 */
CREATE TABLE IF NOT EXISTS omicron.public.system_networking_settings (
    singleton BOOL NOT NULL PRIMARY KEY,

    -- When true, end users may opt in to jumbo frames (8500 byte MTU) on the
    -- primary interface of an instance. When false, the per-instance bit is
    -- ignored and ports are created with the default MTU.
    external_jumbo_frames_opt_in_enabled BOOL NOT NULL,

    CHECK (singleton = true)
);

INSERT INTO omicron.public.system_networking_settings (
    singleton,
    external_jumbo_frames_opt_in_enabled
) VALUES (
    TRUE, FALSE
) ON CONFLICT DO NOTHING;

/*
 * Projects
 */

CREATE TABLE IF NOT EXISTS omicron.public.project (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,

    /* child resource generation number, per RFD 192 */
    rcgen INT NOT NULL,

    /* Which silo this project belongs to */
    silo_id UUID NOT NULL /* foreign key into "silo" table */
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_project_by_silo ON omicron.public.project (
    silo_id,
    name
) WHERE
    time_deleted IS NULL;

/**
 * A view of the amount of provisioned resources on a given project.
 */
CREATE VIEW IF NOT EXISTS omicron.public.project_utilization
AS SELECT
    p.id AS project_id,
    s.silo_id AS silo_id,
    c.cpus_provisioned AS cpus_provisioned,
    c.ram_provisioned AS memory_provisioned,
    c.virtual_disk_bytes_provisioned AS storage_provisioned
FROM
    omicron.public.virtual_provisioning_collection AS c
    INNER JOIN omicron.public.project AS p
    ON c.id = p.id
    INNER JOIN omicron.public.silo_utilization AS s
    ON p.silo_id = s.silo_id
WHERE
    c.collection_type = 'Project'
    AND (
        s.silo_discoverable IS TRUE
            OR s.cpus_allocated > 0
            OR s.memory_allocated > 0
            OR s.storage_allocated > 0
    )
    AND p.time_deleted IS NULL;

/*
 * Instances
 */

CREATE TYPE IF NOT EXISTS omicron.public.instance_state_v2 AS ENUM (
    /* The instance exists in the DB but its create saga is still in flight. */
    'creating',

    /*
     * The instance has no active VMM. Corresponds to the "stopped" external
     * state.
     */
    'no_vmm',

    /* The instance's state is derived from its active VMM's state. */
    'vmm',

    /* Something bad happened while trying to interact with the instance. */
    'failed',

    /* The instance has been destroyed. */
    'destroyed',

    /*
     * The instance has no active VMM due to a sled being evacutated.
     * Corresponds to the "rebooting" external state.
     */
    'sled_evacuating'
);

CREATE TYPE IF NOT EXISTS omicron.public.vmm_state AS ENUM (
    /*
     * The VMM is known to Nexus, but may not yet exist on a sled.
     *
     * VMM records are always inserted into the database in this state, and
     * then transition to 'starting' or 'migrating' once a sled-agent reports
     * that the VMM has been registered.
     */
    'creating',
    'starting',
    'running',
    'stopping',
    'stopped',
    'rebooting',
    'migrating',
    'failed',
    'destroyed',
    'saga_unwound',

    /*
     * The start or migrate saga that created this VMM either is unwinding or
     * *should* be unwinding, and the VMM either has not yet been registered
     * with the sled-agent or be unregistered shortly by the unwinding saga
     * that created it.
     *
     * When a VMM is in this state, it is not guaranteed to be registered with
     * the sled-agent. Attempting to act on an instance with a "cancelling"
     * active VMM should not result in a request to the sled-agent, and the VMM
     * should not be health-checked, because it either does not exist or will
     * not exist shortly.
     *
     * An in-progress `instance_start` saga which has not yet transitioned the
     * VMM's state from "creating" to "starting" may be cancelled by changing
     * the state from "creating" to "cancelling",  provided the state generation
     * has not changed since the VMM was observed to be "creating".
     *
     * Instances whose active VMMs are "cancelling" will appear as "stopping" in
     * the external API.
     */
    'cancelling'
);

CREATE TYPE IF NOT EXISTS omicron.public.instance_auto_restart AS ENUM (
    /*
     * The instance should not, under any circumstances, be automatically
     * rebooted by the control plane.
     */
    'never',
    /*
     * If this instance is running and unexpectedly fails (e.g. due to a host
     * software crash or unexpected host reboot), the control plane will make a
     * best-effort attempt to restart it. The control plane may choose not to
     * restart the instance to preserve the overall availability of the system.
     */
     'best_effort'
);

CREATE TYPE IF NOT EXISTS omicron.public.instance_cpu_platform AS ENUM (
  'amd_milan',
  'amd_turin',
  'amd_turin_v2',
  'amd_turin_v3'
);

CREATE TYPE IF NOT EXISTS omicron.public.instance_virtual_platform AS ENUM (
  'generic_v0_p0',
  'generic_v0_latest',
  'generic_v1_p0',
  'generic_v1_p1',
  'generic_v1_latest'
);

/*
 * Represents the *desired* state of an instance, as requested by the user.
 */
CREATE TYPE IF NOT EXISTS omicron.public.instance_intended_state AS ENUM (
    /* The instance should be running. */
    'running',

    /* The instance was asked to stop by an API request. */
    'stopped',

    /* The guest OS shut down the virtual machine.
     *
     * This is distinct from the 'stopped' intent, which represents a stop
     * requested by the API.
     */
    'guest_shutdown',

    /* The instance should be destroyed. */
    'destroyed'
);

/*
 * Represents the method by which an instance VM should be stopped.
 */
CREATE TYPE IF NOT EXISTS omicron.public.instance_shutdown_action AS ENUM (
    /* Terminate the instance immediately, without giving the guest warning */
    'hard_off',
    /* Send the ACPI fixed power button signal, giving the VM guest up to a
     * configured timeout to shut itself down gracefully. */
    'power_button'
);

/*
 * TODO consider how we want to manage multiple sagas operating on the same
 * Instance -- e.g., reboot concurrent with destroy or concurrent reboots or the
 * like.  Or changing # of CPUs or memory size.
 */
CREATE TABLE IF NOT EXISTS omicron.public.instance (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    /* This is redundant for Instances, but we keep it here for consistency. */
    time_deleted TIMESTAMPTZ,

    /* Every Instance is in exactly one Project at a time. */
    project_id UUID NOT NULL,

    /* user data for instance initialization systems (e.g. cloud-init) */
    user_data BYTES NOT NULL,

    /* The last-updated time and generation for the instance's state. */
    time_state_updated TIMESTAMPTZ NOT NULL,
    state_generation INT NOT NULL,

    /* FK into `vmm` for the Propolis server that's backing this instance. */
    active_propolis_id UUID,

    /* FK into `vmm` for the migration target Propolis server, if one exists. */
    target_propolis_id UUID,

    /* Identifies any ongoing migration for this instance. */
    migration_id UUID,

    /* Instance configuration */
    ncpus INT NOT NULL,
    memory INT NOT NULL,
    hostname STRING(63) NOT NULL,

    /* ID of the instance update saga that has locked this instance for
     * updating, if one exists. */
    updater_id UUID,

    /* Generation of the instance updater lock */
    updater_gen INT NOT NULL DEFAULT 0,

    /*
     * The internal instance state. If this is 'vmm', the externally-visible
     * instance state is derived from its active VMM's state. This column is
     * distant from its generation number and update time because it is
     * deleted and recreated by the schema upgrade process; see the
     * `separate-instance-and-vmm-states` schema change for details.
     */
    state omicron.public.instance_state_v2 NOT NULL,

    /*
     * The time of the most recent auto-restart attempt, or NULL if the control
     * plane has never attempted to automatically restart this instance.
     */
    time_last_auto_restarted TIMESTAMPTZ,

    /*
     * What failures should result in an instance being automatically restarted
     * by the control plane.
     */
    auto_restart_policy omicron.public.instance_auto_restart,
    /*
     * The cooldown period that must elapse between consecutive auto restart
     * attempts. If this is NULL, no cooldown period is explicitly configured
     * for this instance, and the default cooldown period should be used.
     */
     auto_restart_cooldown INTERVAL,

    /*
     * Which disk, if any, is the one this instance should be directed to boot
     * from. With a boot device selected, guest OSes cannot configure their
     * boot policy for future boots, so also permit NULL to indicate a guest
     * does not want our policy, and instead should be permitted control over
     * its boot-time fates.
     */
    boot_disk_id UUID,

    /*
     * The intended state of the instance, as requested by the user.
     *
     * This may differ from its current state, and is used to determine what
     * action should be taken when the instance's VMM state changes.
     *
     * Note: This field's `guest_shutdown` enum variant is used when the
     * guest OS *independently* shuts itself down while the control plane's
     * intent was 'running'. If an ACPI shutdown is performed by way of the
     * instance's `shutdown_policy_action`, the intended state is `stopped`.
     */
    intended_state omicron.public.instance_intended_state NOT NULL,

    /*
     * The required CPU platform for this instance. If set, the instance's VMs
     * may see additional features present in that platform, but in exchange
     * they may only run on sleds whose CPUs support all of those features.
     *
     * If this is NULL, the control plane ignores CPU constraints when selecting
     * a sled for this instance. Then, once it has selected a sled, it supplies
     * a "lowest common denominator" CPU platform that is compatible with that
     * sled to maximize the number of sleds the VM can migrate to.
     */
    cpu_platform omicron.public.instance_cpu_platform,

    /*
     * When set this instance has opted in to jumbo frames (8500 byte MTU)
     * on its primary OPTE interface. The effective MTU also depends on the
     * fleet-wide setting in `system_networking_settings`; if that flag is off,
     * the OPTE port is created with the default MTU regardless of this column.
     * Changes to this column only take effect on the next instance restart.
     */
    enable_jumbo_frames BOOL NOT NULL,

    /*
     * When shutdown_policy_action is 'power_button', this represents the time
     * in seconds (the unit of `INTERVAL(0)`) propolis will wait for the guest
     * to power itself down after sending it the power button event, before
     * forcefully terminating it. Must be NULL if the action is 'hard_off'.
     */
    shutdown_policy_timeout INTERVAL(0),

    /*
     * The means by which to stop the instance.
     */
    shutdown_policy_action omicron.public.instance_shutdown_action NOT NULL,

    /*
     * A selector for the required virtual platform for this instance.
     *
     * This can select either a specific VMM virtual platform, or specify how
     * one should be selected when a virtual machine for this instance is
     * created.
     */
    virtual_platform omicron.public.instance_virtual_platform NOT NULL,

    CONSTRAINT vmm_iff_active_propolis CHECK (
        ((state = 'vmm') AND (active_propolis_id IS NOT NULL)) OR
        ((state != 'vmm') AND (active_propolis_id IS NULL))
    ),
    CONSTRAINT shutdown_policy_valid CHECK (
        (
            (shutdown_policy_action = 'power_button')
            AND (shutdown_policy_timeout IS NOT NULL)
            AND (shutdown_policy_timeout >= INTERVAL '1' SECOND)
            AND (shutdown_policy_timeout <= INTERVAL '900' SECOND)
        ) OR (
            (shutdown_policy_action = 'hard_off')
            AND (shutdown_policy_timeout IS NULL)
        )
    )
);

-- Names for instances within a project should be unique
CREATE UNIQUE INDEX IF NOT EXISTS lookup_instance_by_project ON omicron.public.instance (
    project_id,
    name
) WHERE
    time_deleted IS NULL;

-- Many control plane operations wish to select all the instances in particular
-- states.
CREATE INDEX IF NOT EXISTS lookup_instance_by_state
ON
    omicron.public.instance (state)
WHERE
    time_deleted IS NULL;

/*
 * A special view of an instance provided to operators for insights into what's running
 * on a sled.
 *
 * This view requires the VMM table, which doesn't exist yet, so create a
 * "placeholder" view here and replace it with the full view once the table is
 * defined. See the README for more context.
 */

CREATE VIEW IF NOT EXISTS omicron.public.sled_instance
AS SELECT
    instance.id
FROM
    omicron.public.instance AS instance
WHERE
    instance.time_deleted IS NULL;

/*
 * Guest-Visible, Virtual Disks
 */

/*
 * TODO The Rust enum to which this type is converted
 * carries data in some of its variants, such as the UUID
 * of the instance to which a disk is attached.
 *
 * This makes the conversion to/from this enum type here much
 * more difficult, since we need a way to manage that data
 * coherently.
 *
 * See <https://github.com/oxidecomputer/omicron/issues/312>.
 */
-- CREATE TYPE omicron.public.DiskState AS ENUM (
--     'creating',
--     'detached',
--     'attaching',
--     'attached',
--     'detaching',
--     'destroyed',
--     'faulted'
-- );

CREATE TYPE IF NOT EXISTS omicron.public.block_size AS ENUM (
  '512',
  '2048',
  '4096'
);

CREATE TYPE IF NOT EXISTS omicron.public.disk_type AS ENUM (
  'crucible',
  'local_storage'
);

CREATE TABLE IF NOT EXISTS omicron.public.disk (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    /* This is redundant for Disks, but we keep it here for consistency. */
    time_deleted TIMESTAMPTZ,

    /* child resource generation number, per RFD 192 */
    rcgen INT NOT NULL,

    /* Every Disk is in exactly one Project at a time. */
    project_id UUID NOT NULL,

    /* Runtime state */
    -- disk_state omicron.public.DiskState NOT NULL, /* TODO see above */
    disk_state STRING(32) NOT NULL,
    /*
     * Every Disk may be attaching to, attached to, or detaching from at most
     * one Instance at a time.
     */
    attach_instance_id UUID,
    state_generation INT NOT NULL,
    slot INT2 CHECK (slot >= 0 AND slot < 12),
    time_state_updated TIMESTAMPTZ NOT NULL,

    /* Disk configuration */
    size_bytes INT NOT NULL,
    block_size omicron.public.block_size NOT NULL,

    disk_type omicron.public.disk_type NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_disk_by_project ON omicron.public.disk (
    project_id,
    name
) WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_disk_by_instance ON omicron.public.disk (
    attach_instance_id,
    id
) WHERE
    time_deleted IS NULL AND attach_instance_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_deleted_disk ON omicron.public.disk (
    id
) WHERE
    time_deleted IS NOT NULL;

CREATE TABLE IF NOT EXISTS omicron.public.disk_type_crucible (
    disk_id UUID PRIMARY KEY,

    /* Every Crucible disk consists of a root volume */
    volume_id UUID NOT NULL,

    origin_snapshot UUID,
    origin_image UUID,

    pantry_address TEXT,

    read_only BOOL NOT NULL
);

/* Multiple disks cannot share volumes */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_disk_by_volume_id ON omicron.public.disk_type_crucible (
    volume_id
);

CREATE TABLE IF NOT EXISTS omicron.public.image (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,

    silo_id UUID NOT NULL,
    project_id UUID,

    volume_id UUID NOT NULL,

    url STRING(8192),
    os STRING(64) NOT NULL,
    version STRING(64) NOT NULL,
    digest TEXT,
    block_size omicron.public.block_size NOT NULL,
    size_bytes INT NOT NULL
);

CREATE VIEW IF NOT EXISTS omicron.public.project_image AS
SELECT
    id,
    name,
    description,
    time_created,
    time_modified,
    time_deleted,
    silo_id,
    project_id,
    volume_id,
    url,
    os,
    version,
    digest,
    block_size,
    size_bytes
FROM
    omicron.public.image
WHERE
    project_id IS NOT NULL;

CREATE VIEW IF NOT EXISTS omicron.public.silo_image AS
SELECT
    id,
    name,
    description,
    time_created,
    time_modified,
    time_deleted,
    silo_id,
    volume_id,
    url,
    os,
    version,
    digest,
    block_size,
    size_bytes
FROM
    omicron.public.image
WHERE
    project_id IS NULL;

/* Index for silo images */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_image_by_silo on omicron.public.image (
    silo_id,
    name
) WHERE
    time_deleted is NULL AND
    project_id is NULL;

/* Index for project images */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_image_by_silo_and_project on omicron.public.image (
    silo_id,
    project_id,
    name
) WHERE
    time_deleted is NULL AND
    project_id is NOT NULL;

CREATE TYPE IF NOT EXISTS omicron.public.snapshot_state AS ENUM (
  'creating',
  'ready',
  'faulted',
  'destroyed'
);

CREATE TABLE IF NOT EXISTS omicron.public.snapshot (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,

    /* Every Snapshot is in exactly one Project at a time. */
    project_id UUID NOT NULL,

    /* Every Snapshot originated from a single disk */
    disk_id UUID NOT NULL,

    /* Every Snapshot consists of a root volume */
    volume_id UUID NOT NULL,

    /* Where will the scrubbed blocks eventually land? */
    destination_volume_id UUID NOT NULL,

    gen INT NOT NULL,
    state omicron.public.snapshot_state NOT NULL,
    block_size omicron.public.block_size NOT NULL,

    /* Disk configuration (from the time the snapshot was taken) */
    size_bytes INT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_snapshot_by_project
    ON omicron.public.snapshot (
        project_id,
        name
    ) WHERE
        time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_snapshot_by_destination_volume_id
    ON omicron.public.snapshot ( destination_volume_id );

CREATE INDEX IF NOT EXISTS lookup_snapshot_by_volume_id
    ON omicron.public.snapshot ( volume_id );

/*
 * Oximeter collector servers.
 */
CREATE TABLE IF NOT EXISTS omicron.public.oximeter (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    ip INET NOT NULL,
    port INT4 CHECK (port BETWEEN 0 AND 65535) NOT NULL,
    time_expunged TIMESTAMPTZ
);

/*
 * The query Nexus runs to choose an Oximeter instance for new metric producers
 * involves listing the non-expunged instances sorted by ID, which would require
 * a full table scan without this index.
 */
CREATE UNIQUE INDEX IF NOT EXISTS list_non_expunged_oximeter ON omicron.public.oximeter (
    id
) WHERE
    time_expunged IS NULL;

/*
 * The kind of metric producer each record corresponds to.
 */
CREATE TYPE IF NOT EXISTS omicron.public.producer_kind AS ENUM (
    -- A sled agent for an entry in the sled table.
    'sled_agent',
    -- A service in a blueprint (typically the current target blueprint, but it
    -- may reference a prior blueprint if the service is in the process of being
    -- removed).
    'service',
    -- A Propolis VMM for an instance in the omicron.public.instance table
    'instance',
    -- A management gateway service on a scrimlet.
    'management_gateway'
);

/*
 * Information about registered metric producers.
 */
CREATE TABLE IF NOT EXISTS omicron.public.metric_producer (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    kind omicron.public.producer_kind NOT NULL,
    ip INET NOT NULL,
    port INT4 CHECK (port BETWEEN 0 AND 65535) NOT NULL,
    interval FLOAT NOT NULL,
    /* Oximeter collector instance to which this metric producer is assigned. */
    oximeter_id UUID NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_producer_by_oximeter ON omicron.public.metric_producer (
    oximeter_id,
    id
);

CREATE INDEX IF NOT EXISTS lookup_producer_by_time_modified ON omicron.public.metric_producer (
    time_modified
);

/*
 * VPCs and networking primitives
 */


CREATE TABLE IF NOT EXISTS omicron.public.vpc (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,
    project_id UUID NOT NULL,
    system_router_id UUID NOT NULL,
    dns_name STRING(63) NOT NULL,

    /*
     * The Geneve Virtual Network Identifier for this VPC. Note that this is a
     * 24-bit unsigned value, properties which are checked in the application,
     * not the database.
     */
    vni INT4 NOT NULL,

    /* The IPv6 prefix allocated to subnets. */
    ipv6_prefix INET NOT NULL,

    /* Used to ensure that two requests do not concurrently modify the
       VPC's firewall */
    firewall_gen INT NOT NULL,

    /* Child-resource generation number for VPC Subnets. */
    subnet_gen INT8 NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_vpc_by_project ON omicron.public.vpc (
    project_id,
    name
) WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_vpc_by_vni ON omicron.public.vpc (
    vni
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.vpc_subnet (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,
    vpc_id UUID NOT NULL,
    /* Child resource creation generation number */
    rcgen INT8 NOT NULL,
    ipv4_block INET NOT NULL,
    ipv6_block INET NOT NULL,
    /* nullable FK to the `vpc_router` table. */
    custom_router_id UUID
);

/* Subnet and network interface names are unique per VPC, not project */
CREATE UNIQUE INDEX IF NOT EXISTS vpc_subnet_vpc_id_name_key ON omicron.public.vpc_subnet (
    vpc_id,
    name
) WHERE
    time_deleted IS NULL;

/* The kind of network interface. */
CREATE TYPE IF NOT EXISTS omicron.public.network_interface_kind AS ENUM (
    /* An interface attached to a guest instance. */
    'instance',

    /* An interface attached to a service. */
    'service',
    'probe'
);

CREATE TABLE IF NOT EXISTS omicron.public.network_interface (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,

    /* The kind of network interface, e.g., instance */
    kind omicron.public.network_interface_kind NOT NULL,

    /*
     * FK into the parent resource of this interface (e.g. Instance, Service)
     * as determined by the `kind`.
     */
    parent_id UUID NOT NULL,

    /* FK into VPC table */
    vpc_id UUID NOT NULL,
    /* FK into VPCSubnet table. */
    subnet_id UUID NOT NULL,

    /*
     * The EUI-48 MAC address of the guest interface.
     *
     * Note that we use the bytes of a 64-bit integer, in big-endian byte order
     * to represent the MAC.
     */
    mac INT8 NOT NULL,

    /* The private VPC IPv4 address of the interface.
     *
     * At least one of the IPv4 and IPv6 addresses must be specified.
     *
     * NOTE: Despite the name, this is in fact the IPv4 address. We've kept the
     * original name `ip` since renaming columns idempotently is difficult in
     * CRDB right now.
     */
    ip INET,

    /*
     * Limited to 8 NICs per instance. This value must be kept in sync with
     * `nexus_db_model::MAX_NICS_PER_INSTANCE`.
     */
    slot INT2 NOT NULL CHECK (slot >= 0 AND slot < 8),

    /* True if this interface is the primary interface.
     *
     * The primary interface appears in DNS and its addresses are used for external
     * connectivity.
     */
    is_primary BOOL NOT NULL,

    /*
     * A supplementary list of IPv4 addresses/CIDR blocks which a NIC is
     * *allowed* to send/receive traffic on, in addition to its
     * assigned address.
     *
     * NOTE: Despite the name, these are always IPv4 networks or addresses.
     * We've kept the original name since renaming columns idempotently is difficult
     * in CRDB right now.
     */
    transit_ips INET[] NOT NULL DEFAULT ARRAY[],

    /* The private VPC IPv6 address of the interface.
     *
     * At least one of the IPv4 and IPv6 addresses must be specified.
     */
    ipv6 INET,

    /*
     * A supplementary list of IPv6 addresses/CIDR blocks which a NIC is
     * *allowed* to send/receive traffic on, in addition to its
     * assigned address.
     */
    transit_ips_v6 INET[] NOT NULL DEFAULT ARRAY[],

    /* Constraint ensuring we have at least one IP address from either family.
     * Both may be specified.
     */
    CONSTRAINT at_least_one_ip_address CHECK (
        ip IS NOT NULL OR ipv6 IS NOT NULL
    ),

    /* Constraint ensuring that if we have transit IPs of a specific version, we
     * also have a corresponding IP address.
     */
    CONSTRAINT transit_ips_require_ip_address CHECK (
        (array_length(transit_ips, 1) = 0 OR ip IS NOT NULL) AND
        (array_length(transit_ips_v6, 1) = 0 OR ipv6 IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS instance_network_interface_mac
    ON omicron.public.network_interface (mac) STORING (time_deleted);

/* A view of the network_interface table for just instance-kind records. */
CREATE VIEW IF NOT EXISTS omicron.public.instance_network_interface AS
SELECT
    id,
    name,
    description,
    time_created,
    time_modified,
    time_deleted,
    parent_id AS instance_id,
    vpc_id,
    subnet_id,
    mac,
    ip AS ipv4,
    ipv6,
    slot,
    is_primary,
    transit_ips as transit_ips_v4,
    transit_ips_v6
FROM
    omicron.public.network_interface
WHERE
    kind = 'instance';

/* A view of the network_interface table for just service-kind records. */
CREATE VIEW IF NOT EXISTS omicron.public.service_network_interface AS
SELECT
    id,
    name,
    description,
    time_created,
    time_modified,
    time_deleted,
    parent_id AS service_id,
    vpc_id,
    subnet_id,
    mac,
    ip AS ipv4,
    ipv6,
    slot,
    is_primary
FROM
    omicron.public.network_interface
WHERE
    kind = 'service';

/* TODO-completeness

 * We currently have a NetworkInterface table with the IP and MAC addresses inline.
 * Eventually, we'll probably want to move these to their own tables, and
 * refer to them here, most notably to support multiple IPs per NIC, as well
 * as moving IPs between NICs on different instances, etc.
 */

/* Ensure we do not assign the same addresses twice within a subnet */
CREATE UNIQUE INDEX IF NOT EXISTS network_interface_subnet_id_ipv4_key ON omicron.public.network_interface (
    subnet_id,
    ip
) WHERE
    time_deleted IS NULL AND ip IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS network_interface_subnet_id_ipv6_key ON omicron.public.network_interface (
    subnet_id,
    ipv6
) WHERE
    time_deleted IS NULL AND ipv6 IS NOT NULL;

/* Ensure we do not assign the same MAC twice within a VPC
 * See RFD174's discussion on the scope of virtual MACs
 */
CREATE UNIQUE INDEX IF NOT EXISTS network_interface_vpc_id_mac_key ON omicron.public.network_interface (
    vpc_id,
    mac
) WHERE
    time_deleted IS NULL;

/*
 * Index used to verify that all interfaces for a resource (e.g. Instance,
 * Service) are contained within a single VPC, and that all interfaces are
 * in unique VPC Subnets.
 *
 * This is also used to quickly find the primary interface since
 * we store the `is_primary` column. Such queries are mostly used
 * when setting a new primary interface.
 */
CREATE UNIQUE INDEX IF NOT EXISTS network_interface_parent_id_name_kind_key ON omicron.public.network_interface (
    parent_id,
    name,
    kind
)
STORING (vpc_id, subnet_id, is_primary)
WHERE
    time_deleted IS NULL;

/*
 * Index used to verify that all interfaces for a resource (e.g. Instance,
 * Service) have unique slots.
 */
CREATE UNIQUE INDEX IF NOT EXISTS network_interface_parent_id_slot_key ON omicron.public.network_interface (
    parent_id,
    slot
)
WHERE
    time_deleted IS NULL;

/*
 * Index used to look up NIC details by its parent ID.
 */
CREATE INDEX IF NOT EXISTS network_interface_by_parent
ON omicron.public.network_interface (parent_id)
STORING (name, kind, vpc_id, subnet_id, mac, ip, ipv6, slot);

/*
 * Index used to select details needed to build the
 * virtual-to-physical mappings quickly.
 */
CREATE INDEX IF NOT EXISTS v2p_mapping_details
ON omicron.public.network_interface (
  time_deleted, kind, subnet_id, vpc_id, parent_id
) STORING (mac, ip, ipv6);

CREATE TYPE IF NOT EXISTS omicron.public.vpc_firewall_rule_status AS ENUM (
    'disabled',
    'enabled'
);

CREATE TYPE IF NOT EXISTS omicron.public.vpc_firewall_rule_direction AS ENUM (
    'inbound',
    'outbound'
);

CREATE TYPE IF NOT EXISTS omicron.public.vpc_firewall_rule_action AS ENUM (
    'allow',
    'deny'
);

CREATE TABLE IF NOT EXISTS omicron.public.vpc_firewall_rule (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,

    vpc_id UUID NOT NULL,
    status omicron.public.vpc_firewall_rule_status NOT NULL,
    direction omicron.public.vpc_firewall_rule_direction NOT NULL,
    /* Array of targets. 128 was picked to include plenty of space for
       a tag, colon, and resource identifier. */
    targets STRING(128)[] NOT NULL,
    /* Also an array of targets */
    filter_hosts STRING(128)[],
    filter_ports STRING(11)[],
    action omicron.public.vpc_firewall_rule_action NOT NULL,
    priority INT4 CHECK (priority BETWEEN 0 AND 65535) NOT NULL,
    filter_protocols STRING(32)[]
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_firewall_by_vpc ON omicron.public.vpc_firewall_rule (
    vpc_id,
    name
) WHERE
    time_deleted IS NULL;

CREATE TYPE IF NOT EXISTS omicron.public.vpc_router_kind AS ENUM (
    'system',
    'custom'
);

CREATE TABLE IF NOT EXISTS omicron.public.vpc_router (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,
    kind omicron.public.vpc_router_kind NOT NULL,
    vpc_id UUID NOT NULL,
    rcgen INT NOT NULL,
    /*
     * version information used to trigger VPC router RPW.
     * this is sensitive to CRUD on named resources beyond
     * routers e.g. instances, subnets, ...
     */
    resolved_version INT NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_router_by_vpc ON omicron.public.vpc_router (
    vpc_id,
    name
) WHERE
    time_deleted IS NULL;

/* Index used to accelerate vpc_increment_rpw_version and list. */
CREATE INDEX IF NOT EXISTS lookup_routers_in_vpc ON omicron.public.vpc_router (
    vpc_id
) WHERE
    time_deleted IS NULL;

CREATE TYPE IF NOT EXISTS omicron.public.router_route_kind AS ENUM (
    'default',
    'vpc_subnet',
    'vpc_peering',
    'custom'
);

CREATE TABLE IF NOT EXISTS omicron.public.router_route (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    /* Indicates that the object has been deleted */
    time_deleted TIMESTAMPTZ,

    /* FK to the `vpc_router` table. */
    vpc_router_id UUID NOT NULL,
    kind omicron.public.router_route_kind NOT NULL,
    target STRING(128) NOT NULL,
    destination STRING(128) NOT NULL,

    /* FK to the `vpc_subnet` table. See constraints below */
    vpc_subnet_id UUID,

    /*
     * Only nullable if this is rule is not, in-fact, virtual and tightly coupled to a
     * linked item. Today, these are 'vpc_subnet' rules and their parent subnets.
     * 'vpc_peering' routes may also fall into this category in future.
     *
     * User-created/modifiable routes must have this field as NULL.
     */
    CONSTRAINT non_null_vpc_subnet CHECK (
        (kind = 'vpc_subnet' AND vpc_subnet_id IS NOT NULL) OR
        (kind != 'vpc_subnet' AND vpc_subnet_id IS NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_route_by_router ON omicron.public.router_route (
    vpc_router_id,
    name
) WHERE
    time_deleted IS NULL;

-- Enforce uniqueness of 'vpc_subnet' routes on parent (and help add/delete).
CREATE UNIQUE INDEX IF NOT EXISTS lookup_subnet_route_by_id ON omicron.public.router_route (
    vpc_subnet_id
) WHERE
    time_deleted IS NULL AND kind = 'vpc_subnet';

CREATE TABLE IF NOT EXISTS omicron.public.internet_gateway (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    vpc_id UUID NOT NULL,
    rcgen INT NOT NULL,
    resolved_version INT NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_internet_gateway_by_vpc ON omicron.public.internet_gateway (
    vpc_id,
    name
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.internet_gateway_ip_pool (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    internet_gateway_id UUID NOT NULL,
    ip_pool_id UUID NOT NULL
);

CREATE INDEX IF NOT EXISTS lookup_internet_gateway_ip_pool_by_igw_id ON omicron.public.internet_gateway_ip_pool (
    internet_gateway_id
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.internet_gateway_ip_address (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    internet_gateway_id UUID NOT NULL,
    address INET NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_internet_gateway_ip_address_by_igw_id ON omicron.public.internet_gateway_ip_address (
    internet_gateway_id
) WHERE
    time_deleted IS NULL;

/* The IP version of an IP address. */
CREATE TYPE IF NOT EXISTS omicron.public.ip_version AS ENUM (
    'v4',
    'v6'
);


/* Indicates what an IP Pool is assigned to. */
CREATE TYPE IF NOT EXISTS omicron.public.ip_pool_assignment AS ENUM (
    'silos',
    'system_services'
);

/*
 * IP pool types for unicast vs multicast pools
 */
CREATE TYPE IF NOT EXISTS omicron.public.ip_pool_type AS ENUM (
    'unicast',
    'multicast'
);

/*
 * An IP Pool, a collection of zero or more IP ranges for external IPs.
 */
CREATE TABLE IF NOT EXISTS omicron.public.ip_pool (
    /* Resource identity metadata */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* The collection's child-resource generation number */
    rcgen INT8 NOT NULL,

    /* The IP version of the ranges contained in this pool. */
    ip_version omicron.public.ip_version NOT NULL,

    /* Pool type for unicast (default) vs multicast pools. */
    pool_type omicron.public.ip_pool_type NOT NULL DEFAULT 'unicast',

    /* Indicates what the IP Pool is assigned to. */
    assignment omicron.public.ip_pool_assignment NOT NULL
);

/*
 * Index ensuring uniqueness of IP Pool names, globally.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_pool_by_name ON omicron.public.ip_pool (
    name
) WHERE
    time_deleted IS NULL;

/*
 * Index on pool type for efficient filtering of unicast vs multicast pools.
 */
CREATE INDEX IF NOT EXISTS lookup_ip_pool_by_type ON omicron.public.ip_pool (
    pool_type
) WHERE
    time_deleted IS NULL;

/*
 * The external services whose external addresses are drawn from IP pools.
 */
CREATE TYPE IF NOT EXISTS omicron.public.external_service_kind AS ENUM (
    'nexus',
    'boundary_ntp',
    'external_dns'
);

/*
 * Join table assigning IP pools to external services.
 *
 * This represents the operator's intent about which pools should be used for
 * those services, but we're intentionally not specifying the semantics yet
 * (e.g., an assignment means we MUST use an IP from the pool, vs MAY do so).
 * We'll flesh that out per-service as needed during implementation.
 */
CREATE TABLE IF NOT EXISTS omicron.public.external_service_ip_pool (
    service omicron.public.external_service_kind NOT NULL,
    ip_pool_id UUID NOT NULL,
    -- Most commonly want to look up per-service first, e.g., during blueprint
    -- planning
    PRIMARY KEY (service, ip_pool_id)
);

/*
 * Index supporting fast lookup of a pool, e.g. to list services assigned to it.
 * Also used when deleting the actual `ip_pool` row, failing the query if it's
 * still assigned to anything.
 */
CREATE INDEX IF NOT EXISTS external_service_ip_pool_by_ip_pool_id ON omicron.public.external_service_ip_pool (
    ip_pool_id
);

-- The order here is most-specific first, and it matters because we use this
-- fact to select the most specific default in the case where there is both a
-- silo default and a fleet default. If we were to add a project type, it should
-- be added before silo.
CREATE TYPE IF NOT EXISTS omicron.public.ip_pool_resource_type AS ENUM (
    'silo'
);

-- join table associating IP pools with resources like fleet or silo
CREATE TABLE IF NOT EXISTS omicron.public.ip_pool_resource (
    ip_pool_id UUID NOT NULL,
    resource_type omicron.public.ip_pool_resource_type NOT NULL,
    resource_id UUID NOT NULL,
    is_default BOOL NOT NULL,
    -- Denormalized from ip_pool for efficient default pool lookups
    pool_type omicron.public.ip_pool_type NOT NULL,
    ip_version omicron.public.ip_version NOT NULL,
    -- TODO: timestamps for soft deletes?

    -- resource_type is redundant because resource IDs are globally unique, but
    -- logically it belongs here
    PRIMARY KEY (ip_pool_id, resource_type, resource_id)
);

-- One default pool per (resource, pool_type, ip_version) combination
-- Allows silos to have separate default pools for each IP version and pool type
CREATE UNIQUE INDEX IF NOT EXISTS one_default_ip_pool_per_resource_type_version ON omicron.public.ip_pool_resource (
    resource_id,
    pool_type,
    ip_version
) where
    is_default = true;

-- created solely to prevent a table scan when we delete links on silo delete
CREATE INDEX IF NOT EXISTS ip_pool_resource_id ON omicron.public.ip_pool_resource (
    resource_id
);

CREATE INDEX IF NOT EXISTS ip_pool_resource_ip_pool_id ON omicron.public.ip_pool_resource (
    ip_pool_id
);

/*
 * IP Pools are made up of a set of IP ranges, which are start/stop addresses.
 * Note that these need not be CIDR blocks or well-behaved subnets with a
 * specific netmask.
 */
CREATE TABLE IF NOT EXISTS omicron.public.ip_pool_range (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    first_address INET NOT NULL,
    /* The range is inclusive of the last address. */
    last_address INET NOT NULL,
    /* FK into the `ip_pool` table. */
    ip_pool_id UUID NOT NULL,
    /* Tracks child resources, IP addresses allocated out of this range. */
    rcgen INT8 NOT NULL,

    /* Ensure first address is not greater than last address */
    CONSTRAINT check_address_order CHECK (first_address <= last_address)
);

/*
 * These help Nexus enforce that the ranges within an IP Pool do not overlap
 * with any other ranges. See `nexus/src/db/queries/ip_pool.rs` for the actual
 * query which does that.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_pool_range_by_first_address ON omicron.public.ip_pool_range (
    first_address
)
STORING (last_address)
WHERE time_deleted IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS lookup_pool_range_by_last_address ON omicron.public.ip_pool_range (
    last_address
)
STORING (first_address)
WHERE time_deleted IS NULL;

/*
 * Index to support efficient lookups of ip_pool_range rows by ip_pool_id.
 *
 * This index benefits several important queries:
 * - ip_pool_fetch_containing_address: finds pools containing a specific IP
 * - ip_pool_delete: checks for remaining ranges before pool deletion
 * - ip_pool_list_ranges_batched_on_connection: lists all ranges in a pool
 * - ip_pools_fetch_ssm_multicast_pool / ip_pools_fetch_asm_multicast_pool:
 *   joins ip_pool_range to ip_pool for multicast pool lookups
 *
 * The STORING clause includes first_address and last_address because these
 * columns are commonly filtered or selected alongside ip_pool_id, allowing
 * the query to be satisfied entirely from the index without an additional
 * lookup to the primary table.
 */
CREATE INDEX IF NOT EXISTS ip_pool_range_by_pool_id ON omicron.public.ip_pool_range (
    ip_pool_id
) STORING (first_address, last_address)
WHERE time_deleted IS NULL;

/* The kind of external IP address. */
CREATE TYPE IF NOT EXISTS omicron.public.ip_kind AS ENUM (
    /*
     * Source NAT provided to all guests by default or for services that
     * only require outbound external connectivity.
     */
    'snat',

    /*
     * An ephemeral IP is a fixed, known address whose lifetime is the same as
     * the instance to which it is attached.
     * Not valid for services.
     */
    'ephemeral',

    /*
     * A floating IP is an independent, named API resource that can be assigned
     * to an instance or service.
     */
    'floating'
);

CREATE TYPE IF NOT EXISTS omicron.public.ip_attach_state AS ENUM (
    'detached',
    'attached',
    'detaching',
    'attaching'
);

/*
 * External IP addresses used for guest instances and externally-facing
 * services.
 */
CREATE TABLE IF NOT EXISTS omicron.public.external_ip (
    /* Identity metadata */
    id UUID PRIMARY KEY,

    /* Name for floating IPs. See the constraints below. */
    name STRING(63),

    /* Description for floating IPs. See the constraints below. */
    description STRING(512),

    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* FK to the `ip_pool` table. */
    ip_pool_id UUID NOT NULL,

    /* FK to the `ip_pool_range` table. */
    ip_pool_range_id UUID NOT NULL,

    /* True if this IP is associated with a service rather than an instance. */
    is_service BOOL NOT NULL,

    /* FK to the `instance` or `service` table. See constraints below. */
    parent_id UUID,

    /* The kind of external address, e.g., ephemeral. */
    kind omicron.public.ip_kind NOT NULL,

    /* The actual external IP address. */
    ip INET NOT NULL,

    /* The first port in the allowed range, inclusive. */
    first_port INT4 NOT NULL,

    /* The last port in the allowed range, also inclusive. */
    last_port INT4 NOT NULL,

    /* FK to the `project` table. */
    project_id UUID,

    /* State of this IP with regard to instance attach/detach
     * operations. This is mainly used to prevent concurrent use
     * across sagas and allow rollback to correct state.
     */
    state omicron.public.ip_attach_state NOT NULL,

    is_probe BOOL NOT NULL DEFAULT false,

    /*
     * Names and descriptions are required for instance floating IPs,
     * and service IPs of any kind.
     */
    CONSTRAINT fips_and_services_need_names CHECK (
        (is_service = TRUE AND name IS NOT NULL) OR
        (is_service = FALSE AND kind != 'floating' AND name IS NULL) OR
        (is_service = FALSE AND kind = 'floating' AND name IS NOT NULL)
    ),
    CONSTRAINT fips_and_services_need_descriptions CHECK (
        (is_service = TRUE AND description IS NOT NULL) OR
        (is_service = FALSE AND kind != 'floating' AND description IS NULL) OR
        (is_service = FALSE AND kind = 'floating' AND description IS NOT NULL)
    ),

    /* Only floating IPs can be attached to a project, and
     * they must have a parent project if they are instance FIPs.
     */
    CONSTRAINT null_project_id CHECK (
        (kind = 'floating' AND is_service = FALSE AND project_id is NOT NULL) OR
        ((kind != 'floating' OR is_service = TRUE) AND project_id IS NULL)
    ),

    /*
     * Only nullable if this is a floating/ephemeral IP, which may exist not
     * attached to any instance or service yet. Ephemeral IPs should not generally
     * exist without parent instances/services, but need to temporarily exist in
     * this state for live attachment.
     */
    CONSTRAINT null_snat_parent_id CHECK (
        (kind != 'snat') OR (parent_id IS NOT NULL)
    ),

    /* Ephemeral IPs are not supported for services. */
    CONSTRAINT ephemeral_kind_service CHECK (
        (kind = 'ephemeral' AND is_service = FALSE) OR (kind != 'ephemeral')
    ),

    /*
     * (Not detached) => non-null parent_id.
     * This is not a two-way implication because SNAT IPs
     * cannot have a null parent_id.
     */
    CONSTRAINT detached_null_parent_id CHECK (
        (state = 'detached') OR (parent_id IS NOT NULL)
    )
);

/*
 * Index used to support quickly looking up children of the IP Pool range table,
 * when checking for allocated addresses during deletion. Note that this cannot
 * be unique, because SNAT addresses can share different port ranges of the same
 * IP address.
 */
CREATE INDEX IF NOT EXISTS external_ip_by_pool ON omicron.public.external_ip (
    ip_pool_id,
    ip_pool_range_id,
    ip
)
    WHERE time_deleted IS NULL;

/*
 * Index used to enforce uniqueness of external IPs
 *
 * NOTE: This relies on the uniqueness constraint of IP addresses across all
 * pools, _and_ on the fact that the number of ports assigned to each instance
 * is fixed at compile time.
 */
CREATE UNIQUE INDEX IF NOT EXISTS external_ip_unique ON omicron.public.external_ip (
    ip,
    first_port
)
    WHERE time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_external_ip_by_parent ON omicron.public.external_ip (
    parent_id,
    id
)
    WHERE parent_id IS NOT NULL AND time_deleted IS NULL;

/* Enforce a limit of one Ephemeral IP per IP version per instance.
   This allows dual-stack configurations with one IPv4 and one IPv6 ephemeral IP. */
CREATE UNIQUE INDEX IF NOT EXISTS one_ephemeral_ip_per_instance_per_version ON omicron.public.external_ip (
    parent_id,
    (family(ip::INET))
)
    WHERE kind = 'ephemeral' AND parent_id IS NOT NULL AND time_deleted IS NULL;

/* Enforce name-uniqueness of floating (service) IPs at fleet level. */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_floating_ip_by_name on omicron.public.external_ip (
    name
) WHERE
    kind = 'floating' AND
    time_deleted is NULL AND
    project_id is NULL;

/* Enforce name-uniqueness of floating IPs at project level. */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_floating_ip_by_name_and_project on omicron.public.external_ip (
    project_id,
    name
) WHERE
    kind = 'floating' AND
    time_deleted is NULL AND
    project_id is NOT NULL;

CREATE VIEW IF NOT EXISTS omicron.public.floating_ip AS
SELECT
    id,
    name,
    description,
    time_created,
    time_modified,
    time_deleted,
    ip_pool_id,
    ip_pool_range_id,
    is_service,
    parent_id,
    ip,
    project_id
FROM
    omicron.public.external_ip
WHERE
    omicron.public.external_ip.kind = 'floating' AND
    project_id IS NOT NULL;

/*******************************************************************/

/*
 * Subnet pools, members, and external subnets.
 */

CREATE TABLE IF NOT EXISTS omicron.public.subnet_pool (
    /* Resource identity metadata */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* The collection's child-resource generation number */
    rcgen INT8 NOT NULL,

    /* The IP version of the subnets contained in this pool. */
    ip_version omicron.public.ip_version NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS subnet_pool_name_key
ON omicron.public.subnet_pool (name)
WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.subnet_pool_member (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* FK into the `subnet_pool` table. */
    subnet_pool_id UUID NOT NULL,

    /* The actual IP subnet. */
    subnet INET NOT NULL,

    /*
     * Virtual computed columns with the first / last address in the subnet.
     *
     * These columns cannot be directly inserted, and we don't read them from
     * the database. They are only used in the secondary index below that helps
     * enforce that we have non-overlapping subnets in this table. That cannot
     * be done with an index just on the subnet column, since the check we need
     * isn't equality or ordering.
     */
    first_address INET AS (subnet & netmask(subnet)) VIRTUAL,
    last_address INET AS (
        /*
         * This bit-masking is performing the `network()` function, which
         * CockroachDB unfortunat lacks. We're or-ing the netmask and the
         * hostmask, which together results in an all-1s bit pattern of either
         * 32- or 128-bits.
         */
        broadcast(subnet) & (netmask(subnet) | hostmask(subnet))
    ) VIRTUAL,

    /* The minimum and maximum prefix of allocated subnets out of this external
     * subnet.
     *
     * NOTE: These are the _prefix_ lengths, so /24, /64 etc, not sizes. The
     * `min_prefix_length` is the smallest prefix length that can be sliced out
     * of this subnet, i.e., the largest subnet. The `max_prefix_length` is the
     * _largest_ prefix length, i.e., the smallest subnet.
     */
    min_prefix_length INT2 NOT NULL,
    max_prefix_length INT2 NOT NULL,

    /* Tracks child resources, subnets allocated out of this subnet. */
    rcgen INT8 NOT NULL,

    -- Ensures the prefixes are within the limits of the IP subnet.
    CONSTRAINT valid_prefix_sizes CHECK (
        -- Both min / max are non-negative
        min_prefix_length >= 0 AND
        max_prefix_length >= 0 AND
        -- min and max are less than the subnet prefix, which depends on the
        -- IP family.
        (
            (family(subnet) = 4 AND min_prefix_length <= 32) OR
            (family(subnet) = 6 AND min_prefix_length <= 128)
        ) AND
        (
            (family(subnet) = 4 AND max_prefix_length <= 32) OR
            (family(subnet) = 6 AND max_prefix_length <= 128)
        )
    ),

    -- Ensures that the minimum and maximum prefix lengths are valid. Again,
    -- these refer to the bit-length of the subnet prefix, so the minimum prefix
    -- implies the maximum-sized subnet. The min length must be no larger than
    -- the max length.
    CONSTRAINT min_prefix_no_larger_than_max_prefix CHECK (
        min_prefix_length <= max_prefix_length
    )
);

CREATE INDEX IF NOT EXISTS lookup_subnet_pool_member_by_subnet_pool_id
ON omicron.public.subnet_pool_member (subnet_pool_id);

/*
 * Indexes for quickly looking up overlapping subnets.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_subnet_pool_member_by_subnet
ON omicron.public.subnet_pool_member (subnet)
WHERE
    time_deleted IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS lookup_subnet_pool_member_by_first_and_last_address
ON omicron.public.subnet_pool_member (first_address, last_address)
WHERE
    time_deleted IS NULL;

/*
 * Links between Silos and Subnet Pools.
 */
CREATE TABLE IF NOT EXISTS omicron.public.subnet_pool_silo_link (
    subnet_pool_id UUID NOT NULL,
    silo_id UUID NOT NULL,
    ip_version omicron.public.ip_version NOT NULL,
    is_default BOOL NOT NULL,
    PRIMARY KEY (subnet_pool_id, silo_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS single_default_per_silo
ON omicron.public.subnet_pool_silo_link (silo_id, ip_version)
WHERE
    is_default = TRUE;

CREATE INDEX IF NOT EXISTS lookup_subnet_pool_silo_link_by_silo_id
ON omicron.public.subnet_pool_silo_link (silo_id);

/*
 * An external subnet is a Project-scoped portion of an external subnet pool
 * member.
 */
CREATE TABLE IF NOT EXISTS omicron.public.external_subnet (
    /* Resource identity metadata */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* FK into parent subnet_pool table. */
    subnet_pool_id UUID NOT NULL,

    /* FK into parent subnet_pool_member table. */
    subnet_pool_member_id UUID NOT NULL,

    /* FK into the project table. */
    project_id UUID NOT NULL,

    /* The actual IP subnet. */
    subnet INET NOT NULL,
    /*
     * Virtual computed columns with the first / last address in the subnet.
     *
     * These columns cannot be directly inserted, and we don't read them from
     * the database. They are only used in the secondary index below that helps
     * enforce that we have non-overlapping subnets in this table. That cannot
     * be done with an index just on the subnet column, since the check we need
     * isn't equality or ordering.
     *
     * Note that it's important that these become true addresses, i.e., /32s or
     * /128s. CRDB sorts INET types just using the prefix, so we have to ensure
     * we're using the full address width to get the actual first and last
     * address. This works for IPv4 and IPv6 addresses.
     */
    first_address INET AS (subnet & netmask(subnet)) VIRTUAL,
    last_address INET AS (
        /*
         * This bit-masking is performing the `network()` function, which
         * CockroachDB unfortunat lacks. We're or-ing the netmask and the
         * hostmask, which together results in an all-1s bit pattern of either
         * 32- or 128-bits.
         */
        broadcast(subnet) & (netmask(subnet) | hostmask(subnet))
    ) VIRTUAL,

    /* The state of the subnet, while attaching to an instance. */
    attach_state omicron.public.ip_attach_state NOT NULL,

    /* The instance to which the subnet is attached, if any */
    instance_id UUID
);

/*
 * External subnets have unique names within a project.
 */
CREATE UNIQUE INDEX IF NOT EXISTS external_subnet_project_id_name_key
ON omicron.public.external_subnet (
    project_id,
    name
)
WHERE
    time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_external_subnet_by_subnet_pool_member_id
ON omicron.public.external_subnet (subnet_pool_member_id)
WHERE
    time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_external_subnet_by_instance_id
ON omicron.public.external_subnet (instance_id)
WHERE
    instance_id IS NOT NULL AND
    time_deleted IS NULL;

/*
 * Indexes for quickly looking up overlapping subnets.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_external_subnet_by_subnet
ON omicron.public.external_subnet (subnet)
WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_external_subnet_by_first_and_last_address
ON omicron.public.external_subnet (first_address, last_address)
WHERE
    time_deleted IS NULL;

/*******************************************************************/

/*
 * Sagas
 */

CREATE TYPE IF NOT EXISTS omicron.public.saga_state AS ENUM (
    'running',
    'unwinding',
    'done',
    'abandoned'
);

/*
 * Why a saga was abandoned (only set when `saga_state` is 'abandoned')
 */
CREATE TYPE IF NOT EXISTS omicron.public.saga_abandon_reason AS ENUM (
    /* the saga was explicitly abandoned via omdb */
    'omdb',
    /* during saga recovery, the persistent state was unable to processed */
    'unrecoverable',
    /* the saga was discovered assigned to an SEC that's been long-expunged */
    'orphaned'
);


CREATE TABLE IF NOT EXISTS omicron.public.saga (
    /* immutable fields */

    /* unique identifier for this execution */
    id UUID PRIMARY KEY,
    /* unique id of the creator */
    creator UUID NOT NULL,
    /* time the saga was started */
    time_created TIMESTAMPTZ NOT NULL,
    /* saga name */
    name STRING(128) NOT NULL,
    /* saga DAG (includes params and name) */
    saga_dag JSONB NOT NULL,

    /*
     * TODO:
     * - id for current SEC (maybe NULL?)
     * - time of last adoption
     * - previous SEC? previous adoption time?
     * - number of adoptions?
     */
    saga_state omicron.public.saga_state NOT NULL,
    current_sec UUID,
    adopt_generation INT NOT NULL,
    adopt_time TIMESTAMPTZ NOT NULL,

    /*
     * Abandonment metadata. These are only set when `saga_state` is
     * 'abandoned' and are NULL otherwise.
     */
    abandon_time TIMESTAMPTZ,
    abandon_reason omicron.public.saga_abandon_reason,
    abandon_comment TEXT,

    /*
     * If a saga has been abandoned, it must record why, when, and any
     * additional context.
     */
    CONSTRAINT abandoned_requires_metadata CHECK (
        saga_state != 'abandoned'
        OR (
            abandon_time IS NOT NULL
            AND abandon_reason IS NOT NULL
            AND abandon_comment IS NOT NULL
        )
    ),

    /*
     * Conversely, a saga that isn't abandoned must not have any abandonment
     * metadata.
     */
    CONSTRAINT not_abandoned_requires_no_metadata CHECK (
        saga_state = 'abandoned'
        OR (
            abandon_time IS NULL
            AND abandon_reason IS NULL
            AND abandon_comment IS NULL
        )
    )
);

/*
 * For recovery (and probably takeover), we need to be able to list running
 * sagas by SEC.  We need to paginate this list by the id.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_saga_by_sec ON omicron.public.saga (
    current_sec, id
) WHERE saga_state != 'done';

/*
 * TODO more indexes for Saga?
 * - Debugging and/or reporting: saga_name? creator?
 */
/*
 * TODO: This is a data-carrying enum, see note on disk_state.
 *
 * See <https://github.com/oxidecomputer/omicron/issues/312>.
 */
-- CREATE TYPE omicron.public.saga_node_event_type AS ENUM (
--    'started',
--    'succeeded',
--    'failed'
--    'undo_started'
--    'undo_finished'
-- );

CREATE TABLE IF NOT EXISTS omicron.public.saga_node_event (
    saga_id UUID NOT NULL,
    node_id INT NOT NULL,
    -- event_type omicron.public.saga_node_event_type NOT NULL,
    event_type STRING(31) NOT NULL,
    data JSONB,
    event_time TIMESTAMPTZ NOT NULL,
    creator UUID NOT NULL,

    /*
     * It's important to be able to list the nodes in a saga.  We put the
     * node_id in the saga so that we can paginate the list.
     *
     * We make it a UNIQUE index and include the event_type to prevent two SECs
     * from attempting to record the same event for the same saga.  Whether this
     * should be allowed is still TBD.
     */
    PRIMARY KEY (saga_id, node_id, event_type)
);

/*******************************************************************/

/*
 * Sessions for use by web console.
 */
CREATE TABLE IF NOT EXISTS omicron.public.console_session (
    id UUID PRIMARY KEY,
    token STRING(40) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_last_used TIMESTAMPTZ NOT NULL,
    silo_user_id UUID NOT NULL
);

-- to be used for cleaning up old tokens
-- It's okay that this index is non-unique because we don't need to page through
-- this list.  We'll just grab the next N, delete them, then repeat.
CREATE INDEX IF NOT EXISTS lookup_console_by_creation
    ON omicron.public.console_session (time_created);

-- This index is used to remove sessions for a user that's being deleted.
CREATE INDEX IF NOT EXISTS lookup_console_by_silo_user
    ON omicron.public.console_session (silo_user_id);

-- We added a UUID as the primary key, but we need the token to keep acting like
-- it did before. "When you change a primary key with ALTER PRIMARY KEY, the old
-- primary key index becomes a secondary index." We chose to use DROP CONSTRAINT
-- and ADD CONSTRAINT instead and manually create the index.
-- https://www.cockroachlabs.com/docs/v22.1/primary-key#changing-primary-key-columns
CREATE UNIQUE INDEX IF NOT EXISTS console_session_token_unique
	ON omicron.public.console_session (token);

/*******************************************************************/

-- Describes a single uploaded TUF repo.
--
-- Identified by both a random uuid and its SHA256 hash. The hash could be the
-- primary key, but it seems unnecessarily large and unwieldy.
CREATE TABLE IF NOT EXISTS omicron.public.tuf_repo (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,

    -- TODO: Repos fetched over HTTP will not have a SHA256 hash; this is an
    -- implementation detail of our ZIP archives.
    sha256 STRING(64) NOT NULL,

    -- The system version described in the TUF repo.
    --
    -- This is the "true" primary key, but is not treated as such in the
    -- database because we may want to change this format in the future.
    -- Re-doing primary keys is annoying.
    --
    -- Because the system version is embedded in the repo's artifacts.json,
    -- each system version is associated with exactly one checksum.
    system_version STRING(128) NOT NULL,

    -- For debugging only:
    -- Filename provided by the user.
    file_name TEXT NOT NULL,

    -- Set when the repository's artifacts can be deleted from replication.
    time_pruned TIMESTAMPTZ,

    CONSTRAINT unique_checksum UNIQUE (sha256),
    CONSTRAINT unique_system_version UNIQUE (system_version)
);

CREATE UNIQUE INDEX IF NOT EXISTS tuf_repo_not_pruned
    ON omicron.public.tuf_repo (id)
    WHERE time_pruned IS NULL;

-- Describes the contents of the `metadata` member of `artifacts-v2.json` in a
-- TUF repo.
CREATE TABLE IF NOT EXISTS omicron.public.tuf_repo_metadata (
    tuf_repo_id UUID NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,

    PRIMARY KEY (tuf_repo_id, key)
);

-- Describes an individual artifact from an uploaded TUF repo.
--
-- A row in this table represents a set of tags for a given artifact hash. (This
-- is ideally a unique set of tags, which Nexus attempts to ensure, but this
-- cannot be guaranteed by the schema.)
CREATE TABLE IF NOT EXISTS omicron.public.tuf_artifact (
    id UUID PRIMARY KEY,

    -- The time this artifact was first recorded.
    time_created TIMESTAMPTZ NOT NULL,

    -- The SHA256 hash of the artifact, typically obtained from the TUF
    -- targets.json (and validated at extract time).
    sha256 STRING(64) NOT NULL,

    -- The generation number this artifact was added for.
    generation_added INT8 NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS tuf_artifact_sha256
    ON omicron.public.tuf_artifact (sha256, id);

-- Describes the version and length for a given artifact SHA256 hash.
--
-- This is a separate table to enforce the one-to-one mapping between SHA256
-- hash and version/length. Per RFD 554, artifacts must be stamped with their
-- version (or a similar identifier) to ensure that they change when the version
-- changes.
CREATE TABLE IF NOT EXISTS omicron.public.tuf_artifact_file (
    sha256 STRING(64) PRIMARY KEY,
    version STRING(64) NOT NULL,
    artifact_size INT8 NOT NULL
);

-- Describes a single tag in the set of tags that describe an artifact.
CREATE TABLE IF NOT EXISTS omicron.public.tuf_artifact_tag (
    tuf_artifact_id UUID NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,

    PRIMARY KEY (tuf_artifact_id, key)
);

-- Reflects that a particular artifact was provided by a particular TUF repo.
-- This is a many-many mapping.
CREATE TABLE IF NOT EXISTS omicron.public.tuf_repo_artifact (
    tuf_repo_id UUID NOT NULL,
    tuf_artifact_id UUID NOT NULL,

    PRIMARY KEY (tuf_repo_id, tuf_artifact_id)
);

-- Generation number for the current list of TUF artifacts the system wants.
-- This is incremented whenever a TUF repo is added or removed.
CREATE TABLE IF NOT EXISTS omicron.public.tuf_generation (
    -- There should only be one row of this table for the whole DB.
    -- It's a little goofy, but filter on "singleton = true" before querying
    -- or applying updates, and you'll access the singleton row.
    --
    -- We also add a constraint on this table to ensure it's not possible to
    -- access the version of this table with "singleton = false".
    singleton BOOL NOT NULL PRIMARY KEY,
    -- Generation number owned and incremented by Nexus
    generation INT8 NOT NULL,

    CHECK (singleton = true)
);
INSERT INTO omicron.public.tuf_generation (
    singleton,
    generation
) VALUES
    (TRUE, 1)
ON CONFLICT DO NOTHING;

-- Trusted TUF root roles, used to verify TUF repo signatures
CREATE TABLE IF NOT EXISTS omicron.public.tuf_trust_root (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    root_role JSONB NOT NULL
);

-- This index is used for paginating through non-deleted roots.
CREATE UNIQUE INDEX IF NOT EXISTS tuf_trust_root_by_id
ON omicron.public.tuf_trust_root (id)
WHERE
    time_deleted IS NULL;

/*******************************************************************/

-- The source of the software release that should be deployed to the rack.
CREATE TYPE IF NOT EXISTS omicron.public.target_release_source AS ENUM (
    'unspecified',
    'system_version'
);

-- Software releases that should be/have been deployed to the rack. The
-- current target release is the one with the largest generation number.
CREATE TABLE IF NOT EXISTS omicron.public.target_release (
    generation INT8 NOT NULL PRIMARY KEY,
    time_requested TIMESTAMPTZ NOT NULL,
    release_source omicron.public.target_release_source NOT NULL,
    tuf_repo_id UUID, -- "foreign key" into the `tuf_repo` table
    CONSTRAINT tuf_repo_for_system_version CHECK (
      (release_source != 'system_version' AND tuf_repo_id IS NULL) OR
      (release_source = 'system_version' AND tuf_repo_id IS NOT NULL)
    )
);

-- System software is by default from the `install` dataset.
INSERT INTO omicron.public.target_release (
    generation,
    time_requested,
    release_source,
    tuf_repo_id
) VALUES (
    1,
    NOW(),
    'unspecified',
    NULL
) ON CONFLICT DO NOTHING;

/*******************************************************************/

/*
 * Support Bundles
 */


CREATE TYPE IF NOT EXISTS omicron.public.support_bundle_state AS ENUM (
  -- The bundle is currently being created.
  --
  -- It might have storage that is partially allocated on a sled.
  'collecting',

  -- The bundle has been collected successfully, and has storage on
  -- a particular sled.
  'active',

  -- The user has explicitly requested that a bundle be destroyed.
  -- We must ensure that storage backing that bundle is gone before
  -- it is automatically deleted.
  'destroying',

  -- The support bundle is failing.
  -- This happens when Nexus is expunged partway through collection.
  --
  -- A different Nexus must ensure that storage is gone before the
  -- bundle can be marked "failed".
  'failing',

  -- The bundle has finished failing.
  --
  -- The only action that can be taken on this bundle is to delete it.
  'failed'
);

CREATE TABLE IF NOT EXISTS omicron.public.support_bundle (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    reason_for_creation TEXT NOT NULL,
    reason_for_failure TEXT,
    state omicron.public.support_bundle_state NOT NULL,
    zpool_id UUID NOT NULL,
    dataset_id UUID NOT NULL,

    -- The Nexus which is in charge of collecting the support bundle,
    -- and later managing its storage.
    assigned_nexus UUID,

    user_comment TEXT,

    -- If this bundle was requested by an FM case, the case UUID.
    fm_case_id UUID

);

-- The "UNIQUE" part of this index helps enforce that we allow one support bundle
-- per debug dataset. This constraint can be removed, if the query responsible
-- for allocation changes to allocate more intelligently.
CREATE UNIQUE INDEX IF NOT EXISTS one_bundle_per_dataset ON omicron.public.support_bundle (
    dataset_id
);

CREATE INDEX IF NOT EXISTS lookup_bundle_by_nexus ON omicron.public.support_bundle (
    assigned_nexus
);

CREATE INDEX IF NOT EXISTS lookup_bundle_by_creation ON omicron.public.support_bundle (
    time_created
);

-- Child data selection tables owned by `support_bundle`. The flags table stores
-- boolean columns for payload-less categories; the host_info and ereports tables
-- use row existence for categories that carry additional data.

CREATE TABLE IF NOT EXISTS omicron.public.support_bundle_data_selection_flags (
    bundle_id UUID NOT NULL,
    include_reconfigurator BOOL NOT NULL,
    include_sled_cubby_info BOOL NOT NULL,
    include_sp_dumps BOOL NOT NULL,
    include_sp_components BOOL NOT NULL,

    PRIMARY KEY (bundle_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.support_bundle_data_selection_host_info (
    bundle_id UUID NOT NULL,
    all_sleds BOOL NOT NULL,
    sled_ids UUID[] NOT NULL DEFAULT ARRAY[],

    PRIMARY KEY (bundle_id),
    CONSTRAINT all_sleds_and_specific_sleds_are_mutually_exclusive CHECK (
        NOT (all_sleds AND cardinality(sled_ids) > 0)
    )
);

CREATE TABLE IF NOT EXISTS omicron.public.support_bundle_data_selection_ereports (
    bundle_id UUID NOT NULL,
    only_serials TEXT[] NOT NULL DEFAULT ARRAY[],
    only_classes TEXT[] NOT NULL DEFAULT ARRAY[],

    PRIMARY KEY (bundle_id)
);

-- Bundle-wide time range applied to time-bounded categories (host-info logs
-- and ereports) at collection time. Row existence indicates a range was set,
-- and a persisted range always carries a start bound (stamped at bundle
-- creation).
CREATE TABLE IF NOT EXISTS omicron.public.support_bundle_data_selection_time_range (
    bundle_id UUID NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,

    PRIMARY KEY (bundle_id),
    CONSTRAINT start_before_end CHECK (
        end_time IS NULL OR start_time <= end_time
    )
);

/*******************************************************************/

/*
 * DNS Propagation
 *
 * The tables here are the source of truth of DNS data for both internal and
 * external DNS.
 */

/*
 * A DNS group is a collection of DNS zones covered by a single version number.
 * We have two DNS Groups in our system: "internal" (for internal service
 * discovery) and "external" (which we expose on customer networks to provide
 * DNS for our own customer-facing services, like the API and console).
 *
 * Each DNS server is associated with exactly one DNS group.  Nexus propagates
 * the entire contents of a DNS group (i.e., all of its zones and all of those
 * zones' DNS names and associated records) to every server in that group.
 */
CREATE TYPE IF NOT EXISTS omicron.public.dns_group AS ENUM (
    'internal',
    'external'
);

/*
 * A DNS Zone is basically just a DNS name at the root of a subtree served by
 * one of our DNS servers.  In a typical system, there would be two DNS zones:
 *
 * (1) in the "internal" DNS group, a zone called "control-plane.oxide.internal"
 *     used by the control plane for internal service discovery
 *
 * (2) in the "external" DNS group, a zone whose name is owned by the customer
 *     and specified when the rack is set up for the first time.  We will use
 *     this zone to advertise addresses for the services we provide on the
 *     customer network (i.e., the API and console).
 */
CREATE TABLE IF NOT EXISTS omicron.public.dns_zone (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    dns_group omicron.public.dns_group NOT NULL,
    zone_name TEXT NOT NULL
);

/*
 * It's allowed (although probably not correct) for the same DNS zone to appear
 * in both the internal and external groups.  It is not allowed to specify the
 * same DNS zone twice within the same group.
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_dns_zone_by_group ON omicron.public.dns_zone (
    dns_group, zone_name
);

/*
 * All the data associated with a DNS group is gathered together and assigned a
 * single version number, sometimes called a generation number.  When changing
 * the DNS data for a group (e.g., to add a new DNS name), clients first insert
 * a new row into this table with the next available generation number.  (This
 * table is not strictly necessary.  Instead, we could put the current version
 * number for the group into a `dns_group` table, and clients could update that
 * instead of inserting into this table.  But by using a table here, we have a
 * debugging record of all past generation updates, including metadata about who
 * created them and why.)
 */
CREATE TABLE IF NOT EXISTS omicron.public.dns_version (
    dns_group omicron.public.dns_group NOT NULL,
    version INT8 NOT NULL,

    /* These fields are for debugging only. */
    time_created TIMESTAMPTZ NOT NULL,
    creator TEXT NOT NULL,
    comment TEXT NOT NULL,

    PRIMARY KEY(dns_group, version)
);

/*
 * The meat of the DNS data: a list of DNS names.  Each name has one or more
 * records stored in JSON.
 *
 * To facilitate clients getting a consistent snapshot of the DNS data at a
 * given version, each name is stored with the version in which it was added and
 * (optionally) the version in which it was removed.  The name and record data
 * are immutable, so changing the records for a given name should be expressed
 * as removing the old name (setting "version_removed") and creating a new
 * record for the same name at a new version.
 */
CREATE TABLE IF NOT EXISTS omicron.public.dns_name (
    dns_zone_id UUID NOT NULL,
    version_added INT8 NOT NULL,
    version_removed INT8,
    name TEXT NOT NULL,
    dns_record_data JSONB NOT NULL,

    PRIMARY KEY (dns_zone_id, name, version_added)
);

/*
 * Any given live name should only exist once.  (Put differently: the primary
 * key already prevents us from having the same name added twice in the same
 * version.  But you should also not be able to add a name in any version if the
 * name is currently still live (i.e., version_removed IS NULL).
 */
CREATE UNIQUE INDEX IF NOT EXISTS lookup_dns_name_by_zone ON omicron.public.dns_name (
    dns_zone_id, name
) WHERE version_removed IS NULL;

/*******************************************************************/

/*
 * Identity and Access Management (IAM)
 *
 * **For more details and a worked example using the tables here, see the
 * documentation for the omicron_nexus crate, "authz" module.**
 */

/*
 * Users built into the system
 *
 * The ids and names for these users are well-known (i.e., they are used by
 * Nexus directly, so changing these would potentially break compatibility).
 */
CREATE TABLE IF NOT EXISTS omicron.public.user_builtin (
    /*
     * Identity metadata
     *
     * TODO-cleanup This uses the "resource identity" pattern because we want a
     * name and description, but it's not valid to support soft-deleting these
     * records.
     */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_user_builtin_by_name ON omicron.public.user_builtin (name);

/* User used by Nexus to create other users.  Do NOT add more users here! */
INSERT INTO omicron.public.user_builtin (
    id,
    name,
    description,
    time_created,
    time_modified
) VALUES (
    /* NOTE: this uuid and name are duplicated in nexus::authn. */
    '001de000-05e4-4000-8000-000000000001',
    'db-init',
    'user used for database initialization',
    NOW(),
    NOW()
) ON CONFLICT DO NOTHING;

/*
 * OAuth 2.0 Device Authorization Grant (RFC 8628)
 */

-- Device authorization requests. These records are short-lived,
-- and removed as soon as a token is granted. This allows us to
-- use the `user_code` as primary key, despite it not having very
-- much entropy.
-- TODO: A background task should remove unused expired records.
CREATE TABLE IF NOT EXISTS omicron.public.device_auth_request (
    user_code STRING(20) PRIMARY KEY,
    client_id UUID NOT NULL,
    device_code STRING(40) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_expires TIMESTAMPTZ NOT NULL,
    -- requested TTL for the token in seconds (if specified by the user)
    token_ttl_seconds INT8 CHECK (token_ttl_seconds > 0)
);

-- Access tokens granted in response to successful device authorization flows.
CREATE TABLE IF NOT EXISTS omicron.public.device_access_token (
    id UUID PRIMARY KEY,
    token STRING(40) NOT NULL,
    client_id UUID NOT NULL,
    device_code STRING(40) NOT NULL,
    silo_user_id UUID NOT NULL,
    time_requested TIMESTAMPTZ NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_expires TIMESTAMPTZ
);

-- This UNIQUE constraint is critical for ensuring that at most
-- one token is ever created for a given device authorization flow.
CREATE UNIQUE INDEX IF NOT EXISTS lookup_device_access_token_by_client
    ON omicron.public.device_access_token (client_id, device_code);

-- We added a UUID as the primary key, but we need the token to keep acting like
-- it did before
CREATE UNIQUE INDEX IF NOT EXISTS device_access_token_unique
    ON omicron.public.device_access_token (token);

-- This index is used to remove tokens for a user that's being deleted.
CREATE INDEX IF NOT EXISTS lookup_device_access_token_by_silo_user
    ON omicron.public.device_access_token (silo_user_id);


/*
 * Assignments between users, roles, and resources
 *
 * An actor has a role on a resource if there's a record in this table that
 * points to that actor, role, and resource.
 *
 * For more details and a worked example, see the omicron_nexus::authz
 * module-level documentation.
 */

CREATE TYPE IF NOT EXISTS omicron.public.identity_type AS ENUM (
  'user_builtin',
  'silo_user',
  'silo_group'
);

CREATE TABLE IF NOT EXISTS omicron.public.role_assignment (
    resource_type STRING(63) NOT NULL,
    role_name STRING(63) NOT NULL,

    /*
     * Foreign key into some other resource table.  Which table?  This is
     * identified implicitly by "resource_type" above.
     */
    resource_id UUID NOT NULL,

    /*
     * Foreign key into some other user table.  Which table?  That's determined
     * by "identity_type".
     */
    identity_id UUID NOT NULL,
    identity_type omicron.public.identity_type NOT NULL,

    /*
     * The resource_id, identity_id, and role_name uniquely identify the role
     * assignment.  We include the resource_type and identity_type as
     * belt-and-suspenders, but there should only be one resource type for any
     * resource id and one identity type for any identity id.
     *
     * By organizing the primary key by resource id, then role name, then
     * identity information, we can use it to generated paginated listings of
     * role assignments for a resource, ordered by role name.  It's surprisingly
     * load-bearing that "identity_type" appears last.  That's because when we
     * list a page of role assignments for a resource sorted by role name and
     * then identity id, every field _except_ identity_type is used in the
     * query's filter or sort order.  If identity_type appeared before one of
     * those fields, CockroachDB wouldn't necessarily know it could use the
     * primary key index to efficiently serve the query.
     */
    PRIMARY KEY(
        resource_id,
        resource_type,
        role_name,
        identity_id,
        identity_type
     )
);

/*
 * When SCIM IdPs delete users and groups we want to be able to cleanup all role
 * assignments associated with them.
 */
CREATE INDEX IF NOT EXISTS lookup_role_assignment_by_identity_id
    ON omicron.public.role_assignment ( identity_id );

/*******************************************************************/

/*
 * External Networking
 *
 * **For more details on external networking see RFD 267**
 */

CREATE TYPE IF NOT EXISTS omicron.public.address_lot_kind AS ENUM (
    'infra',
    'pool'
);

CREATE TABLE IF NOT EXISTS omicron.public.address_lot (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    kind omicron.public.address_lot_kind NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_address_lot_by_name ON omicron.public.address_lot (
    name
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.address_lot_block (
    id UUID PRIMARY KEY,
    address_lot_id UUID NOT NULL,
    first_address INET NOT NULL,
    last_address INET NOT NULL
);

CREATE INDEX IF NOT EXISTS lookup_address_lot_block_by_lot ON omicron.public.address_lot_block (
    address_lot_id
);

CREATE TABLE IF NOT EXISTS omicron.public.address_lot_rsvd_block (
    id UUID PRIMARY KEY,
    address_lot_id UUID NOT NULL,
    first_address INET NOT NULL,
    last_address INET NOT NULL,
    anycast BOOL NOT NULL
);

CREATE INDEX IF NOT EXISTS lookup_address_lot_rsvd_block_by_lot ON omicron.public.address_lot_rsvd_block (
    address_lot_id
);

CREATE INDEX IF NOT EXISTS lookup_address_lot_rsvd_block_by_anycast ON omicron.public.address_lot_rsvd_block (
    anycast
);

CREATE TYPE IF NOT EXISTS omicron.public.switch_slot AS ENUM (
    'switch0',
    'switch1'
);

CREATE TABLE IF NOT EXISTS omicron.public.loopback_address (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    address_lot_block_id UUID NOT NULL,
    rsvd_address_lot_block_id UUID NOT NULL,
    rack_id UUID NOT NULL,
    address INET NOT NULL,
    anycast BOOL NOT NULL,
    switch_slot omicron.public.switch_slot NOT NULL
);

/* TODO https://github.com/oxidecomputer/omicron/issues/3001 */

CREATE UNIQUE INDEX IF NOT EXISTS lookup_loopback_address ON omicron.public.loopback_address (
    address, rack_id, switch_slot
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port (
    id UUID PRIMARY KEY,
    rack_id UUID NOT NULL,
    port_name TEXT NOT NULL,
    port_settings_id UUID,
    switch_slot omicron.public.switch_slot NOT NULL,

    CONSTRAINT switch_port_rack_locaction_name_unique UNIQUE (
        rack_id, switch_slot, port_name
    )
);

CREATE INDEX IF NOT EXISTS lookup_switch_port_by_port_settings ON omicron.public.switch_port (port_settings_id);

/* port settings groups included from port settings objects */
CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_groups (
    port_settings_id UUID,
    port_settings_group_id UUID,

    PRIMARY KEY (port_settings_id, port_settings_group_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_group (
    id UUID PRIMARY KEY,
    /* port settings in this group */
    port_settings_id UUID NOT NULL,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_switch_port_settings_group_by_name ON omicron.public.switch_port_settings_group (
    name
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_by_name ON omicron.public.switch_port_settings (
    name
) WHERE
    time_deleted IS NULL;

CREATE TYPE IF NOT EXISTS omicron.public.switch_port_geometry AS ENUM (
    'Qsfp28x1',
    'Qsfp28x2',
    'Sfp28x4'
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_port_config (
    port_settings_id UUID PRIMARY KEY,
    geometry omicron.public.switch_port_geometry,
    allow_ddm_traffic BOOL NOT NULL
);

CREATE TYPE IF NOT EXISTS omicron.public.switch_link_fec AS ENUM (
    'Firecode',
    'None',
    'Rs'
);

CREATE TYPE IF NOT EXISTS omicron.public.switch_link_speed AS ENUM (
    '0G',
    '1G',
    '10G',
    '25G',
    '40G',
    '50G',
    '100G',
    '200G',
    '400G'
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_link_config (
    port_settings_id UUID,
    link_name TEXT,
    mtu INT4,
    fec omicron.public.switch_link_fec,
    speed omicron.public.switch_link_speed,
    autoneg BOOL NOT NULL DEFAULT false,
    lldp_link_config_id UUID,
    tx_eq_config_id UUID,

    PRIMARY KEY (port_settings_id, link_name)
);

CREATE TABLE IF NOT EXISTS omicron.public.lldp_link_config (
    id UUID PRIMARY KEY,
    enabled BOOL NOT NULL,
    link_name STRING(63),
    link_description STRING(512),
    chassis_id STRING(63),
    system_name STRING(63),
    system_description STRING(612),
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    management_ip INET
);

CREATE TABLE IF NOT EXISTS omicron.public.tx_eq_config (
    id UUID PRIMARY KEY,
    pre1 INT4,
    pre2 INT4,
    main INT4,
    post2 INT4,
    post1 INT4
);

CREATE TYPE IF NOT EXISTS omicron.public.switch_interface_kind AS ENUM (
    'primary',
    'vlan',
    'loopback'
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_interface_config (
    port_settings_id UUID,
    id UUID PRIMARY KEY,
    interface_name TEXT NOT NULL,
    v6_enabled BOOL NOT NULL,
    kind omicron.public.switch_interface_kind
);

CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_interface_config_by_id ON omicron.public.switch_port_settings_interface_config (
    port_settings_id, interface_name
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_vlan_interface_config (
    interface_config_id UUID,
    vid INT4,

    PRIMARY KEY (interface_config_id, vid)
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_route_config (
    port_settings_id UUID,
    interface_name TEXT,
    dst INET,
    gw INET,
    vid INT4,
    rib_priority INT2,

    /* TODO https://github.com/oxidecomputer/omicron/issues/3013 */
    PRIMARY KEY (port_settings_id, interface_name, dst, gw)
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_bgp_peer_config (
    port_settings_id UUID,
    bgp_config_id UUID NOT NULL,
    interface_name TEXT,
    -- We represent unnumbered peers as `NULL`; formerly we used a sentinel
    -- value of `0.0.0.0` in some tables (although not this one). To ensure we
    -- don't mix those up, add check constraints that reject unspecified IPs.
    --
    -- The Rust logic for valid peer addresses is considerably more involved; it
    -- rejects other classes of addresses like multicast addresses, loopback
    -- addresses, etc. We don't attempt to enforce that here and rely on
    -- application-level checks for those requirements.
    addr INET CHECK (host(addr) != '0.0.0.0' AND host(addr) != '::'),
    hold_time INT8,
    idle_hold_time INT8,
    delay_open INT8,
    connect_retry INT8,
    keepalive INT8,
    remote_asn INT8,
    min_ttl INT2,
    md5_auth_key TEXT,
    multi_exit_discriminator INT8,
    local_pref INT8,
    enforce_first_as BOOLEAN NOT NULL DEFAULT false,
    allow_import_list_active BOOLEAN NOT NULL DEFAULT false,
    allow_export_list_active BOOLEAN NOT NULL DEFAULT false,
    vlan_id INT4,
    id UUID NOT NULL,
    -- Maximum valid router lifetime is 9000 seconds (2.5 hours) per RFC 4861
    router_lifetime INT4 NOT NULL CHECK (router_lifetime >= 0 AND router_lifetime <= 9000),
    -- Similarly to `addr`, we perform additional validations here and in the Rust logic.
    src_addr INET CHECK (host(src_addr) != '0.0.0.0' AND host(src_addr) != '::' ),

    -- router_lifetime is only meaningful to set for unnumbered peers; ensure
    -- it's left at 0 for numbered peers
    CONSTRAINT router_lifetime_only_for_unnumbered_peers CHECK (
        router_lifetime = 0 OR addr IS NULL
    ),

    -- Only allow configuration of src_addr for "numbered" peers
    CONSTRAINT src_addr_only_for_numbered_peers CHECK (
        src_addr IS NULL OR addr IS NOT NULL
    ),

    -- src_addr's address family must match the peer's addr
    CONSTRAINT src_addr_family_must_match_peer CHECK (
        family(src_addr) = family(addr)
    ),

    PRIMARY KEY (id)
);

-- Unique constraint for numbered BGP peers (those with an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_numbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config (port_settings_id, interface_name, addr)
    WHERE addr IS NOT NULL;

-- Unique constraint for unnumbered BGP peers (one per interface)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_unnumbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config (port_settings_id, interface_name)
    WHERE addr IS NULL;

CREATE INDEX IF NOT EXISTS lookup_sps_bgp_peer_config_by_bgp_config_id on omicron.public.switch_port_settings_bgp_peer_config(
    bgp_config_id
);

-- Index for looking up BGP peers by port_settings_id.
-- This is needed because the partial indexes (for numbered and unnumbered peers)
-- don't cover all rows when filtering only by port_settings_id.
CREATE INDEX IF NOT EXISTS lookup_sps_bgp_peer_config_by_port_settings_id
    ON omicron.public.switch_port_settings_bgp_peer_config (port_settings_id);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_bgp_peer_config_communities (
    port_settings_id UUID NOT NULL,
    interface_name TEXT NOT NULL,
    -- We represent unnumbered peers as `NULL`; formerly we used a sentinel
    -- value of `0.0.0.0`. To ensure we don't mix those up, add check
    -- constraints that reject unspecified IPs.
    --
    -- The Rust logic for valid peer addresses is considerably more involved; it
    -- rejects other classes of addresses like multicast addresses, loopback
    -- addresses, etc. We don't attempt to enforce that here and rely on
    -- application-level checks for those requirements.
    addr INET CHECK (host(addr) != '0.0.0.0' AND host(addr) != '::'),
    community INT8 NOT NULL,
    id UUID NOT NULL,

    -- We use an explictly-named primary key index to ensure idempotency in the
    -- schema migration step that changed the primary key of this table.
    CONSTRAINT switch_port_settings_bgp_peer_config_communities_pkey_id
        PRIMARY KEY (id)
);

-- Unique constraint for numbered BGP peers (those with an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_communities_numbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config_communities (port_settings_id, interface_name, addr, community)
    WHERE addr IS NOT NULL;

-- Unique constraint for unnumbered BGP peers (those without an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_communities_unnumbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config_communities (port_settings_id, interface_name, community)
    WHERE addr IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_bgp_peer_config_allow_import (
    port_settings_id UUID NOT NULL,
    interface_name TEXT NOT NULL,
    -- We represent unnumbered peers as `NULL`; formerly we used a sentinel
    -- value of `0.0.0.0`. To ensure we don't mix those up, add check
    -- constraints that reject unspecified IPs.
    --
    -- The Rust logic for valid peer addresses is considerably more involved; it
    -- rejects other classes of addresses like multicast addresses, loopback
    -- addresses, etc. We don't attempt to enforce that here and rely on
    -- application-level checks for those requirements.
    addr INET CHECK (host(addr) != '0.0.0.0' AND host(addr) != '::'),
    prefix INET NOT NULL,
    id UUID NOT NULL,

    -- We use an explictly-named primary key index to ensure idempotency in the
    -- schema migration step that changed the primary key of this table.
    CONSTRAINT switch_port_settings_bgp_peer_config_allow_import_pkey_id
        PRIMARY KEY (id)
);

-- Unique constraint for numbered BGP peers (those with an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_allow_import_numbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config_allow_import (port_settings_id, interface_name, addr, prefix)
    WHERE addr IS NOT NULL;

-- Unique constraint for unnumbered BGP peers (those without an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_allow_import_unnumbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config_allow_import (port_settings_id, interface_name, prefix)
    WHERE addr IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_bgp_peer_config_allow_export (
    port_settings_id UUID NOT NULL,
    interface_name TEXT NOT NULL,
    -- We represent unnumbered peers as `NULL`; formerly we used a sentinel
    -- value of `0.0.0.0`. To ensure we don't mix those up, add check
    -- constraints that reject unspecified IPs.
    --
    -- The Rust logic for valid peer addresses is considerably more involved; it
    -- rejects other classes of addresses like multicast addresses, loopback
    -- addresses, etc. We don't attempt to enforce that here and rely on
    -- application-level checks for those requirements.
    addr INET CHECK (host(addr) != '0.0.0.0' AND host(addr) != '::'),
    prefix INET NOT NULL,
    id UUID NOT NULL,

    -- We use an explictly-named primary key index to ensure idempotency in the
    -- schema migration step that changed the primary key of this table.
    CONSTRAINT switch_port_settings_bgp_peer_config_allow_export_pkey_id
        PRIMARY KEY (id)
);

-- Unique constraint for numbered BGP peers (those with an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_allow_export_numbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config_allow_export (port_settings_id, interface_name, addr, prefix)
    WHERE addr IS NOT NULL;

-- Unique constraint for unnumbered BGP peers (those without an address)
CREATE UNIQUE INDEX IF NOT EXISTS switch_port_settings_bgp_peer_config_allow_export_unnumbered_unique
    ON omicron.public.switch_port_settings_bgp_peer_config_allow_export (port_settings_id, interface_name, prefix)
    WHERE addr IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.bgp_config (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    asn INT8 NOT NULL,
    vrf TEXT,
    bgp_announce_set_id UUID NOT NULL,
    shaper TEXT,
    checker TEXT,
    max_paths INT2 NOT NULL CHECK (max_paths > 0 AND max_paths <= 32)
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_bgp_config_by_name ON omicron.public.bgp_config (
    name
) WHERE
    time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_bgp_config_by_asn ON omicron.public.bgp_config (
    asn
) WHERE time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.bgp_announce_set (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_bgp_announce_set_by_name ON omicron.public.bgp_announce_set (
    name
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.bgp_announcement (
    announce_set_id UUID,
    address_lot_block_id UUID NOT NULL,
    network INET,

    /* TODO https://github.com/oxidecomputer/omicron/issues/3013 */
    PRIMARY KEY (announce_set_id, network)
);

CREATE TABLE IF NOT EXISTS omicron.public.switch_port_settings_address_config (
    port_settings_id UUID,
    address_lot_block_id UUID NOT NULL,
    rsvd_address_lot_block_id UUID NOT NULL,
    address INET,
    interface_name TEXT,
    vlan_id INT4,

    /* TODO https://github.com/oxidecomputer/omicron/issues/3013 */
    PRIMARY KEY (port_settings_id, address, interface_name)
);

CREATE TABLE IF NOT EXISTS omicron.public.bootstore_keys (
    key TEXT NOT NULL,
    generation INT8 NOT NULL,
    rack_id UUID NOT NULL,

    -- We use an explicitly-named primary key index to ensure idempotency in the
    -- schema migration step that changed the primary key of this table.
    CONSTRAINT bootstore_keys_pkey_rack_id PRIMARY KEY (rack_id, key)
);

/*
 * Hardware/software inventory
 *
 * See RFD 433 for details.  Here are the highlights.
 *
 * Omicron periodically collects hardware/software inventory data from the
 * running system and stores it into the database.  Each discrete set of data is
 * called a **collection**.  Each collection contains lots of different kinds of
 * data, so there are many tables here.  For clarity, these tables are prefixed
 * with:
 *
 *     `inv_*` (examples: `inv_collection`, `inv_service_processor`)
 *
 *         Describes the complete set of hardware and software in the system.
 *         Rows in these tables are immutable, but they describe mutable facts
 *         about hardware and software (e.g., the slot that a disk is in).  When
 *         these facts change (e.g., a disk moves between slots), a new set of
 *         records is written.
 *
 * All rows in the `inv_*` tables point back to a particular collection.  They
 * represent the state observed at some particular time.  Generally, if two
 * observations came from two different places, they're not put into the same
 * row of the same table.  For example, caboose information comes from the SP,
 * but it doesn't go into the `inv_service_processor` table.  It goes in a
 * separate `inv_caboose` table.  This is debatable but it preserves a clearer
 * record of exactly what information came from where, since the separate record
 * has its own "source" and "time_collected".
 *
 * Information about service processors and roots of trust are joined with
 * information reported by sled agents via the baseboard id.
 *
 * Hardware and software identifiers are normalized for the usual database
 * design reasons.  This means instead of storing hardware and software
 * identifiers directly in the `inv_*` tables, these tables instead store
 * foreign keys into one of these groups of tables, whose names are also
 * prefixed for clarity:
 *
 *     `hw_*` (example: `hw_baseboard_id`)
 *
 *         Maps hardware-provided identifiers to UUIDs that are used as foreign
 *         keys in the rest of the schema. (Avoids embedding these identifiers
 *         into all the other tables.)
 *
 *     `sw_*` (example: `sw_caboose`)
 *
 *         Maps software-provided identifiers to UUIDs that are used as foreign
 *         keys in the rest of the schema. (Avoids embedding these identifiers
 *         into all the other tables.)
 *
 * Records in these tables are shared across potentially many collections.  To
 * see why this is useful, consider that `sw_caboose` records contain several
 * long identifiers (e.g., git commit, SHA sums) and in practice, most of the
 * time, we expect that all components of a given type will have the exact same
 * cabooses.  Rather than store the caboose contents in each
 * `inv_service_processor` row (for example), often replicating the exact same
 * contents for each SP for each collection, these rows just have pointers into
 * the `sw_caboose` table that stores this data once.  (This also makes it much
 * easier to determine that these components _do_ have the same cabooses.)
 *
 * On PC systems (i.e., non-Oxide hardware), most of these tables will be empty
 * because we do not support hardware inventory on these systems.
 *
 * Again, see RFD 433 for more on all this.
 */

/*
 * baseboard ids: this table assigns uuids to distinct part/serial values
 *
 * Usually we include the baseboard revision number when we reference the part
 * number and serial number.  The revision number is deliberately left out here.
 * If we happened to see the same baseboard part number and serial number with
 * different revisions, that's the same baseboard.
 */
CREATE TABLE IF NOT EXISTS omicron.public.hw_baseboard_id (
    id UUID PRIMARY KEY,
    part_number TEXT NOT NULL,
    serial_number TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS lookup_baseboard_id_by_props
    ON omicron.public.hw_baseboard_id (part_number, serial_number);

/* power states reportable by the SP */
CREATE TYPE IF NOT EXISTS omicron.public.hw_power_state AS ENUM (
    'A0',
    'A1',
    'A2'
);

/* root of trust firmware slots */
CREATE TYPE IF NOT EXISTS omicron.public.hw_rot_slot AS ENUM (
    'A',
    'B'
);

/* cabooses: this table assigns unique ids to distinct caboose contents */
CREATE TABLE IF NOT EXISTS omicron.public.sw_caboose (
    id UUID PRIMARY KEY,
    board TEXT NOT NULL,
    git_commit TEXT NOT NULL,
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    sign TEXT -- nullable
);

/*
 * We use a complete and a partial index to ensure uniqueness.
 * This is necessary because the sign column is NULLable, but in SQL, NULL values
 * are considered distinct. That means that a single complete index on all of these
 * columns would allow duplicate rows where sign is NULL, which we don't want.
 */
CREATE UNIQUE INDEX IF NOT EXISTS caboose_properties
    on omicron.public.sw_caboose (board, git_commit, name, version, sign);

CREATE UNIQUE INDEX IF NOT EXISTS caboose_properties_no_sign
    on omicron.public.sw_caboose (board, git_commit, name, version)
    WHERE sign IS NULL;

/* root of trust pages: this table assigns unique ids to distinct RoT CMPA
   and CFPA page contents, each of which is a 512-byte blob */
CREATE TABLE IF NOT EXISTS omicron.public.sw_root_of_trust_page (
    id UUID PRIMARY KEY,
    data_base64 TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS root_of_trust_page_properties
    on omicron.public.sw_root_of_trust_page (data_base64);

/* Inventory Collections */

-- list of all collections
CREATE TABLE IF NOT EXISTS omicron.public.inv_collection (
    id UUID PRIMARY KEY,
    time_started TIMESTAMPTZ NOT NULL,
    time_done TIMESTAMPTZ NOT NULL,
    collector TEXT NOT NULL
);
-- Supports finding latest collection (to use) or the oldest collection (to
-- clean up)
CREATE INDEX IF NOT EXISTS inv_collection_by_time_started
    ON omicron.public.inv_collection (time_started);

CREATE INDEX IF NOT EXISTS inv_collectionby_time_done
    ON omicron.public.inv_collection (time_done DESC);

-- list of errors generated during a collection
CREATE TABLE IF NOT EXISTS omicron.public.inv_collection_error (
    inv_collection_id UUID NOT NULL,
    idx INT4 NOT NULL,
    message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS errors_by_collection
    ON omicron.public.inv_collection_error (inv_collection_id, idx);

/* what kind of slot MGS reported a device in */
CREATE TYPE IF NOT EXISTS omicron.public.sp_type AS ENUM (
    'sled',
    'switch',
    'power'
);

-- observations from and about service processors
-- also see `inv_root_of_trust`
CREATE TABLE IF NOT EXISTS omicron.public.inv_service_processor (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- which system this SP reports it is part of
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,

    -- identity of this device according to MGS
    sp_type omicron.public.sp_type NOT NULL,
    sp_slot INT4 NOT NULL,

    -- Data from MGS "Get SP Info" API.  See MGS API documentation.
    baseboard_revision INT8 NOT NULL,
    hubris_archive_id TEXT NOT NULL,
    power_state omicron.public.hw_power_state NOT NULL,

    -- the rack ID that this SP was found in (determined based on which MGS
    -- reported it)
    rack_id UUID NOT NULL,

    PRIMARY KEY (inv_collection_id, hw_baseboard_id)
);

CREATE TYPE IF NOT EXISTS omicron.public.rot_image_error AS ENUM (
        'unchecked',
        'first_page_erased',
        'partially_programmed',
        'invalid_length',
        'header_not_programmed',
        'bootloader_too_small',
        'bad_magic',
        'header_image_size',
        'unaligned_length',
        'unsupported_type',
        'not_thumb2',
        'reset_vector',
        'signature'
);

-- root of trust information reported by SP
-- There's usually one row here for each row in inv_service_processor, but not
-- necessarily.
CREATE TABLE IF NOT EXISTS omicron.public.inv_root_of_trust (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- which system this SP reports it is part of
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,

    slot_active omicron.public.hw_rot_slot NOT NULL,
    slot_boot_pref_transient omicron.public.hw_rot_slot, -- nullable
    slot_boot_pref_persistent omicron.public.hw_rot_slot NOT NULL,
    slot_boot_pref_persistent_pending omicron.public.hw_rot_slot, -- nullable
    slot_a_sha3_256 TEXT, -- nullable
    slot_b_sha3_256 TEXT, -- nullable
    stage0_fwid TEXT, -- nullable
    stage0next_fwid TEXT, -- nullable

    slot_a_error omicron.public.rot_image_error, -- nullable
    slot_b_error omicron.public.rot_image_error, -- nullable
    stage0_error omicron.public.rot_image_error, -- nullable
    stage0next_error omicron.public.rot_image_error, -- nullable

    PRIMARY KEY (inv_collection_id, hw_baseboard_id)
);

-- host phase 1 slots
CREATE TYPE IF NOT EXISTS omicron.public.hw_m2_slot AS ENUM (
    'A',
    'B'
);

-- host phase 1 active slots found
CREATE TABLE IF NOT EXISTS omicron.public.inv_host_phase_1_active_slot (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- which system this SP reports it is part of
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,

    -- active phase 1 slot
    slot omicron.public.hw_m2_slot NOT NULL,

    PRIMARY KEY (inv_collection_id, hw_baseboard_id)
);

-- host phase 1 flash hashes found
-- There are usually two rows here for each row in inv_service_processor, but
-- not necessarily (either or both slots' hash collection may fail).
CREATE TABLE IF NOT EXISTS omicron.public.inv_host_phase_1_flash_hash (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- which system this SP reports it is part of
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,

    -- phase 1 slot for this hash
    slot omicron.public.hw_m2_slot NOT NULL,
    -- the actual hash of the contents
    hash STRING(64) NOT NULL,

    PRIMARY KEY (inv_collection_id, hw_baseboard_id, slot)
);

CREATE TYPE IF NOT EXISTS omicron.public.caboose_which AS ENUM (
    'sp_slot_0',
    'sp_slot_1',
    'rot_slot_A',
    'rot_slot_B',
    'stage0',
    'stage0next'
);

-- cabooses found
CREATE TABLE IF NOT EXISTS omicron.public.inv_caboose (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- which system this SP reports it is part of
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,

    which omicron.public.caboose_which NOT NULL,
    sw_caboose_id UUID NOT NULL,

    PRIMARY KEY (inv_collection_id, hw_baseboard_id, which)
);

CREATE TYPE IF NOT EXISTS omicron.public.root_of_trust_page_which AS ENUM (
    'cmpa',
    'cfpa_active',
    'cfpa_inactive',
    'cfpa_scratch'
);

-- root of trust key signing pages found
CREATE TABLE IF NOT EXISTS omicron.public.inv_root_of_trust_page (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- which system this SP reports it is part of
    -- (foreign key into `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,

    which omicron.public.root_of_trust_page_which NOT NULL,
    sw_root_of_trust_page_id UUID NOT NULL,

    PRIMARY KEY (inv_collection_id, hw_baseboard_id, which)
);

CREATE TYPE IF NOT EXISTS omicron.public.sled_role AS ENUM (
    -- this sled is directly attached to a Sidecar
    'scrimlet',
    -- everything else
    'gimlet'
);

CREATE TYPE IF NOT EXISTS omicron.public.inv_config_reconciler_status_kind
AS ENUM (
    'not-yet-run',
    'running',
    'idle'
);

CREATE TYPE IF NOT EXISTS omicron.public.inv_zone_manifest_source AS ENUM (
    'installinator',
    'sled-agent'
);

-- A sled's update disposition in inventory.
--
-- This is analogous to the `sled_update_availability` enum used as a part of
-- storing update disposition in blueprints. We use a separate enum (despite
-- currently having identical variants) because there are separate Rust
-- types, and it allows the two to evolve independently.
CREATE TYPE IF NOT EXISTS omicron.public.inv_sled_update_disposition AS ENUM (
    -- Available for use for all provisions.
    'available',
    -- Disallowed for all use + migratable instances are being evacuated.
    'evacuating'
);

-- observations from and about sled agents
CREATE TABLE IF NOT EXISTS omicron.public.inv_sled_agent (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- URL of the sled agent that reported this data
    source TEXT NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- which system this sled agent reports it's running on
    -- (foreign key into `hw_baseboard_id` table)
    -- This is optional because dev/test systems support running on non-Oxide
    -- hardware.
    hw_baseboard_id UUID,

    -- Many of the following properties are duplicated from the `sled` table,
    -- which predates the current inventory system.
    sled_agent_ip INET NOT NULL,
    sled_agent_port INT4 NOT NULL,
    sled_role omicron.public.sled_role NOT NULL,
    usable_hardware_threads INT8
        CHECK (usable_hardware_threads BETWEEN 0 AND 4294967295) NOT NULL,
    usable_physical_ram INT8 NOT NULL,
    reservoir_size INT8 CHECK (reservoir_size < usable_physical_ram) NOT NULL,

    -- Currently-ledgered `OmicronSledConfig`
    -- (foreign key into `inv_omicron_sled_config` table)
    -- This is optional because newly-added sleds don't yet have a config.
    ledgered_sled_config UUID,

    -- Columns making up the status of the config reconciler.
    reconciler_status_kind omicron.public.inv_config_reconciler_status_kind NOT NULL,
    -- (foreign key into `inv_omicron_sled_config` table)
    -- only present if `reconciler_status_kind = 'running'`
    reconciler_status_sled_config UUID,
    -- only present if `reconciler_status_kind != 'not-yet-run'`
    reconciler_status_timestamp TIMESTAMPTZ,
    -- only present if `reconciler_status_kind != 'not-yet-run'`
    reconciler_status_duration_secs FLOAT,

    -- Columns making up the zone image resolver's zone manifest description:
    --
    -- The path to the boot disk image file.
    zone_manifest_boot_disk_path TEXT NOT NULL,

    -- The source of the zone manifest on the boot disk: from installinator or
    -- sled-agent (synthetic). NULL means there is an error reading the zone manifest.
    zone_manifest_source omicron.public.inv_zone_manifest_source,
    -- The mupdate ID that created the zone manifest if this is from installinator. If
    -- this is NULL, then either the zone manifest is synthetic or there was an
    -- error reading the zone manifest.
    zone_manifest_mupdate_id UUID,
    -- Message describing the status of the zone manifest on the boot disk. If
    -- this is NULL, then the zone manifest was successfully read, and the
    -- inv_zone_manifest_zone table has entries corresponding to the zone
    -- manifest.
    zone_manifest_boot_disk_error TEXT,

    -- Columns making up the zone image resolver's mupdate override description.
    mupdate_override_boot_disk_path TEXT NOT NULL,
    -- The ID of the mupdate override. NULL means either that the mupdate
    -- override was not found or that we failed to read it -- the two cases are
    -- differentiated by the presence of a non-NULL value in the
    -- mupdate_override_boot_disk_error column.
    mupdate_override_id UUID,
    -- Error reading the mupdate override, if any. If this is NULL then
    -- the mupdate override was either successfully read or is not
    -- present.
    mupdate_override_boot_disk_error TEXT,

    -- The sled's CPU family. This is also duplicated with the `sled` table,
    -- similar to `usable_hardware_threads` and friends above.
    cpu_family omicron.public.sled_cpu_family NOT NULL,

    -- Columns making up the resolver's measurement manifest description
    --
    -- The path to the boot disk file
    measurement_manifest_boot_disk_path TEXT NOT NULL,
    -- The source of the measurement manifest on the boot disk: from
    -- installinator or sled-agent (synthetic). NULL means there is an error
    -- reading the measurement manifest.
    measurement_manifest_source omicron.public.inv_zone_manifest_source,
    -- The mupdate ID that created the measurement manifest if this is from
    -- installinator. If this is NULL, then either the measurement manifest is
    -- synthetic or there was an error reading the measurement manifest.
    measurement_manifest_mupdate_id UUID,
    -- Message describing the status of the measurement manifest on the boot
    -- disk. If this is NULL, then the measurement manifest was successfully
    -- read, and the inv_zone_manifest_measurement table has entries
    -- corresponding to the zone manifest.
    measurement_manifest_boot_disk_error TEXT,

    -- Columns making up the instance manager status on this sled
    --
    -- The update disposition as observed (and acted upon) by the instance
    -- manager. This should usually match the update disposition in the
    -- most-recently-ledgered config, but there can be a lag between the
    -- ledgered config updating and the instance manager being aware of it if
    -- the instance manager is busy.
    --
    -- NULL in this column maps to
    -- `CurrentUpdateDisposition::ConfigNotAvailable`. A non-`NULL` value maps
    -- to `CurrentUpdateDisposition::Known(the_disposition)`.
    instance_manager_update_disposition omicron.public.inv_sled_update_disposition,
    -- Number of VMMs currently registered with the instance manager.
    instance_manager_num_registered_vmms INT8 NOT NULL CHECK (instance_manager_num_registered_vmms >= 0),

    -- ID of the row in the `rack` table that corresponds to this sled's rack
    rack_id UUID NOT NULL,

    -- Columns making up the wicket SSH auth status on this sled
    --
    -- NULL in this column maps to `WicketSshAuthStatus::NoSwitchZone`.
    -- Non-NULL values map to `WicketSshAuthStatus::SwitchZone { .. }`.
    -- `wicket_ssh_auth_last_error` must be NULL if
    -- `wicket_ssh_auth_effective_gen` is NULL. It may or may not be NULL
    -- otherwise (there isn't always a last error).
    wicket_ssh_auth_effective_gen INT8,
    wicket_ssh_auth_last_error TEXT,

    CONSTRAINT wicket_ssh_auth_last_error_only_if_have_effective_gen CHECK (
        wicket_ssh_auth_last_error IS NULL
        OR wicket_ssh_auth_effective_gen IS NOT NULL
    ),

    CONSTRAINT reconciler_status_sled_config_present_if_running CHECK (
        (reconciler_status_kind = 'running'
            AND reconciler_status_sled_config IS NOT NULL)
        OR
        (reconciler_status_kind != 'running'
            AND reconciler_status_sled_config IS NULL)
    ),
    CONSTRAINT reconciler_status_timing_present_unless_not_yet_run CHECK (
        (reconciler_status_kind = 'not-yet-run'
            AND reconciler_status_timestamp IS NULL
            AND reconciler_status_duration_secs IS NULL)
        OR
        (reconciler_status_kind != 'not-yet-run'
            AND reconciler_status_timestamp IS NOT NULL
            AND reconciler_status_duration_secs IS NOT NULL)
    ),

    -- For the zone manifest, there are three valid states:
    -- 1. Successfully read from installinator (has mupdate_id, no error)
    -- 2. Synthetic from sled-agent (no mupdate_id, no error)
    -- 3. Error reading (no mupdate_id, has error)
    --
    -- This is equivalent to Result<OmicronZoneManifestSource, String>.
    CONSTRAINT zone_manifest_consistency CHECK (
        (zone_manifest_source = 'installinator'
            AND zone_manifest_mupdate_id IS NOT NULL
            AND zone_manifest_boot_disk_error IS NULL)
        OR (zone_manifest_source = 'sled-agent'
            AND zone_manifest_mupdate_id IS NULL
            AND zone_manifest_boot_disk_error IS NULL)
        OR (
            zone_manifest_source IS NULL
            AND zone_manifest_mupdate_id IS NULL
            AND zone_manifest_boot_disk_error IS NOT NULL
        )
    ),

    -- For the measurement manifest, there are three valid states:
    -- 1. Successfully read from installinator (has mupdate_id, no error)
    -- 2. Synthetic from sled-agent (no mupdate_id, no error)
    -- 3. Error reading (no mupdate_id, has error)
    --
    -- This is equivalent to Result<OmicronZoneManifestSource, String>.
    CONSTRAINT measurement_manifest_consistency CHECK (
        (measurement_manifest_source = 'installinator'
            AND measurement_manifest_mupdate_id IS NOT NULL
            AND measurement_manifest_boot_disk_error IS NULL)
        OR (measurement_manifest_source = 'sled-agent'
            AND measurement_manifest_mupdate_id IS NULL
            AND measurement_manifest_boot_disk_error IS NULL)
        OR (
            measurement_manifest_source IS NULL
            AND measurement_manifest_mupdate_id IS NULL
            AND measurement_manifest_boot_disk_error IS NOT NULL
        )
    ),

    -- For the mupdate override, three states are valid:
    -- 1. No override, no error
    -- 2. Override, no error
    -- 3. No override, error
    --
    -- This is equivalent to Result<Option<T>, String>.
    CONSTRAINT mupdate_override_consistency CHECK (
        (mupdate_override_id IS NULL
            AND mupdate_override_boot_disk_error IS NOT NULL)
        OR mupdate_override_boot_disk_error IS NULL
    ),

    PRIMARY KEY (inv_collection_id, sled_id)
);

-- This type name starts with "clear_" for legacy reasons. Prefer "remove" in
-- the future.
CREATE TYPE IF NOT EXISTS omicron.public.clear_mupdate_override_boot_success
AS ENUM (
    'cleared',
    'no-override'
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_sled_config_reconciler (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about);
    -- guaranteed to match a row in this collection's `inv_sled_agent`
    sled_id UUID NOT NULL,

    -- Most-recently-reconciled `OmicronSledConfig`
    -- (foreign key into `inv_omicron_sled_config` table)
    last_reconciled_config UUID NOT NULL,

    -- Which internal disk slot did we use at boot?
    --
    -- If not NULL, `boot_disk_slot` must be 0 or 1 (corresponding to M2Slot::A
    -- and M2Slot::B, respectively). The column pair `boot_disk_slot` /
    -- `boot_disk_error` represents a Rust `Result`; one or the other must be
    -- non-NULL, but not both.
    boot_disk_slot INT2 CHECK (boot_disk_slot >= 0 AND boot_disk_slot <= 1),
    boot_disk_error TEXT,
    CONSTRAINT boot_disk_slot_or_error CHECK (
        (boot_disk_slot IS NULL AND boot_disk_error IS NOT NULL)
        OR
        (boot_disk_slot IS NOT NULL AND boot_disk_error IS NULL)
    ),

    -- If either error string is present, there was an error reading the boot
    -- partition for the corresponding M2Slot.
    --
    -- For either or both columns if NULL, there will be a row in
    -- `inv_sled_boot_partition` describing the contents of the boot partition
    -- for the given slot. As above 0=a and 1=b.
    boot_partition_a_error TEXT,
    boot_partition_b_error TEXT,

    -- The names below start with "clear_" for legacy reasons. Prefer "remove"
    -- in the future.
    --
    -- Success removing the mupdate override.
    clear_mupdate_override_boot_success omicron.public.clear_mupdate_override_boot_success,
    -- Error removing the mupdate override.
    clear_mupdate_override_boot_error TEXT,

    -- A message describing the result removing the mupdate override on the
    -- non-boot disk (success or error).
    clear_mupdate_override_non_boot_message TEXT,

    -- Three cases:
    --
    -- 1. No remove_mupdate_override instruction was passed in. All three
    --    columns are NULL.
    -- 2. Removing the override was successful. boot_success is NOT NULL,
    --    boot_error is NULL, and non_boot_message is NOT NULL.
    -- 3. Removing the override failed. boot_success is NULL, boot_error is
    --    NOT NULL, and non_boot_message is NOT NULL.
    CONSTRAINT clear_mupdate_override_consistency CHECK (
        (clear_mupdate_override_boot_success IS NULL
         AND clear_mupdate_override_boot_error IS NULL
         AND clear_mupdate_override_non_boot_message IS NULL)
    OR
        (clear_mupdate_override_boot_success IS NOT NULL
         AND clear_mupdate_override_boot_error IS NULL
         AND clear_mupdate_override_non_boot_message IS NOT NULL)
    OR
        (clear_mupdate_override_boot_success IS NULL
         AND clear_mupdate_override_boot_error IS NOT NULL
         AND clear_mupdate_override_non_boot_message IS NOT NULL)
    ),

    PRIMARY KEY (inv_collection_id, sled_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_sled_boot_partition (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- the boot disk slot (0=M2Slot::A, 1=M2Slot::B)
    boot_disk_slot INT2
        CHECK (boot_disk_slot >= 0 AND boot_disk_slot <= 1) NOT NULL,

    -- SHA256 hash of the artifact; if we have a TUF repo containing this OS
    -- image, this will match the artifact hash of the phase 2 image
    artifact_hash STRING(64) NOT NULL,
    -- The length of the artifact in bytes
    artifact_size INT8 NOT NULL,

    -- Fields comprising the header of the phase 2 image
    header_flags INT8 NOT NULL,
    header_data_size INT8 NOT NULL,
    header_image_size INT8 NOT NULL,
    header_target_size INT8 NOT NULL,
    header_sha256 STRING(64) NOT NULL,
    header_image_name TEXT NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, boot_disk_slot)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_physical_disk (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,
    -- The PCIe physical slot number of the bridge above this disk, as
    -- reported by the sled. This is internal to the board's PCIe topology and
    -- board-specific (the same U.2 bay is numbered differently on Gimlet and
    -- Cosmo); it is not the location printed on the chassis. See `location`
    -- for that. The column is named "slot" for historical reasons; the
    -- corresponding Rust field is `pcie_slot`.
    slot INT8 CHECK (slot >= 0) NOT NULL,

    vendor STRING(63) NOT NULL,
    model STRING(63) NOT NULL,
    serial STRING(63) NOT NULL,

    variant omicron.public.physical_disk_kind NOT NULL,

    -- Where the disk sits in the chassis, as labelled by the sled's hardware
    -- topology (e.g. "N5" for a U.2 bay, "M.2 East" for a boot device). NULL
    -- if the sled did not report one.
    location STRING(63),

    -- PK consisting of:
    -- - Which collection this was
    -- - The sled reporting the disk
    -- - The PCIe slot in which this disk was found
    PRIMARY KEY (inv_collection_id, sled_id, slot)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_nvme_disk_firmware (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,
    -- The PCIe physical slot number of the disk this firmware belongs to;
    -- matches `inv_physical_disk.slot`.
    slot INT8 CHECK (slot >= 0) NOT NULL,

    -- total number of firmware slots the device has
    number_of_slots INT2 CHECK (number_of_slots BETWEEN 1 AND 7) NOT NULL,
    active_slot INT2 CHECK (active_slot BETWEEN 1 AND 7) NOT NULL,
    -- staged firmware slot to be active on reset
    next_active_slot INT2 CHECK (next_active_slot BETWEEN 1 AND 7),
    -- slot1 is distinct in the NVMe spec in the sense that it can be read only
    slot1_is_read_only BOOLEAN NOT NULL,
    -- the firmware version string for each NVMe slot (0 indexed), a NULL means the
    -- slot exists but is empty
    slot_firmware_versions STRING(8)[] NOT NULL CHECK (array_length(slot_firmware_versions, 1) BETWEEN 1 AND 7),

    -- PK consisting of:
    -- - Which collection this was
    -- - The sled reporting the disk
    -- - The PCIe slot in which the disk was found
    PRIMARY KEY (inv_collection_id, sled_id, slot)
);

CREATE TYPE IF NOT EXISTS omicron.public.inv_zpool_health AS ENUM (
    -- The device is online and functioning.
    'online',
    -- One or more components are degraded or faulted, but sufficient replicas
    -- exist to continue functioning.
    'degraded',
    -- One or more components are degraded or faulted, and insufficient replicas
    -- exist to continue functioning.
    'faulted',
    -- The device was explicitly taken offline by "zpool offline".
    'offline',
    -- The device was physically removed.
    'removed',
    -- The device could not be opened.
    'unavailable'
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_zpool (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,

    -- The control plane ID of the zpool
    id UUID NOT NULL,
    sled_id UUID NOT NULL,
    total_size INT NOT NULL,
    health omicron.public.inv_zpool_health NOT NULL,

    -- PK consisting of:
    -- - Which collection this was
    -- - The sled reporting the disk
    -- - The slot in which this disk was found
    PRIMARY KEY (inv_collection_id, sled_id, id)
);

-- Allow looking up the most recent Zpool by ID
CREATE INDEX IF NOT EXISTS inv_zpool_by_id_and_time ON omicron.public.inv_zpool (id, time_collected DESC);

CREATE TABLE IF NOT EXISTS omicron.public.inv_dataset (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    sled_id UUID NOT NULL,

    -- The control plane ID of the dataset.
    -- This is nullable because datasets have been historically
    -- self-managed by the Sled Agent, and some don't have explicit UUIDs.
    id UUID,

    name TEXT NOT NULL,
    available INT8 NOT NULL,
    used INT8 NOT NULL,
    quota INT8,
    reservation INT8,
    compression TEXT NOT NULL,

    -- PK consisting of:
    -- - Which collection this was
    -- - The sled reporting the disk
    -- - The name of this dataset
    PRIMARY KEY (inv_collection_id, sled_id, name)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_omicron_sled_config (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- ID of this sled config. A given inventory report from a sled agent may
    -- contain 0-3 sled configs, so we generate these IDs on insertion and
    -- record them as the foreign keys in `inv_sled_agent`.
    id UUID NOT NULL,

    -- config generation
    generation INT8 NOT NULL,

    -- remove mupdate override ID, if set
    remove_mupdate_override UUID,

    -- desired artifact hash for internal disk slots' boot partitions
    -- NULL is translated to `HostPhase2DesiredContents::CurrentContents`
    host_phase_2_desired_slot_a STRING(64),
    host_phase_2_desired_slot_b STRING(64),

    -- the set of artifact hashes used with trust quorum, can be empty
    measurements STRING(64)[],

    -- current update disposition, controlling whether new VMM registrations are
    -- accepted
    update_disposition omicron.public.inv_sled_update_disposition NOT NULL,

    -- generation of wicket SSH auth settings recorded by this sled-config
    --
    -- to rehydrate this to the full settings, look up this generation in the
    -- relevant `wicket_ssh_auth*` tables.
    wicket_ssh_auth_generation INT8 NOT NULL,

    PRIMARY KEY (inv_collection_id, id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_single_measurements (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- full path to the measurement file
    path TEXT NOT NULL,

    -- error message; if NULL, an "ok" result
    error_message TEXT,

    PRIMARY KEY (inv_collection_id, sled_id, path)
);


CREATE TABLE IF NOT EXISTS omicron.public.inv_last_reconciliation_disk_result (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- unique id for this physical disk
    disk_id UUID NOT NULL,

    -- error message; if NULL, an "ok" result
    error_message TEXT,

    PRIMARY KEY (inv_collection_id, sled_id, disk_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_last_reconciliation_dataset_result (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- unique id for this dataset
    dataset_id UUID NOT NULL,

    -- error message; if NULL, an "ok" result
    error_message TEXT,

    PRIMARY KEY (inv_collection_id, sled_id, dataset_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_last_reconciliation_orphaned_dataset (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- These three columns compose a `DatasetName`. Other tables that store a
    -- `DatasetName` use a nullable `zone_name` (since it's only supposed to be
    -- set for datasets with `kind = 'zone'`). This table instead uses the empty
    -- string for non-'zone' kinds, which allows the column to be NOT NULL and
    -- hence be a member of our primary key. (We have no other unique ID to
    -- distinguish different `DatasetName`s.)
    pool_id UUID NOT NULL,
    kind omicron.public.dataset_kind NOT NULL,
    zone_name TEXT NOT NULL,
    CONSTRAINT zone_name_for_zone_kind CHECK (
      (kind != 'zone' AND zone_name = '') OR
      (kind = 'zone' AND zone_name != '')
    ),

    reason TEXT NOT NULL,

    -- The control plane ID of the dataset.
    -- This is nullable because this is attached as the `oxide:uuid` property in
    -- ZFS, and we can't guarantee it exists for any given dataset.
    id UUID,

    -- Properties of the dataset at the time we detected it was an orphan.
    mounted BOOL NOT NULL,
    available INT8 NOT NULL,
    used INT8 NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, pool_id, kind, zone_name)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_last_reconciliation_zone_result (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- unique id for this zone
    zone_id UUID NOT NULL,

    -- error message; if NULL, an "ok" result
    error_message TEXT,

    PRIMARY KEY (inv_collection_id, sled_id, zone_id)
);

-- A table describing a single measurement file within a measurement manifest
-- collected by inventory
CREATE TABLE IF NOT EXISTS omicron.public.inv_zone_manifest_measurement (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- measurement file name, part of the primary key within this table.
    measurement_file_name TEXT NOT NULL,

    -- The full path to the file.
    path TEXT NOT NULL,

    -- The expected file size.
    expected_size INT8 NOT NULL,

    -- The expected hash.
    expected_sha256 STRING(64) NOT NULL,

    -- The error while reading the zone or matching it to the manifest, if any.
    -- NULL indicates success.
    error TEXT ,

    PRIMARY KEY (inv_collection_id, sled_id, measurement_file_name)
);


-- A table describing a single zone within a zone manifest collected by inventory.
CREATE TABLE IF NOT EXISTS omicron.public.inv_zone_manifest_zone (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- Zone file name, part of the primary key within this table.
    zone_file_name TEXT NOT NULL,

    -- The full path to the file.
    path TEXT NOT NULL,

    -- The expected file size.
    expected_size INT8 NOT NULL,

    -- The expected hash.
    expected_sha256 STRING(64) NOT NULL,

    -- The error while reading the zone or matching it to the manifest, if any.
    -- NULL indicates success.
    error TEXT,

    PRIMARY KEY (inv_collection_id, sled_id, zone_file_name)
);

-- A table describing status for a single zone manifest on a non-boot disk
-- collected by inventory.
CREATE TABLE IF NOT EXISTS omicron.public.inv_zone_manifest_non_boot (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- unique ID for this non-boot disk
    non_boot_zpool_id UUID NOT NULL,

    -- The full path to the zone manifest.
    path TEXT NOT NULL,

    -- Whether the non-boot disk is in a valid state.
    is_valid BOOLEAN NOT NULL,

    -- A message attached to this disk.
    message TEXT NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, non_boot_zpool_id)
);

-- A table describing status for a single measurement manifest on a non-boot disk
-- collected by inventory.
CREATE TABLE IF NOT EXISTS omicron.public.inv_measurement_manifest_non_boot (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- unique ID for this non-boot disk
    non_boot_zpool_id UUID NOT NULL,

    -- The full path to the measurement manifest.
    path TEXT NOT NULL,

    -- Whether the non-boot disk is in a valid state.
    is_valid BOOLEAN NOT NULL,

    -- A message attached to this disk.
    message TEXT NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, non_boot_zpool_id)
);

-- A table describing status for a single mupdate override on a non-boot disk
-- collected by inventory.
CREATE TABLE IF NOT EXISTS omicron.public.inv_mupdate_override_non_boot (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a sled will report an id that we don't know about)
    sled_id UUID NOT NULL,

    -- unique id for this non-boot disk
    non_boot_zpool_id UUID NOT NULL,

    -- The full path to the mupdate override file.
    path TEXT NOT NULL,

    -- Whether the non-boot disk is in a valid state.
    is_valid BOOLEAN NOT NULL,

    -- A message attached to this disk.
    message TEXT NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, non_boot_zpool_id)
);

CREATE TYPE IF NOT EXISTS omicron.public.zone_type AS ENUM (
  'boundary_ntp',
  'clickhouse',
  'clickhouse_keeper',
  'clickhouse_server',
  'cockroach_db',
  'crucible',
  'crucible_pantry',
  'external_dns',
  'internal_dns',
  'internal_ntp',
  'nexus',
  'oximeter'
);

CREATE TYPE IF NOT EXISTS omicron.public.inv_zone_image_source AS ENUM (
    'install_dataset',
    'artifact'
);

-- `zones` portion of an `OmicronSledConfig` observed from sled-agent
CREATE TABLE IF NOT EXISTS omicron.public.inv_omicron_sled_config_zone (
    -- where this observation came from
    inv_collection_id UUID NOT NULL,

    -- (foreign key into `inv_omicron_sled_config` table)
    sled_config_id UUID NOT NULL,

    -- unique id for this zone
    id UUID NOT NULL,
    zone_type omicron.public.zone_type NOT NULL,

    -- SocketAddr of the "primary" service for this zone
    -- (what this describes varies by zone type, but all zones have at least one
    -- service in them)
    primary_service_ip INET NOT NULL,
    primary_service_port INT4
        CHECK (primary_service_port BETWEEN 0 AND 65535)
        NOT NULL,

    -- The remaining properties may be NULL for different kinds of zones.  The
    -- specific constraints are not enforced at the database layer, basically
    -- because it's really complicated to do that and it's not obvious that it's
    -- worthwhile.

    -- Some zones have a second service.  Like the primary one, the meaning of
    -- this is zone-type-dependent.  This should be used for additional underlay
    -- IPs, _not_ external IP addresses.  Those are stored in the child table
    -- `inv_omicron_sled_config_zone_external_ip` with a reference to this row.
    second_service_ip INET,
    second_service_port INT4
        CHECK (second_service_port IS NULL
        OR second_service_port BETWEEN 0 AND 65535),

    -- Zones may have an associated dataset.  They're currently always on a U.2.
    -- The only thing we need to identify it here is the name of the zpool that
    -- it's on.
    dataset_zpool_name TEXT,

    -- Zones with external IPs have an associated NIC and sockaddr for listening
    -- (first is a foreign key into `inv_omicron_sled_config_zone_nic`)
    nic_id UUID,

    -- Properties for internal DNS servers
    -- address attached to this zone from outside the sled's subnet
    dns_gz_address INET,
    dns_gz_address_index INT8,

    -- Properties for boundary NTP zones
    -- these define upstream servers we need to contact
    ntp_ntp_servers TEXT[],
    ntp_dns_servers INET[],
    ntp_domain TEXT,

    -- Properties specific to Nexus zones
    nexus_external_tls BOOLEAN,
    nexus_external_dns_servers INET ARRAY,

    -- TODO: This is nullable for backwards compatibility.
    -- Eventually, that nullability should be removed.
    filesystem_pool UUID,

    -- zone image source
    image_source omicron.public.inv_zone_image_source NOT NULL,
    image_artifact_sha256 STRING(64),

    -- Nexus lockstep service port, used only by Nexus zones
    nexus_lockstep_port INT4
        CHECK (nexus_lockstep_port IS NULL OR nexus_lockstep_port BETWEEN 0 AND 65535),

    CONSTRAINT zone_image_source_artifact_hash_present CHECK (
        (image_source = 'artifact'
            AND image_artifact_sha256 IS NOT NULL)
        OR
        (image_source != 'artifact'
            AND image_artifact_sha256 IS NULL)
    ),

    CONSTRAINT nexus_lockstep_port_for_nexus_zones CHECK (
        (zone_type = 'nexus' AND nexus_lockstep_port IS NOT NULL)
        OR
        (zone_type != 'nexus' AND nexus_lockstep_port IS NULL)
    ),

    PRIMARY KEY (inv_collection_id, sled_config_id, id)
);

CREATE INDEX IF NOT EXISTS inv_omicron_sled_config_zone_nic_id
    ON omicron.public.inv_omicron_sled_config_zone (nic_id)
    STORING (
        primary_service_ip,
        second_service_ip
    );

CREATE TABLE IF NOT EXISTS omicron.public.inv_omicron_sled_config_zone_nic (
    -- where this observation came from
    inv_collection_id UUID NOT NULL,

    sled_config_id UUID NOT NULL,
    id UUID NOT NULL,
    name TEXT NOT NULL,
    -- NOTE: `ip` and `subnet` hold the IPv4 address and subnet, despite the
    -- names. We kept the original names because renaming columns is not
    -- idempotent in CRDB as of today.
    ip INET,
    mac INT8 NOT NULL,
    subnet INET,
    vni INT8 NOT NULL,
    is_primary BOOLEAN NOT NULL,
    slot INT2 NOT NULL,
    ipv6 INET,
    ipv6_subnet INET,

    PRIMARY KEY (inv_collection_id, sled_config_id, id),

    -- A NIC must have at least one IP family, and may have both.
    CONSTRAINT at_least_one_ip_address CHECK (
        ip IS NOT NULL OR ipv6 IS NOT NULL
    ),

    -- Each family's address and subnet are present together or not at all.
    CONSTRAINT ip_and_subnet_consistent CHECK (
        (ip IS NULL) = (subnet IS NULL) AND
        (ipv6 IS NULL) = (ipv6_subnet IS NULL)
    )
);

-- The external IP addresses of a zone in an `inv_omicron_sled_config_zone`.
--
-- Zones with external networking (Nexus, external DNS, boundary NTP) have one
-- or more external IPs.  There is one row here per external IP.  The kind of
-- external IP is inferred from the owning zone's `zone_type` together with
-- which ports are set:
--
--   - Nexus:        a floating IP (`ip` only).
--   - External DNS: a floating IP with a port (`ip` + `port`). Note that the
--     port here isn't really part of the external IP definition, but it's used
--     to tell the DNS server which port to listen on.
--   - Boundary NTP: an SNAT IP (`ip` + `snat_first_port` + `snat_last_port`).
CREATE TABLE IF NOT EXISTS omicron.public.inv_omicron_sled_config_zone_external_ip (
    -- where this observation came from
    inv_collection_id UUID NOT NULL,

    -- foreign key into the `inv_omicron_sled_config` table
    sled_config_id UUID NOT NULL,

    -- foreign key into the `inv_omicron_sled_config_zone` table
    zone_id UUID NOT NULL,

    -- the external IP address itself
    ip INET NOT NULL,

    -- the port for a floating IP with an address (external DNS); NULL otherwise
    port INT4
        CHECK (port IS NULL OR port BETWEEN 0 AND 65535),

    -- the SNAT port range (boundary NTP); NULL otherwise
    snat_first_port INT4
        CHECK (snat_first_port IS NULL OR snat_first_port BETWEEN 0 AND 65535),
    snat_last_port INT4
        CHECK (snat_last_port IS NULL OR snat_last_port BETWEEN 0 AND 65535),

    -- must provide both SNAT ports
    CONSTRAINT both_snat_ports CHECK (
        (snat_first_port IS NULL) = (snat_last_port IS NULL)
    ),

    -- may not provide _both_ `port` and any SNAT port
    CONSTRAINT only_port_or_snat_ports CHECK (
        NOT ((port IS NOT NULL) AND (snat_first_port IS NOT NULL))
    ),

    PRIMARY KEY (inv_collection_id, sled_config_id, zone_id, ip)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_omicron_sled_config_dataset (
    -- where this observation came from
    inv_collection_id UUID NOT NULL,

    -- foreign key into the `inv_omicron_sled_config` table
    sled_config_id UUID NOT NULL,
    id UUID NOT NULL,

    pool_id UUID NOT NULL,
    kind omicron.public.dataset_kind NOT NULL,
    -- Only valid if kind = zone
    zone_name TEXT,

    quota INT8,
    reservation INT8,
    compression TEXT NOT NULL,

    CONSTRAINT zone_name_for_zone_kind CHECK (
      (kind != 'zone') OR
      (kind = 'zone' AND zone_name IS NOT NULL)
    ),

    PRIMARY KEY (inv_collection_id, sled_config_id, id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_omicron_sled_config_disk (
    -- where this observation came from
    inv_collection_id UUID NOT NULL,

    -- foreign key into the `inv_omicron_sled_config` table
    sled_config_id UUID NOT NULL,
    id UUID NOT NULL,

    vendor TEXT NOT NULL,
    serial TEXT NOT NULL,
    model TEXT NOT NULL,

    pool_id UUID NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_config_id, id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_clickhouse_keeper_membership (
    inv_collection_id UUID NOT NULL,
    queried_keeper_id INT8 NOT NULL,
    leader_committed_log_index INT8 NOT NULL,
    raft_config INT8[] NOT NULL,

    PRIMARY KEY (inv_collection_id, queried_keeper_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_cockroachdb_status (
    inv_collection_id UUID NOT NULL,
    node_id TEXT NOT NULL,
    ranges_underreplicated INT8,
    liveness_live_nodes INT8,

    PRIMARY KEY (inv_collection_id, node_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_ntp_timesync (
    inv_collection_id UUID NOT NULL,
    zone_id UUID NOT NULL,
    synced BOOL NOT NULL,

    PRIMARY KEY (inv_collection_id, zone_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_internal_dns (
    inv_collection_id UUID NOT NULL,
    zone_id UUID NOT NULL,
    generation INT8 NOT NULL,
    PRIMARY KEY (inv_collection_id, zone_id)
);

CREATE TYPE IF NOT EXISTS omicron.public.inv_svc_enabled_not_online_state AS ENUM (
    'offline',
    'degraded',
    'maintenance',
    'unrecognized'
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_svc_enabled_not_online (
    inv_collection_id UUID NOT NULL,
    sled_id UUID NOT NULL,
    id UUID NOT NULL,
    -- This represents an error when calling the `svcs` command.
    -- This column will always be NULL unless something went very wrong and we
    -- were unable to retrieve any information from the state of the services
    -- due to a command error.
    svcs_cmd_error TEXT,
    time_of_status TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, id)
);

CREATE UNIQUE INDEX IF NOT EXISTS inv_svc_enabled_not_online_collection_by_sled
    ON omicron.public.inv_svc_enabled_not_online (inv_collection_id, sled_id);

CREATE TABLE IF NOT EXISTS omicron.public.inv_svc_enabled_not_online_service (
    inv_collection_id UUID NOT NULL,
    sled_id UUID NOT NULL,
    id UUID NOT NULL,
    fmri TEXT NOT NULL,
    zone TEXT NOT NULL,
    state omicron.public.inv_svc_enabled_not_online_state NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_svc_enabled_not_online_parse_error (
    inv_collection_id UUID NOT NULL,
    sled_id UUID NOT NULL,
    id UUID NOT NULL,
    error_message TEXT NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, id)
);

CREATE TYPE IF NOT EXISTS omicron.public.fmd_inventory_error_kind AS ENUM (
    -- Catch-all for FMD-side failures: daemon unreachable, listing cases
    -- or resources failed, or the platform doesn't have FMD at all. The
    -- accompanying `error_message` carries specifics.
    'fmd_error',
    -- Number of FMD cases reported by the sled exceeded the producer's
    -- limit; no partial data is recorded.
    'too_many_cases',
    -- Number of FMD resources reported by the sled exceeded the limit;
    -- no partial data is recorded.
    'too_many_resources'
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_fmd_status (
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- guaranteed to match a row in this collection's `inv_sled_agent`
    sled_id UUID NOT NULL,
    -- Classifies the failure mode when FMD inventory collection failed.
    -- NULL iff `error_message` is NULL (FMD was successfully collected).
    error_kind omicron.public.fmd_inventory_error_kind,
    -- Display() of the original error; informational only, do not parse.
    -- The `error_kind` discriminator is the structured signal.
    -- NULL iff `error_kind` is NULL.
    error_message TEXT,

    CONSTRAINT error_kind_and_message_together CHECK (
        (error_kind IS NULL) = (error_message IS NULL)
    ),

    PRIMARY KEY (inv_collection_id, sled_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_fmd_host_case (
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- guaranteed to match a row in this collection's `inv_sled_agent`
    sled_id UUID NOT NULL,
    case_id UUID NOT NULL,
    code TEXT NOT NULL,
    url TEXT NOT NULL,
    -- The full FMD fault event payload as JSON, if present. Stored as
    -- JSONB without parsing — Nexus does not interpret the FMD event
    -- schema. JSONB normalizes whitespace and key order, so the value is
    -- preserved structurally (not byte-for-byte) for downstream tooling
    -- (e.g. omdb).
    event JSONB,

    PRIMARY KEY (inv_collection_id, sled_id, case_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.inv_fmd_resource (
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- guaranteed to match a row in this collection's `inv_sled_agent`
    sled_id UUID NOT NULL,
    resource_id UUID NOT NULL,
    -- Fault Management Resource Identifier
    -- (e.g. "dev:////pci@af,0/pci1022,1483@3,5").
    fmri TEXT NOT NULL,
    -- (foreign key into `inv_fmd_host_case`, with the same
    -- (inv_collection_id, sled_id))
    case_id UUID NOT NULL,
    faulty BOOL NOT NULL,
    unusable BOOL NOT NULL,
    invisible BOOL NOT NULL,

    PRIMARY KEY (inv_collection_id, sled_id, resource_id)
);


-- Description of the presence or absence of a component, as reported by a SP.
--
--  The presence of some components may vary based on the power state of the
-- sled (e.g., components that time out or appear unavailable if the sled is in
-- A2 may become present when the sled moves to A0).
CREATE TYPE IF NOT EXISTS omicron.public.sp_component_presence AS ENUM (
    -- The component is present.
    'present',
    -- The component is not present.
    'not_present',
    -- The component is present but in a failed or faulty state.
    'failed',
    -- The SP is unable to determine the presence of the component.
    'unavailable',
    -- The SP's attempt to determine the presence of the component timed out.
    'timeout',
    -- The SP's attempt to determine the presence of the component failed.
    'error'
);

-- The location of a power supply unit (PSU) in a power shelf.
--
-- This is determined from the SP-reported component ID, and can be converted
-- back into that value when requesting additional data from that SP.
CREATE TYPE IF NOT EXISTS omicron.public.inv_psu_slot AS ENUM (
    'PSU0',
    'PSU1',
    'PSU2',
    'PSU3',
    'PSU4',
    'PSU5'
);


-- inventory table for power supply units (PSUs) in a power shelf
CREATE TABLE IF NOT EXISTS omicron.public.inv_power_shelf_psu (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,
    -- when this observation was made
    time_collected TIMESTAMPTZ NOT NULL,
    -- which MGS instance reported this data
    source TEXT NOT NULL,
    -- baseboard of the power shelf controller which told us about this PSU
    -- (foreign key into `hw_baseboard_id` table)
    psc_baseboard_id UUID NOT NULL,

    -- which slot in the power shelf this record represents. this is determined
    -- based on the SP component ID reported by the SP's inventory response.
    location omicron.public.inv_psu_slot NOT NULL,

    -- the SP-reported presence value for this PSU.
    presence omicron.public.sp_component_presence NOT NULL,

    -- the Hubris device type string reported by the SP's inventory.
    --
    -- this identifies which Hubris driver is used to communicate with the PSU,
    -- and is a property of the SP's Hubris image, not a value reported by the
    -- PSU itself.
    hubris_device_type TEXT NOT NULL,

    -- PMBus vital product data reported by the PSU. these fields are present
    -- when the VPD was collected successfully, and are null if it was not, or
    -- if the PSU is not present.
    mfr_id TEXT,
    mfr_model TEXT,
    mfr_location TEXT,
    -- the value of the PMBus "MFR_REVISION" command. This is used by Murata to
    -- represent the firmware revisions of the PSU's primary and secondary MCUs.
    mfr_revision TEXT,
    mfr_date TEXT,
    mfr_serial TEXT,

    -- an error that occurred while reading PMBus VPD. this is NULL if the VPD
    -- fields are present or if the PSU is not present, and is set if the
    -- VPD fields are NULL because an attempt to read the VPD failed.
    vpd_error TEXT,

    CONSTRAINT vpd_result_valid CHECK (
        (
            presence != 'not_present'
            AND vpd_error IS NULL
            AND mfr_id IS NOT NULL
            AND mfr_model IS NOT NULL
            AND mfr_revision IS NOT NULL
            AND mfr_location IS NOT NULL
            AND mfr_date IS NOT NULL
            AND mfr_serial IS NOT NULL
        ) OR (
            presence != 'not_present'
            AND vpd_error IS NOT NULL
            AND mfr_id IS NULL
            AND mfr_model IS NULL
            AND mfr_revision IS NULL
            AND mfr_location IS NULL
            AND mfr_date IS NULL
            AND mfr_serial IS NULL
        ) OR (
            presence = 'not_present'
            AND vpd_error IS NULL
            AND mfr_id IS NULL
            AND mfr_model IS NULL
            AND mfr_revision IS NULL
            AND mfr_location IS NULL
            AND mfr_date IS NULL
            AND mfr_serial IS NULL
        )
    ),


    PRIMARY KEY (inv_collection_id, psc_baseboard_id, location)
);

-- Inventory of other racks discovered via DDM that are not necessarily part of
-- the multirack cluster yet.
CREATE TABLE IF NOT EXISTS omicron.public.inv_discovered_rack (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- This is the same id that gets used in the `rack` table if/when the rack
    -- is adopted:
    rack_id UUID NOT NULL,

    -- The IPv6 underlay /56 prefix for the rack:
    rack_subnet INET NOT NULL,

    -- Underlay address of the sled running the multirack join service:
    join_service_ip INET NOT NULL,

    -- Port the sled agent running the multirack join service is listening on:
    join_service_port INT4 NOT NULL
        CHECK (join_service_port BETWEEN 0 AND 65535) DEFAULT 12345,

    -- Only allow IPv6 INET values for rack_subnet:
    CONSTRAINT rack_subnet_family CHECK (
        family(rack_subnet) = 6
    ),
    -- Enforce the correct length of the rack subnet:
    CONSTRAINT rack_subnet_prefix CHECK (
        masklen(rack_subnet) = 56
    ),

    PRIMARY KEY (inv_collection_id, rack_id)
);

-- Inventory of sleds on other racks discovered via the multirack join service.
CREATE TABLE IF NOT EXISTS omicron.public.inv_discovered_sled (
    -- where this observation came from
    -- (foreign key into `inv_collection` table)
    inv_collection_id UUID NOT NULL,

    -- This is the same id the sled-agent uses to upsert itself into the `sled`
    -- table if/when the sled is adopted:
    sled_id UUID NOT NULL,

    -- Foreign key into `inv_discovered_rack` for the same collection:
    rack_id UUID NOT NULL,

    -- Baseboard info about the sled:
    part_number STRING(63) NOT NULL,
    serial_number STRING(63) NOT NULL,

    -- The IPv6 underlay /64 prefix for the sled:
    sled_subnet INET NOT NULL,

    -- Whether the join service reports the sled-agent as started:
    sled_agent_started BOOL NOT NULL,
    -- The most recent error seen starting the sled-agent, if any:
    last_start_error_seen TEXT,

    -- Only allow IPv6 INET values for sled_subnet:
    CONSTRAINT sled_subnet_family CHECK (
        family(sled_subnet) = 6
    ),
    -- Enforce the correct length of the sled subnet:
    CONSTRAINT sled_subnet_prefix CHECK (
        masklen(sled_subnet) = 64
    ),

    -- Once the sled-agent starts successfully, we no longer want to track the
    -- last error seen:
    CONSTRAINT start_error_is_null_if_started CHECK (
        (NOT sled_agent_started) OR (last_start_error_seen IS NULL)
    ),

    PRIMARY KEY (inv_collection_id, sled_id)
);

CREATE TYPE IF NOT EXISTS omicron.public.reconfigurator_disruption_policy AS ENUM (
    'terminate',
    'migrate_or_terminate',
    'migrate_only'
);

CREATE TYPE IF NOT EXISTS omicron.public.sled_update_reboot_policy AS ENUM (
    'immediate_no_evacuation',
    'evacuate'
);

/*
 * Various runtime configuration switches for reconfigurator
 *
 * Each configuration option is a single column in a row, and the whole row
 * of configurations is updated atomically. The latest `version` is the active
 * configuration.
 *
 * See https://github.com/oxidecomputer/omicron/issues/8253 for more details.
 */
CREATE TABLE IF NOT EXISTS omicron.public.reconfigurator_config (
    -- Monotonically increasing version for all bp_targets
    version INT8 PRIMARY KEY,

    -- Enable the planner background task
    planner_enabled BOOL NOT NULL DEFAULT FALSE,

    -- The time at which the configuration for a version was set
    time_modified TIMESTAMPTZ NOT NULL,

    -- Enable the TUF repo pruner background task
    tuf_repo_pruner_enabled BOOL NOT NULL,

    -- How to disrupt instances during updates.
    disruption_policy omicron.public.reconfigurator_disruption_policy NOT NULL,

    -- Enable the blueprint pruner background task
    blueprint_pruner_enabled BOOL NOT NULL,

    -- Number of recent target blueprints that the blueprint pruner keeps
    blueprint_pruner_nkeep INT8 NOT NULL,

    -- How the planner schedules updates that induce sled reboots
    sled_update_reboot_policy omicron.public.sled_update_reboot_policy NOT NULL
);

/*
 * System-level blueprints
 *
 * See RFD 457 and 459 for context.
 *
 * A blueprint describes a potential system configuration. The primary table is
 * the `blueprint` table, which stores only a small amount of metadata about the
 * blueprint. The bulk of the information is stored in the `bp_*` tables below,
 * each of which references back to `blueprint` by ID.
 *
 * `bp_target` describes the "target blueprints" of the system. Insertion must
 * follow a strict set of rules:
 *
 * * The first target blueprint must have version=1, and must have no parent
 *   blueprint.
 * * The Nth target blueprint must have version=N, and its parent blueprint must
 *   be the blueprint that was the target at version=N-1.
 *
 * The result is that the current target blueprint can always be found by
 * looking at the maximally-versioned row in `bp_target`, and there is a linear
 * history from that blueprint all the way back to the version=1 blueprint. We
 * will eventually prune old blueprint targets, so it will not always be
 * possible to view the entire history.
 *
 * `bp_omicron_zone` and `bp_omicron_zone_nic` are nearly identical to their
 * `inv_*` counterparts, and record the `OmicronZoneConfig`s for each sled.
 */

CREATE TYPE IF NOT EXISTS omicron.public.bp_zone_disposition AS ENUM (
    'in_service',
    'expunged'
);

CREATE TYPE IF NOT EXISTS omicron.public.bp_dataset_disposition AS ENUM (
    'in_service',
    'expunged'
);

CREATE TYPE IF NOT EXISTS omicron.public.bp_physical_disk_disposition AS ENUM (
    'in_service',
    'expunged'
);

CREATE TYPE IF NOT EXISTS omicron.public.bp_source AS ENUM (
    'rss',
    'planner',
    'reconfigurator_cli_edit',
    'test'
);

-- list of all blueprints
CREATE TABLE IF NOT EXISTS omicron.public.blueprint (
    id UUID PRIMARY KEY,

    -- This is effectively a foreign key back to this table; however, it is
    -- allowed to be NULL: the initial blueprint has no parent. Additionally,
    -- it may be non-NULL but no longer reference a row in this table: once a
    -- child blueprint has been created from a parent, it's possible for the
    -- parent to be deleted. We do not NULL out this field on such a deletion,
    -- so we can always see that there had been a particular parent even if it's
    -- now gone.
    parent_blueprint_id UUID,

    -- These fields are for debugging only.
    time_created TIMESTAMPTZ NOT NULL,
    creator TEXT NOT NULL,
    comment TEXT NOT NULL,

    -- identifies the latest internal DNS version when blueprint planning began
    internal_dns_version INT8 NOT NULL,
    -- identifies the latest external DNS version when blueprint planning began
    external_dns_version INT8 NOT NULL,
    -- identifies the CockroachDB state fingerprint when blueprint planning began
    cockroachdb_fingerprint TEXT NOT NULL,

    -- CockroachDB settings managed by blueprints.
    --
    -- We use NULL in these columns to reflect that blueprint execution should
    -- not modify the option; we're able to do this because CockroachDB settings
    -- require the value to be the correct type and not NULL. There is no value
    -- that represents "please reset this setting to the default value"; that is
    -- represented by the presence of the default value in that field.
    --
    -- `cluster.preserve_downgrade_option`
    cockroachdb_setting_preserve_downgrade TEXT,

    -- The smallest value of the target_release table's generation field that's
    -- accepted by the blueprint.
    --
    -- For example, let's say that the current target release generation is 5.
    -- Then, when reconfigurator detects a MUPdate:
    --
    -- * the target release is ignored in favor of the install dataset
    -- * this field is set to 6
    --
    -- Once an operator sets a new target release, its generation will be 6 or
    -- higher. Reconfigurator will then know that it is back in charge of
    -- driving the system to the target release.
    --
    -- This is set to 1 by default in application code.
    target_release_minimum_generation INT8 NOT NULL,

    -- The generation of the active group of Nexus instances
    nexus_generation INT8 NOT NULL,

    -- The source of this blueprint
    source omicron.public.bp_source NOT NULL,

    -- The generation of the collective set of all external networking config
    -- described by the blueprint
    external_networking_generation INT8 NOT NULL,

    -- These columns describe the inventory collection that this blueprint
    -- reflects.  They are currently used for debugging, but they may be used
    -- for other purposes in the future.  They are either all NULL (if it's not
    -- known which collection the blueprint reflects) or all non-NULL.
    -- Like `parent_blueprint_id`, `reflects_collection_id` is not a real
    -- foreign key because the collection may have since been deleted.
    reflects_collection_id UUID,
    reflects_collection_time_started TIMESTAMPTZ,
    reflects_collection_time_done TIMESTAMPTZ,

    CONSTRAINT reflects_collection_all_or_none CHECK (
        (reflects_collection_id IS NULL) =
            (reflects_collection_time_started IS NULL) AND
        (reflects_collection_id IS NULL) =
            (reflects_collection_time_done IS NULL)
    )
);

-- table describing both the current and historical target blueprints of the
-- system
CREATE TABLE IF NOT EXISTS omicron.public.bp_target (
    -- Monotonically increasing version for all bp_targets
    version INT8 PRIMARY KEY,

    -- Effectively a foreign key into the `blueprint` table, but may reference a
    -- blueprint that has been deleted (if this target is no longer the current
    -- target: the current target must not be deleted).
    blueprint_id UUID NOT NULL,

    -- Is this blueprint enabled?
    --
    -- Currently, we have no code that acts on this value; however, it exists as
    -- an escape hatch once we have automated blueprint planning and execution.
    -- An operator can set the current blueprint to disabled, which should stop
    -- planning and execution (presumably until a support case can address
    -- whatever issue the update system is causing).
    enabled BOOL NOT NULL,

    -- Timestamp for when this blueprint was made the current target
    time_made_target TIMESTAMPTZ NOT NULL
);


CREATE TYPE IF NOT EXISTS omicron.public.bp_sled_measurements AS ENUM (
    'unknown',
    'install_dataset',
    'artifacts'
);

-- The availability half of a sled's update disposition in a blueprint.
CREATE TYPE IF NOT EXISTS omicron.public.sled_update_availability AS ENUM (
    -- Available for use for all provisions.
    'available',
    -- Disallowed for all use + migratable instances are being evacuated.
    'evacuating'
);

-- metadata associated with a single sled in a blueprint
CREATE TABLE IF NOT EXISTS omicron.public.bp_sled_metadata (
    -- foreign key into `blueprint` table
    blueprint_id UUID NOT NULL,

    sled_id UUID NOT NULL,
    sled_state omicron.public.sled_state NOT NULL,

    sled_agent_generation INT8 NOT NULL,
    -- NULL means do not remove any overrides
    remove_mupdate_override UUID,

    -- desired artifact hash for internal disk slots' boot partitions
    -- NULL is translated to
    -- `BlueprintHostPhase2DesiredContents::CurrentContents`
    host_phase_2_desired_slot_a STRING(64),
    host_phase_2_desired_slot_b STRING(64),

    -- the sled's /64 subnet on the underlay address
    subnet INET NOT NULL,

    -- the last allocated IP within `subnet` used by the blueprint
    last_allocated_ip_subnet_offset INT4
        CHECK (last_allocated_ip_subnet_offset BETWEEN 0 AND 65535)
        NOT NULL,

    -- the measurements for this sled
    measurements omicron.public.bp_sled_measurements NOT NULL,

    -- the sled's update disposition
    update_disposition_generation INT8 NOT NULL,
    update_availability omicron.public.sled_update_availability NOT NULL,
    update_disruption_policy omicron.public.reconfigurator_disruption_policy,

    -- a disruption policy is recorded iff the sled is evacuating
    CONSTRAINT update_disruption_policy_set_iff_evacuating CHECK (
        (update_availability = 'evacuating')
            = (update_disruption_policy IS NOT NULL)
    ),

    -- wicket SSH auth generation; to hydrate this into the full wicket SSH auth
    -- setting, consult the `wicket_ssh_auth*` tables.
    wicket_ssh_auth_generation INT8 NOT NULL,

    PRIMARY KEY (blueprint_id, sled_id)
);

-- description of measurements specified in a blueprint
CREATE TABLE IF NOT EXISTS omicron.public.bp_single_measurements (
    -- foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,
    sled_id UUID NOT NULL,

    image_artifact_sha256 STRING(64) NOT NULL,
    PRIMARY KEY (blueprint_id, sled_id, image_artifact_sha256)
);

-- description of omicron physical disks specified in a blueprint.
CREATE TABLE IF NOT EXISTS omicron.public.bp_omicron_physical_disk  (
    -- foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a blueprint could refer to a sled that no longer exists,
    -- particularly if the blueprint is older than the current target)
    sled_id UUID NOT NULL,

    vendor TEXT NOT NULL,
    serial TEXT NOT NULL,
    model TEXT NOT NULL,

    id UUID NOT NULL,
    pool_id UUID NOT NULL,

    disposition omicron.public.bp_physical_disk_disposition NOT NULL,

     -- Specific properties of the `expunged` disposition
    disposition_expunged_as_of_generation INT,
    disposition_expunged_ready_for_cleanup BOOL NOT NULL,

    PRIMARY KEY (blueprint_id, id),

    CONSTRAINT expunged_disposition_properties CHECK (
      (disposition != 'expunged'
          AND disposition_expunged_as_of_generation IS NULL
          AND NOT disposition_expunged_ready_for_cleanup)
      OR
      (disposition = 'expunged'
          AND disposition_expunged_as_of_generation IS NOT NULL)
    )
);

-- description of an omicron dataset specified in a blueprint.
CREATE TABLE IF NOT EXISTS omicron.public.bp_omicron_dataset (
    -- foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,
    sled_id UUID NOT NULL,
    id UUID NOT NULL,

    -- Dataset disposition
    disposition omicron.public.bp_dataset_disposition NOT NULL,

    pool_id UUID NOT NULL,
    kind omicron.public.dataset_kind NOT NULL,
    -- Only valid if kind = zone
    zone_name TEXT,

    -- Only valid if kind = crucible
    ip INET,
    port INT4 CHECK (port BETWEEN 0 AND 65535),

    quota INT8,
    reservation INT8,
    compression TEXT NOT NULL,

    CONSTRAINT zone_name_for_zone_kind CHECK (
      (kind != 'zone') OR
      (kind = 'zone' AND zone_name IS NOT NULL)
    ),

    CONSTRAINT ip_and_port_set_for_crucible CHECK (
      (kind != 'crucible') OR
      (kind = 'crucible' AND ip IS NOT NULL and port IS NOT NULL)
    ),

    PRIMARY KEY (blueprint_id, id)
);

CREATE TYPE IF NOT EXISTS omicron.public.bp_zone_image_source AS ENUM (
    'install_dataset',
    'artifact'
);

-- description of omicron zones specified in a blueprint
CREATE TABLE IF NOT EXISTS omicron.public.bp_omicron_zone (
    -- foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,

    -- unique id for this sled (should be foreign keys into `sled` table, though
    -- it's conceivable a blueprint could refer to a sled that no longer exists,
    -- particularly if the blueprint is older than the current target)
    sled_id UUID NOT NULL,

    -- unique id for this zone
    id UUID NOT NULL,
    zone_type omicron.public.zone_type NOT NULL,

    -- SocketAddr of the "primary" service for this zone
    -- (what this describes varies by zone type, but all zones have at least one
    -- service in them)
    primary_service_ip INET NOT NULL,
    primary_service_port INT4
        CHECK (primary_service_port BETWEEN 0 AND 65535)
        NOT NULL,

    -- The remaining properties may be NULL for different kinds of zones.  The
    -- specific constraints are not enforced at the database layer, basically
    -- because it's really complicated to do that and it's not obvious that it's
    -- worthwhile.

    -- Some zones have a second service.  Like the primary one, the meaning of
    -- this is zone-type-dependent.  This should be used for additional underlay
    -- IPs, _not_ external IP addresses.  Those are stored in the child table
    -- `bp_omicron_zone_external_ip` with a reference to this row.
    second_service_ip INET,
    second_service_port INT4
        CHECK (second_service_port IS NULL
        OR second_service_port BETWEEN 0 AND 65535),

    -- Zones may have an associated dataset.  They're currently always on a U.2.
    -- The only thing we need to identify it here is the name of the zpool that
    -- it's on.
    dataset_zpool_name TEXT,

    -- Zones with external IPs have an associated NIC and sockaddr for listening
    -- (first is a foreign key into `bp_omicron_zone_nic`)
    bp_nic_id UUID,

    -- Properties for internal DNS servers
    -- address attached to this zone from outside the sled's subnet
    dns_gz_address INET,
    dns_gz_address_index INT8,

    -- Properties for boundary NTP zones
    -- these define upstream servers we need to contact
    ntp_ntp_servers TEXT[],
    ntp_dns_servers INET[],
    ntp_domain TEXT,

    -- Properties specific to Nexus zones
    nexus_external_tls BOOLEAN,
    nexus_external_dns_servers INET ARRAY,

    filesystem_pool UUID NOT NULL,

    -- Zone disposition
    disposition omicron.public.bp_zone_disposition NOT NULL,

    -- Specific properties of the `expunged` disposition
    disposition_expunged_as_of_generation INT,
    disposition_expunged_ready_for_cleanup BOOL NOT NULL,

    -- Blueprint zone image source
    image_source omicron.public.bp_zone_image_source NOT NULL,
    image_artifact_sha256 STRING(64),

    -- Generation for Nexus zones
    nexus_generation INT8,

    -- Nexus lockstep service port, used only by Nexus zones
    nexus_lockstep_port INT4
        CHECK (nexus_lockstep_port IS NULL OR nexus_lockstep_port BETWEEN 0 AND 65535),

    PRIMARY KEY (blueprint_id, id),

    CONSTRAINT expunged_disposition_properties CHECK (
        (disposition != 'expunged'
            AND disposition_expunged_as_of_generation IS NULL
            AND NOT disposition_expunged_ready_for_cleanup)
        OR
        (disposition = 'expunged'
            AND disposition_expunged_as_of_generation IS NOT NULL)
    ),

    CONSTRAINT zone_image_source_artifact_hash_present CHECK (
        (image_source = 'artifact'
            AND image_artifact_sha256 IS NOT NULL)
        OR
        (image_source != 'artifact'
            AND image_artifact_sha256 IS NULL)
    ),

    CONSTRAINT nexus_generation_for_nexus_zones CHECK (
        (zone_type = 'nexus' AND nexus_generation IS NOT NULL)
        OR
        (zone_type != 'nexus' AND nexus_generation IS NULL)
    ),

    CONSTRAINT nexus_lockstep_port_for_nexus_zones CHECK (
        (zone_type = 'nexus' AND nexus_lockstep_port IS NOT NULL)
        OR
        (zone_type != 'nexus' AND nexus_lockstep_port IS NULL)
    )
);

CREATE TABLE IF NOT EXISTS omicron.public.bp_omicron_zone_nic (
    blueprint_id UUID NOT NULL,
    id UUID NOT NULL,
    name TEXT NOT NULL,
    -- NOTE: `ip` and `subnet` hold the IPv4 address and subnet, despite the
    -- names. We kept the original names because renaming columns is not
    -- idempotent in CRDB as of today.
    ip INET,
    mac INT8 NOT NULL,
    subnet INET,
    vni INT8 NOT NULL,
    is_primary BOOLEAN NOT NULL,
    slot INT2 NOT NULL,
    ipv6 INET,
    ipv6_subnet INET,

    PRIMARY KEY (blueprint_id, id),

    -- A NIC must have at least one IP family, and may have both.
    CONSTRAINT at_least_one_ip_address CHECK (
        ip IS NOT NULL OR ipv6 IS NOT NULL
    ),

    -- Each family's address and subnet are present together or not at all.
    CONSTRAINT ip_and_subnet_consistent CHECK (
        (ip IS NULL) = (subnet IS NULL) AND
        (ipv6 IS NULL) = (ipv6_subnet IS NULL)
    )
);

-- The external IP addresses of a zone in a `bp_omicron_zone`.
--
-- Zones with external networking have one or more external IPs. There is one
-- row here per external IP. Each blueprint external IP is an *allocated* IP, so it
-- carries its `external_ip_id` (an FK into `omicron.public.external_ip`,
-- though the row may not exist: if this blueprint is old, the IP may have been
-- deleted, and if it has not yet been realized, the IP may not exist yet). The
-- kind of external IP is inferred from the owning zone's `zone_type` together
-- with which port columns are set:
--
--  - Nexus:        a floating IP (`ip` only).
--  - External DNS: a floating IP with a port (`ip` + `port`).
--  - Boundary NTP: a source-NAT IP (`ip` + `snat_first_port`/`snat_last_port`).
CREATE TABLE IF NOT EXISTS omicron.public.bp_omicron_zone_external_ip (
    -- foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,

    -- foreign key into the `bp_omicron_zone` table
    zone_id UUID NOT NULL,

    -- ID of the external IP allocation (foreign key into
    -- `omicron.public.external_ip`)
    external_ip_id UUID NOT NULL,

    -- the external IP address itself
    ip INET NOT NULL,

    -- the port for a floating IP with an address (external DNS); NULL otherwise
    port INT4
        CHECK (port IS NULL OR port BETWEEN 0 AND 65535),

    -- the source-NAT port range (boundary NTP); NULL otherwise
    snat_first_port INT4
        CHECK (snat_first_port IS NULL OR snat_first_port BETWEEN 0 AND 65535),
    snat_last_port INT4
        CHECK (snat_last_port IS NULL OR snat_last_port BETWEEN 0 AND 65535),

    -- must provide both SNAT ports
    CONSTRAINT both_snat_ports CHECK (
        (snat_first_port IS NULL) = (snat_last_port IS NULL)
    ),

    -- may not provide _both_ `port` and any SNAT port
    CONSTRAINT only_port_or_snat_ports CHECK (
        NOT ((port IS NOT NULL) AND (snat_first_port IS NOT NULL))
    ),

    PRIMARY KEY (blueprint_id, external_ip_id)
);

-- Blueprint information related to clickhouse cluster management
--
-- Rows for this table will only exist for deployments with an existing
-- `ClickhousePolicy` as part of the fleet `Policy`. In the limit, this will be
-- all deployments.
CREATE TABLE IF NOT EXISTS omicron.public.bp_clickhouse_cluster_config (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID PRIMARY KEY,
    -- Generation number to track changes to the cluster state.
    -- Used as optimizitic concurrency control.
    generation INT8 NOT NULL,

    -- Clickhouse server and keeper ids can never be reused. We hand them out
    -- monotonically and keep track of the last one used here.
    max_used_server_id INT8 NOT NULL,
    max_used_keeper_id INT8 NOT NULL,

    -- Each clickhouse cluster has a unique name and secret value. These are set
    -- once and shared among all nodes for the lifetime of the fleet.
    cluster_name TEXT NOT NULL,
    cluster_secret TEXT NOT NULL,

    -- A recording of an inventory value that serves as a marker to inform the
    -- reconfigurator when a collection of a raft configuration is recent.
    highest_seen_keeper_leader_committed_log_index INT8 NOT NULL
);

-- Mapping of an Omicron zone ID to Clickhouse Keeper node ID in a specific
-- blueprint.
--
-- This can logically be considered a subtable of `bp_clickhouse_cluster_config`
CREATE TABLE IF NOT EXISTS omicron.public.bp_clickhouse_keeper_zone_id_to_node_id (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,

    omicron_zone_id UUID NOT NULL,
    keeper_id INT8 NOT NULL,

    PRIMARY KEY (blueprint_id, omicron_zone_id, keeper_id)
);

-- Mapping of an Omicron zone ID to Clickhouse Server node ID in a specific
-- blueprint.
--
-- This can logically be considered a subtable of `bp_clickhouse_cluster_config`
CREATE TABLE IF NOT EXISTS omicron.public.bp_clickhouse_server_zone_id_to_node_id (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,

    omicron_zone_id UUID NOT NULL,
    server_id INT8 NOT NULL,

    PRIMARY KEY (blueprint_id, omicron_zone_id, server_id)
);

-- Blueprint information related to which ClickHouse installation
-- oximeter is reading from.
CREATE TABLE IF NOT EXISTS omicron.public.bp_oximeter_read_policy (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID PRIMARY KEY,

    -- Generation number.
    version INT8 NOT NULL,

    -- Which clickhouse installation should oximeter read from.
    oximeter_read_mode omicron.public.oximeter_read_mode NOT NULL
);

-- Blueprint information related to pending RoT bootloader upgrades.
CREATE TABLE IF NOT EXISTS omicron.public.bp_pending_mgs_update_rot_bootloader (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,
    -- identify of the device to be updated
    -- (foreign key into the `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- location of this device according to MGS
    sp_type omicron.public.sp_type NOT NULL,
    sp_slot INT4 NOT NULL,
    -- artifact to be deployed to this device
    artifact_sha256 STRING(64) NOT NULL,
    artifact_version STRING(64) NOT NULL,

    -- RoT bootloader-specific details
    expected_stage0_version STRING NOT NULL,
    expected_stage0_next_version STRING, -- NULL means invalid (no version expected)

    PRIMARY KEY(blueprint_id, hw_baseboard_id)
);

-- Blueprint information related to pending SP upgrades.
CREATE TABLE IF NOT EXISTS omicron.public.bp_pending_mgs_update_sp (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,
    -- identify of the device to be updated
    -- (foreign key into the `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- location of this device according to MGS
    sp_type omicron.public.sp_type NOT NULL,
    sp_slot INT4 NOT NULL,
    -- artifact to be deployed to this device
    artifact_sha256 STRING(64) NOT NULL,
    artifact_version STRING(64) NOT NULL,

    -- SP-specific details
    expected_active_version STRING NOT NULL,
    expected_inactive_version STRING, -- NULL means invalid (no version expected)

    PRIMARY KEY(blueprint_id, hw_baseboard_id)
);

-- Blueprint information related to pending RoT upgrades.
CREATE TABLE IF NOT EXISTS omicron.public.bp_pending_mgs_update_rot (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,
    -- identify of the device to be updated
    -- (foreign key into the `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- location of this device according to MGS
    sp_type omicron.public.sp_type NOT NULL,
    sp_slot INT4 NOT NULL,
    -- artifact to be deployed to this device
    artifact_sha256 STRING(64) NOT NULL,
    artifact_version STRING(64) NOT NULL,

    -- RoT-specific details
    expected_active_slot omicron.public.hw_rot_slot NOT NULL,
    expected_active_version STRING NOT NULL,
    expected_inactive_version STRING, -- NULL means invalid (no version expected)
    expected_persistent_boot_preference omicron.public.hw_rot_slot NOT NULL,
    expected_pending_persistent_boot_preference omicron.public.hw_rot_slot,
    expected_transient_boot_preference omicron.public.hw_rot_slot,

    PRIMARY KEY(blueprint_id, hw_baseboard_id)
);

-- Blueprint information related to pending host OS phase 1 updates.
CREATE TABLE IF NOT EXISTS omicron.public.bp_pending_mgs_update_host_phase_1 (
    -- Foreign key into the `blueprint` table
    blueprint_id UUID NOT NULL,
    -- identify of the device to be updated
    -- (foreign key into the `hw_baseboard_id` table)
    hw_baseboard_id UUID NOT NULL,
    -- location of this device according to MGS
    sp_type omicron.public.sp_type NOT NULL,
    sp_slot INT4 NOT NULL,
    -- artifact to be deployed to this device
    artifact_sha256 STRING(64) NOT NULL,
    artifact_version STRING(64) NOT NULL,

    -- host-phase-1-specific details
    expected_active_phase_1_slot omicron.public.hw_m2_slot NOT NULL,
    expected_boot_disk omicron.public.hw_m2_slot NOT NULL,
    expected_active_phase_1_hash STRING(64) NOT NULL,
    expected_active_phase_2_hash STRING(64) NOT NULL,
    expected_inactive_phase_1_hash STRING(64) NOT NULL,
    expected_inactive_phase_2_hash STRING(64) NOT NULL,
    sled_agent_ip INET NOT NULL,
    sled_agent_port INT4 NOT NULL CHECK (sled_agent_port BETWEEN 0 AND 65535),

    PRIMARY KEY(blueprint_id, hw_baseboard_id)
);

-- Mapping of Omicron zone ID to CockroachDB node ID. This isn't directly used
-- by the blueprint tables above, but is used by the more general Reconfigurator
-- system along with them (e.g., to decommission expunged CRDB nodes).
CREATE TABLE IF NOT EXISTS omicron.public.cockroachdb_zone_id_to_node_id (
    omicron_zone_id UUID NOT NULL UNIQUE,
    crdb_node_id TEXT NOT NULL UNIQUE,

    -- We require the pair to be unique, and also require each column to be
    -- unique: there should only be one entry for a given zone ID, one entry for
    -- a given node ID, and we need a unique requirement on the pair (via this
    -- primary key) to support `ON CONFLICT DO NOTHING` idempotent inserts.
    PRIMARY KEY (omicron_zone_id, crdb_node_id)
);

-- Debug logging of blueprint planner reports
--
-- When the blueprint planner inside Nexus runs, it generates a report
-- describing what it did and why. Once the blueprint is generated, this report
-- is only intended for humans for debugging.  Because no shipping software ever
-- never needs to read this and because we want to prioritize ease of evolving
-- these structures, we we punt on a SQL representation entirely. This table
-- stores a JSON blob containing the planning reports for blueprints, but we _do
-- not_ provide any way to parse this data in Nexus or other shipping software.
-- (JSON in the database has all the normal problems of versioning, etc., and we
-- punt on that entirely by saying "do not parse this".) omdb and other dev
-- tooling is free to (attempt to) parse and interpret these JSON blobs.
CREATE TABLE IF NOT EXISTS omicron.public.debug_log_blueprint_planning (
    blueprint_id UUID NOT NULL PRIMARY KEY,
    debug_blob JSONB NOT NULL
);

/*
 * List of debug datasets available for use (e.g., by support bundles).
 *
 * This is a Reconfigurator rendezvous table: it reflects resources that
 * Reconfigurator has ensured exist. It is always possible that a resource
 * chosen from this table could be deleted after it's selected, but any
 * non-deleted row in this table is guaranteed to have been created.
 */
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_debug_dataset (
    /* ID of the dataset in a blueprint */
    id UUID PRIMARY KEY,

    /* Time this dataset was added to the table */
    time_created TIMESTAMPTZ NOT NULL,

    /*
     * If not NULL, indicates this dataset has been expunged in a blueprint.
     * Multiple Nexus instances operate concurrently, and it's possible any
     * given Nexus is operating on an old blueprint. We need to avoid a Nexus
     * operating on an old blueprint from inserting a dataset that has already
     * been expunged and removed from this table by a later blueprint, so
     * instead of hard deleting, we tombstone rows via this column.
     *
     * Hard deletion of tombstoned datasets will require some care with respect
     * to the problem above. For now we keep tombstoned datasets around forever.
     */
    time_tombstoned TIMESTAMPTZ,

    /* ID of the zpool on which this dataset is placed */
    pool_id UUID NOT NULL,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was created.
     *
     * In practice, this will often be the same blueprint ID in which this
     * dataset was added, but it's not guaranteed to be (it could be any
     * descendent blueprint in which this dataset is still in service).
     */
    blueprint_id_when_created UUID NOT NULL,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was tombstoned.
     *
     * In practice, this will often be the same blueprint ID in which this
     * dataset was expunged, but it's not guaranteed to be (it could be any
     * descendent blueprint in which this dataset is expunged and not yet
     * pruned).
     */
    blueprint_id_when_tombstoned UUID,

    /*
     * Either both `*_tombstoned` columns should be set (if this row has been
     * tombstoned) or neither should (if it has not).
     */
    CONSTRAINT tombstoned_consistency CHECK (
        (time_tombstoned IS NULL
            AND blueprint_id_when_tombstoned IS NULL)
        OR
        (time_tombstoned IS NOT NULL
            AND blueprint_id_when_tombstoned IS NOT NULL)
    )
);

/* Add an index which lets us find usable debug datasets */
CREATE INDEX IF NOT EXISTS lookup_usable_rendezvous_debug_dataset
    ON omicron.public.rendezvous_debug_dataset (id)
    WHERE time_tombstoned IS NULL;

/*******************************************************************/

/*
 * The availability state of a sled in the `rendezvous_sled_bp_availability` table.
 *
 *   available     - the sled may be used to provision new instances
 *   unavailable   - the sled is an active sled but is not currently a
 *                   provisioning target (e.g. it is being evacuated for an
 *                   update)
 *   decommissioned - the sled is marked decommissioned in the blueprint; this
 *                    is a terminal state (see the table comment below)
 */
CREATE TYPE IF NOT EXISTS omicron.public.sled_bp_availability AS ENUM (
    'available',
    'unavailable',
    'decommissioned'
);

/*
 * Per-sled provisioning availability as of the target blueprint.
 *
 * This is a Reconfigurator rendezvous table reflecting which sleds the
 * target blueprint considers available for provisioning. VMM placement
 * consults this table alongside `sled`.
 *
 * The table is seeded at rack initialization and maintained by the
 * blueprint_rendezvous background task.
 *
 * Unlike the other rendezvous tables, sled availability is not monotonic: a sled
 * becomes unavailable while evacuated for an update, then available again
 * afterwards. This means that we can't use one-way tombstones. We keep one row
 * per sled and move its `bp_availability` between `available` and
 * `unavailable`.
 *
 * To prevent duelling Nexuses from trampling over each other's state, we use
 * the following mechanisms:
 *
 * - The available/unavailable flip is guarded by
 *   `update_disposition_generation`, so that a write takes effect only if its
 *   generation is greater than the stored one.
 *
 * - A decommissioned sled's row moves to the terminal `decommissioned` state
 *   rather than being deleted. Like the other rendezvous tables' tombstones,
 *   this stops a stale Nexus from resurrecting the sled by re-inserting it.
 *
 * A sled is moved to the terminal `decommissioned` state only when the
 * blueprint marks it as decommissioned. In particular, the absence
 * of a sled from the target blueprint does not cause it to be moved to the
 * decommissioned state, because that sled might have just been added by a
 * different instance of Nexus and not be in this Nexus's target blueprint.
 *
 * When blueprint sled pruning for decommission is implemented, as a
 * precondition to pruning, we must ensure that the sled has been marked as
 * decommissioned in this table.
 */
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_sled_bp_availability (
    /* ID of the sled */
    sled_id UUID PRIMARY KEY,

    /* The sled's availability state (see the enum and comment above) */
    bp_availability omicron.public.sled_bp_availability NOT NULL,

    /*
     * The sled's `update_disposition` generation from the blueprint this row was
     * last written from.
     *
     * NULL if and only if the sled is decommissioned (see the CHECK constraint
     * below).
     */
    update_disposition_generation INT8,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was last written.
     */
    blueprint_id UUID NOT NULL,

    /* Time this row was created */
    time_created TIMESTAMPTZ NOT NULL,

    /* Time this row was last modified */
    time_modified TIMESTAMPTZ NOT NULL,

    CONSTRAINT decommissioned_has_no_generation CHECK (
        (bp_availability = 'decommissioned')
        = (update_disposition_generation IS NULL)
    )
);

/* Add an index which lets instance allocation find available sleds */
CREATE INDEX IF NOT EXISTS lookup_available_sled
    ON omicron.public.rendezvous_sled_bp_availability (sled_id)
    WHERE bp_availability = 'available';

/* Add an index which lets us find unavailable sleds */
CREATE INDEX IF NOT EXISTS lookup_unavailable_sled
    ON omicron.public.rendezvous_sled_bp_availability (sled_id)
    WHERE bp_availability = 'unavailable';

/*******************************************************************/

/*
 * The `sled_instance` view's definition needs to be modified in a separate
 * transaction from the transaction that created it.
 */

COMMIT;
BEGIN;

-- Describes what happens when
-- (for affinity groups) instance cannot be co-located, or
-- (for anti-affinity groups) instance must be co-located, or
CREATE TYPE IF NOT EXISTS omicron.public.affinity_policy AS ENUM (
    -- If the affinity request cannot be satisfied, fail.
    'fail',

    -- If the affinity request cannot be satisfied, allow it anyway.
    'allow'
);

-- Determines what "co-location" means for instances within an affinity
-- or anti-affinity group.
CREATE TYPE IF NOT EXISTS omicron.public.failure_domain AS ENUM (
    -- Instances are co-located if they are on the same sled.
    'sled'
);

-- Describes a grouping of related instances that should be co-located.
CREATE TABLE IF NOT EXISTS omicron.public.affinity_group (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    -- Affinity groups are contained within projects
    project_id UUID NOT NULL,
    policy omicron.public.affinity_policy NOT NULL,
    failure_domain omicron.public.failure_domain NOT NULL
);

-- Names for affinity groups within a project should be unique
CREATE UNIQUE INDEX IF NOT EXISTS lookup_affinity_group_by_project ON omicron.public.affinity_group (
    project_id,
    name
) WHERE
    time_deleted IS NULL;

-- Describes an instance's membership within an affinity group
--
-- The instance and the group must be in the same project. This is enforced
-- when memberships are created, not by this table.
CREATE TABLE IF NOT EXISTS omicron.public.affinity_group_instance_membership (
    group_id UUID NOT NULL,
    instance_id UUID NOT NULL,

    PRIMARY KEY (group_id, instance_id)
);

-- We need to look up all memberships of an instance so we can revoke these
-- memberships efficiently when instances are deleted.
CREATE INDEX IF NOT EXISTS lookup_affinity_group_instance_membership_by_instance ON omicron.public.affinity_group_instance_membership (
    instance_id
);

-- Describes a collection of instances that should not be co-located.
CREATE TABLE IF NOT EXISTS omicron.public.anti_affinity_group (
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    -- Anti-Affinity groups are contained within projects
    project_id UUID NOT NULL,
    policy omicron.public.affinity_policy NOT NULL,
    failure_domain omicron.public.failure_domain NOT NULL
);

-- Names for anti-affinity groups within a project should be unique
CREATE UNIQUE INDEX IF NOT EXISTS lookup_anti_affinity_group_by_project ON omicron.public.anti_affinity_group (
    project_id,
    name
) WHERE
    time_deleted IS NULL;

-- Describes an instance's membership within an anti-affinity group
--
-- The instance and the group must be in the same project. This is enforced
-- when memberships are created, not by this table.
CREATE TABLE IF NOT EXISTS omicron.public.anti_affinity_group_instance_membership (
    group_id UUID NOT NULL,
    instance_id UUID NOT NULL,

    PRIMARY KEY (group_id, instance_id)
);

-- We need to look up all memberships of an instance so we can revoke these
-- memberships efficiently when instances are deleted.
CREATE INDEX IF NOT EXISTS lookup_anti_affinity_group_instance_membership_by_instance ON omicron.public.anti_affinity_group_instance_membership (
    instance_id
);

CREATE TYPE IF NOT EXISTS omicron.public.vmm_cpu_platform AS ENUM (
  'sled_default',
  'amd_milan',
  'amd_turin',
  'amd_turin_v2',
  'amd_turin_v3'
);

CREATE TYPE IF NOT EXISTS omicron.public.vmm_virtual_platform AS ENUM (
  'generic_v0_p0',
  'generic_v1_p0',
  'generic_v1_p1'
);

/* Describes why a VMM record is in the 'failed' `vmm_state`. */
CREATE TYPE IF NOT EXISTS omicron.public.vmm_failure_reason AS ENUM (
    /*
     * The reason for this VMM's failure is unknown, because the VMM failed
     * prior to the recording of failure reasons.
     */
    'prehistoric',
    /*
     * The sled-agent reported that this VMM failed.
     *
     * TODO(eliza): once omicron#10290 is resolved or client-side API
     * versioning is implemented (RFD 567), it would be nice if the sled-agent
     * could report more detailed failure reasons...
     */
    'from_sled_agent',
    /*
     * A request to the sled-agent received a response indicating that this
     * VMM is no longer present on the sled.
     */
    'no_such_instance',
    /*
     * The sled on which this VMM was running has been expunged.
     */
    'sled_expunged',
    /*
     * The sled on which this VMM was running has powered off.
     */
    'sled_off'
);


-- Per-VMM state.
CREATE TABLE IF NOT EXISTS omicron.public.vmm (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    instance_id UUID NOT NULL,
    time_state_updated TIMESTAMPTZ NOT NULL,
    state_generation INT NOT NULL,
    sled_id UUID NOT NULL,
    propolis_ip INET NOT NULL,
    propolis_port INT4 NOT NULL CHECK (propolis_port BETWEEN 0 AND 65535) DEFAULT 12400,
    state omicron.public.vmm_state NOT NULL,
    cpu_platform omicron.public.vmm_cpu_platform NOT NULL,
    failure_reason omicron.public.vmm_failure_reason,
    /*
     * The sled's `update_disposition` generation at which this VMM was marked
     * as needing to be stopped in order to update the sled.
     *
     * This is set when the sled begins evacuating its VMs. It indicates two
     * things: that the VMM needs to be stopped, and that when it is stopped,
     * this was in order to update the sled.
     *
     * This field is set just as a blueprint containing sleds to be updated
     * is executed. So, depending on _when_ this field is observed, the sled
     * and/or associated VMMs may not have been stopped yet.
     *
     * The `update_disposition` generation number is used primarily for
     * debugging purposes. During the process to stop VMMs for an update, we
     * only care if this field is stopped or not. THe field is NULL when its
     * state has not been modified by an update.
     */
    stop_for_update_disposition_generation INT8,
    virtual_platform omicron.public.vmm_virtual_platform NOT NULL,

    -- If a VMM is in the 'failed' state, it must have a failure reason; VMMs
    -- not in the 'failed' state are allowed to keep a stale reason from an
    -- earlier failure.
    CONSTRAINT failure_reason_if_failed CHECK (
        state != 'failed' OR failure_reason IS NOT NULL
    )
);

CREATE INDEX IF NOT EXISTS lookup_vmms_by_sled_id ON omicron.public.vmm (
    sled_id
) WHERE time_deleted IS NULL;

/*
 * A special view of an instance provided to operators for insights into what's
 * running on a sled.
 *
 * This view replaces the placeholder `sled_instance` view defined above. Any
 * columns in the placeholder must appear in the replacement in the same order
 * and with the same types they had in the placeholder.
 */

CREATE OR REPLACE VIEW omicron.public.sled_instance
AS SELECT
   instance.id,
   instance.name,
   silo.name as silo_name,
   project.name as project_name,
   vmm.sled_id as active_sled_id,
   instance.time_created,
   instance.time_modified,
   instance.migration_id,
   instance.ncpus,
   instance.memory,
   vmm.state
FROM
    omicron.public.instance AS instance
    JOIN omicron.public.project AS project ON
            instance.project_id = project.id
    JOIN omicron.public.silo AS silo ON
            project.silo_id = silo.id
    JOIN omicron.public.vmm AS vmm ON
            instance.active_propolis_id = vmm.id
WHERE
    instance.time_deleted IS NULL AND vmm.time_deleted IS NULL;

CREATE SEQUENCE IF NOT EXISTS omicron.public.nat_version START 1 INCREMENT 1;

-- This table only holds NAT entries for instances, and is used in the dpd ->
-- Nexus "pull" API we eventually want to rework
-- (<https://github.com/oxidecomputer/dendrite/issues/83>). Omicron services
-- that require NAT entries (NTP, Nexus, etc.) are managed by sled-agent on the
-- scrimlets based on information in the bootstore.
CREATE TABLE IF NOT EXISTS omicron.public.nat_entry (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    external_address INET NOT NULL,
    first_port INT4 NOT NULL,
    last_port INT4 NOT NULL,
    sled_address INET NOT NULL,
    vni INT4 NOT NULL,
    mac INT8 NOT NULL,
    version_added INT8 NOT NULL DEFAULT nextval('omicron.public.nat_version'),
    version_removed INT8,
    time_created TIMESTAMPTZ NOT NULL DEFAULT now(),
    time_deleted TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS nat_version_added ON omicron.public.nat_entry (
    version_added
)
STORING (
    external_address,
    first_port,
    last_port,
    sled_address,
    vni,
    mac,
    time_created,
    time_deleted
);

CREATE UNIQUE INDEX IF NOT EXISTS overlapping_nat_entry ON omicron.public.nat_entry (
    external_address,
    first_port,
    last_port
) WHERE time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS nat_lookup ON omicron.public.nat_entry (external_address, first_port, last_port, sled_address, vni, mac);

CREATE UNIQUE INDEX IF NOT EXISTS nat_version_removed ON omicron.public.nat_entry (
    version_removed
)
STORING (
    external_address,
    first_port,
    last_port,
    sled_address,
    vni,
    mac,
    time_created,
    time_deleted
);

CREATE INDEX IF NOT EXISTS nat_lookup_by_vni ON omicron.public.nat_entry (
  vni
)
STORING (
  external_address,
  first_port,
  last_port,
  sled_address,
  mac,
  version_added,
  version_removed,
  time_created,
  time_deleted
);

/*
 * A view of the ipv4 nat change history
 * used to summarize changes for external viewing
 */
CREATE VIEW IF NOT EXISTS omicron.public.nat_changes
AS
-- Subquery:
-- We need to be able to order partial changesets. ORDER BY on separate columns
-- will not accomplish this, so we'll do this by interleaving version_added
-- and version_removed (version_removed taking priority if NOT NULL) and then sorting
-- on the appropriate version numbers at call time.
WITH interleaved_versions AS (
  -- fetch all active NAT entries (entries that have not been soft deleted)
  SELECT
    external_address,
    first_port,
    last_port,
    sled_address,
    vni,
    mac,
    -- rename version_added to version
    version_added AS version,
    -- create a new virtual column, boolean value representing whether or not
    -- the record has been soft deleted
    (version_removed IS NOT NULL) as deleted
  FROM omicron.public.nat_entry
  WHERE version_removed IS NULL

  -- combine the datasets, unifying the version_added and version_removed
  -- columns to a single `version` column so we can interleave and sort the entries
  UNION

  -- fetch all inactive NAT entries (entries that have been soft deleted)
  SELECT
    external_address,
    first_port,
    last_port,
    sled_address,
    vni,
    mac,
    -- rename version_removed to version
    version_removed AS version,
    -- create a new virtual column, boolean value representing whether or not
    -- the record has been soft deleted
    (version_removed IS NOT NULL) as deleted
  FROM omicron.public.nat_entry
  WHERE version_removed IS NOT NULL
)
-- this is our new "table"
-- here we select the columns from the subquery defined above
SELECT
  external_address,
  first_port,
  last_port,
  sled_address,
  vni,
  mac,
  version,
  deleted
FROM interleaved_versions;

CREATE TYPE IF NOT EXISTS omicron.public.bfd_mode AS ENUM (
    'single_hop',
    'multi_hop'
);

CREATE TABLE IF NOT EXISTS omicron.public.bfd_session (
    id UUID PRIMARY KEY,
    local INET,
    remote INET NOT NULL,
    detection_threshold INT8 NOT NULL,
    required_rx INT8 NOT NULL,
    mode  omicron.public.bfd_mode NOT NULL,

    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    switch_slot omicron.public.switch_slot NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_bfd_session ON omicron.public.bfd_session (
    remote,
    switch_slot
) WHERE time_deleted IS NULL;


CREATE TABLE IF NOT EXISTS omicron.public.probe (
    id UUID NOT NULL PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    project_id UUID NOT NULL,
    sled UUID NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_probe_by_name ON omicron.public.probe (
    name
) WHERE
    time_deleted IS NULL;

CREATE TYPE IF NOT EXISTS omicron.public.upstairs_repair_notification_type AS ENUM (
  'started',
  'succeeded',
  'failed'
);

CREATE TYPE IF NOT EXISTS omicron.public.upstairs_repair_type AS ENUM (
  'live',
  'reconciliation'
);

CREATE TABLE IF NOT EXISTS omicron.public.upstairs_repair_notification (
    time TIMESTAMPTZ NOT NULL,

    repair_id UUID NOT NULL,
    repair_type omicron.public.upstairs_repair_type NOT NULL,

    upstairs_id UUID NOT NULL,
    session_id UUID NOT NULL,

    region_id UUID NOT NULL,
    target_ip INET NOT NULL,
    target_port INT4 CHECK (target_port BETWEEN 0 AND 65535) NOT NULL,

    notification_type omicron.public.upstairs_repair_notification_type NOT NULL,

    /*
     * A repair is uniquely identified by the four UUIDs here, and a
     * notification is uniquely identified by its type.
     */
    PRIMARY KEY (repair_id, upstairs_id, session_id, region_id, notification_type)
);

CREATE TABLE IF NOT EXISTS omicron.public.upstairs_repair_progress (
    repair_id UUID NOT NULL,
    time TIMESTAMPTZ NOT NULL,
    current_item INT8 NOT NULL,
    total_items INT8 NOT NULL,

    PRIMARY KEY (repair_id, time, current_item, total_items)
);

CREATE TYPE IF NOT EXISTS omicron.public.downstairs_client_stop_request_reason_type AS ENUM (
  'replacing',
  'disabled',
  'failed_reconcile',
  'io_error',
  'bad_negotiation_order',
  'incompatible',
  'failed_live_repair',
  'too_many_outstanding_jobs',
  'deactivated'
);

CREATE TABLE IF NOT EXISTS omicron.public.downstairs_client_stop_request_notification (
    time TIMESTAMPTZ NOT NULL,
    upstairs_id UUID NOT NULL,
    downstairs_id UUID NOT NULL,
    reason omicron.public.downstairs_client_stop_request_reason_type NOT NULL,

    PRIMARY KEY (time, upstairs_id, downstairs_id, reason)
);

CREATE TYPE IF NOT EXISTS omicron.public.downstairs_client_stopped_reason_type AS ENUM (
  'connection_timeout',
  'connection_failed',
  'timeout',
  'write_failed',
  'read_failed',
  'requested_stop',
  'finished',
  'queue_closed',
  'receive_task_cancelled'
);

CREATE TABLE IF NOT EXISTS omicron.public.downstairs_client_stopped_notification (
    time TIMESTAMPTZ NOT NULL,
    upstairs_id UUID NOT NULL,
    downstairs_id UUID NOT NULL,
    reason omicron.public.downstairs_client_stopped_reason_type NOT NULL,

    PRIMARY KEY (time, upstairs_id, downstairs_id, reason)
);

CREATE INDEX IF NOT EXISTS rack_initialized ON omicron.public.rack (initialized);

-- table for tracking bootstore configuration changes over time
-- this makes reconciliation easier and also gives us a visible history of changes
CREATE TABLE IF NOT EXISTS omicron.public.bootstore_config (
    key TEXT NOT NULL,
    generation INT8 NOT NULL,
    data JSONB NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    rack_id UUID NOT NULL,

    -- We use an explicitly-named primary key index to ensure idempotency in the
    -- schema migration step that changed the primary key of this table.
    CONSTRAINT bootstore_config_pkey_rack_id
        PRIMARY KEY (rack_id, key, generation)
);

CREATE INDEX IF NOT EXISTS address_lot_names ON omicron.public.address_lot(name);


CREATE INDEX IF NOT EXISTS switch_port_id_and_name
ON omicron.public.switch_port (port_settings_id, port_name) STORING (switch_slot);

CREATE INDEX IF NOT EXISTS switch_port_name ON omicron.public.switch_port (port_name);

CREATE INDEX IF NOT EXISTS sled_by_policy_and_state
ON omicron.public.sled (sled_policy, sled_state, id) STORING (ip);

CREATE INDEX IF NOT EXISTS active_vmm
ON omicron.public.vmm (time_deleted, sled_id, instance_id);

CREATE INDEX IF NOT EXISTS sled_by_policy
ON omicron.public.sled (sled_policy) STORING (ip, sled_state);

CREATE INDEX IF NOT EXISTS vmm_by_instance_id
ON omicron.public.vmm (instance_id) STORING (sled_id);

CREATE TYPE IF NOT EXISTS omicron.public.region_replacement_state AS ENUM (
  'requested',
  'allocating',
  'running',
  'driving',
  'replacement_done',
  'completing',
  'complete'
);

CREATE TABLE IF NOT EXISTS omicron.public.region_replacement (
    /* unique ID for this region replacement */
    id UUID PRIMARY KEY,

    request_time TIMESTAMPTZ NOT NULL,

    old_region_id UUID NOT NULL,

    volume_id UUID NOT NULL,

    old_region_volume_id UUID,

    new_region_id UUID,

    replacement_state omicron.public.region_replacement_state NOT NULL,

    operating_saga_id UUID
);

CREATE INDEX IF NOT EXISTS lookup_region_replacement_by_state on omicron.public.region_replacement (replacement_state);

CREATE TABLE IF NOT EXISTS omicron.public.volume_repair (
    volume_id UUID PRIMARY KEY,
    repair_id UUID NOT NULL
);

CREATE INDEX IF NOT EXISTS lookup_volume_repair_by_repair_id on omicron.public.volume_repair (
    repair_id
);

CREATE TYPE IF NOT EXISTS omicron.public.region_replacement_step_type AS ENUM (
  'propolis',
  'pantry'
);

CREATE TABLE IF NOT EXISTS omicron.public.region_replacement_step (
    replacement_id UUID NOT NULL,

    step_time TIMESTAMPTZ NOT NULL,

    step_type omicron.public.region_replacement_step_type NOT NULL,

    step_associated_instance_id UUID,
    step_associated_vmm_id UUID,

    step_associated_pantry_ip INET,
    step_associated_pantry_port INT4 CHECK (step_associated_pantry_port BETWEEN 0 AND 65535),
    step_associated_pantry_job_id UUID,

    PRIMARY KEY (replacement_id, step_time, step_type)
);

CREATE INDEX IF NOT EXISTS step_time_order on omicron.public.region_replacement_step (step_time);

CREATE INDEX IF NOT EXISTS search_for_repair_notifications ON omicron.public.upstairs_repair_notification (region_id, notification_type);

CREATE TYPE IF NOT EXISTS omicron.public.region_snapshot_replacement_state AS ENUM (
  'requested',
  'allocating',
  'replacement_done',
  'deleting_old_volume',
  'running',
  'complete',
  'completing'
);

CREATE TYPE IF NOT EXISTS omicron.public.read_only_target_replacement_type AS ENUM (
  'region_snapshot',
  'read_only_region'
);

CREATE TABLE IF NOT EXISTS omicron.public.region_snapshot_replacement (
    id UUID PRIMARY KEY,

    request_time TIMESTAMPTZ NOT NULL,

    old_dataset_id UUID,
    old_region_id UUID NOT NULL,
    old_snapshot_id UUID,

    old_snapshot_volume_id UUID,

    new_region_id UUID,

    replacement_state omicron.public.region_snapshot_replacement_state NOT NULL,

    operating_saga_id UUID,

    new_region_volume_id UUID,

    replacement_type omicron.public.read_only_target_replacement_type NOT NULL,

    CONSTRAINT proper_replacement_fields CHECK (
      (
       (replacement_type = 'region_snapshot') AND
       ((old_dataset_id IS NOT NULL) AND (old_snapshot_id IS NOT NULL))
      ) OR (
       (replacement_type = 'read_only_region') AND
       ((old_dataset_id IS NULL) AND (old_snapshot_id IS NULL))
      )
    )
);

CREATE INDEX IF NOT EXISTS lookup_region_snapshot_replacement_by_state
ON omicron.public.region_snapshot_replacement (replacement_state);

CREATE TYPE IF NOT EXISTS omicron.public.region_snapshot_replacement_step_state AS ENUM (
  'requested',
  'running',
  'complete',
  'volume_deleted'
);

CREATE TABLE IF NOT EXISTS omicron.public.region_snapshot_replacement_step (
    id UUID PRIMARY KEY,

    request_id UUID NOT NULL,

    request_time TIMESTAMPTZ NOT NULL,

    volume_id UUID NOT NULL,

    old_snapshot_volume_id UUID,

    replacement_state omicron.public.region_snapshot_replacement_step_state NOT NULL,

    operating_saga_id UUID
);

CREATE INDEX IF NOT EXISTS lookup_region_snapshot_replacement_step_by_state
    on omicron.public.region_snapshot_replacement_step (replacement_state);

CREATE INDEX IF NOT EXISTS lookup_region_snapshot_replacement_step_by_old_volume_id
    on omicron.public.region_snapshot_replacement_step (old_snapshot_volume_id);

-- An allowlist of IP addresses that can make requests to user-facing services.
CREATE TABLE IF NOT EXISTS omicron.public.allow_list (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    -- A nullable list of allowed source IPs.
    --
    -- NULL is used to indicate _any_ source IP is allowed. A _non-empty_ list
    -- represents an explicit allow list of IPs or IP subnets. Note that the
    -- list itself may never be empty.
    allowed_ips INET[] CHECK (array_length(allowed_ips, 1) > 0)
);

-- Insert default allowlist, allowing all traffic.
-- See `schema/crdb/insert-default-allowlist/up.sql` for details.
INSERT INTO omicron.public.allow_list (id, time_created, time_modified, allowed_ips)
VALUES (
    '001de000-a110-4000-8000-000000000000',
    NOW(),
    NOW(),
    NULL
)
ON CONFLICT (id)
DO NOTHING;

CREATE TYPE IF NOT EXISTS omicron.public.migration_state AS ENUM (
  'pending',
  'in_progress',
  'failed',
  'completed'
);

-- A table of the states of current migrations.
CREATE TABLE IF NOT EXISTS omicron.public.migration (
    id UUID PRIMARY KEY,

    /* The ID of the instance that was migrated */
    instance_id UUID NOT NULL,

    /* The time this migration record was created. */
    time_created TIMESTAMPTZ NOT NULL,

    /* The time this migration record was deleted. */
    time_deleted TIMESTAMPTZ,

    /* Note that there's no `time_modified/time_updated` timestamp for migration
     * records. This is because we track updated time separately for the source
     * and target sides of the migration, using separate `time_source_updated`
     * and time_target_updated` columns.
    */

    /* The state of the migration source */
    source_state omicron.public.migration_state NOT NULL,

    /* The ID of the migration source Propolis */
    source_propolis_id UUID NOT NULL,

    /* Generation number owned and incremented by the source sled-agent */
    source_gen INT8 NOT NULL DEFAULT 1,

    /* Timestamp of when the source field was last updated.
     *
     * This is provided by the sled-agent when publishing a migration state
     * update.
     */
    time_source_updated TIMESTAMPTZ,

    /* The state of the migration target */
    target_state omicron.public.migration_state NOT NULL,

    /* The ID of the migration target Propolis */
    target_propolis_id UUID NOT NULL,

    /* Generation number owned and incremented by the target sled-agent */
    target_gen INT8 NOT NULL DEFAULT 1,

    /* Timestamp of when the source field was last updated.
     *
     * This is provided by the sled-agent when publishing a migration state
     * update.
     */
    time_target_updated TIMESTAMPTZ
);

/* Lookup migrations by instance ID */
CREATE INDEX IF NOT EXISTS lookup_migrations_by_instance_id ON omicron.public.migration (
    instance_id
);

/* Migrations by time created.
 *
 * Currently, this is only used by OMDB for ordering the `omdb migration list`
 * output, but it may be used by other UIs in the future...
*/
CREATE INDEX IF NOT EXISTS migrations_by_time_created ON omicron.public.migration (
    time_created
);

/* Lookup region snapshot by snapshot id */
CREATE INDEX IF NOT EXISTS lookup_region_snapshot_by_snapshot_id on omicron.public.region_snapshot (
    snapshot_id
);

CREATE INDEX IF NOT EXISTS lookup_bgp_config_by_bgp_announce_set_id ON omicron.public.bgp_config (
    bgp_announce_set_id
) WHERE
    time_deleted IS NULL;

CREATE TYPE IF NOT EXISTS omicron.public.volume_resource_usage_type AS ENUM (
  'read_only_region',
  'region_snapshot'
);

/*
 * This table records when a Volume makes use of a read-only resource. When
 * there are no more entries for a particular read-only resource, then that
 * resource can be garbage collected.
 */
CREATE TABLE IF NOT EXISTS omicron.public.volume_resource_usage (
    usage_id UUID NOT NULL,

    volume_id UUID NOT NULL,

    usage_type omicron.public.volume_resource_usage_type NOT NULL,

    /*
     * This column contains a non-NULL value when the usage type is read_only
     * region
     */
    region_id UUID,

    /*
     * These columns contain non-NULL values when the usage type is region
     * snapshot
     */
    region_snapshot_dataset_id UUID,
    region_snapshot_region_id UUID,
    region_snapshot_snapshot_id UUID,

    PRIMARY KEY (usage_id),

    CONSTRAINT exactly_one_usage_source CHECK (
     (
      (usage_type = 'read_only_region') AND
      (region_id IS NOT NULL) AND
      (
       region_snapshot_dataset_id IS NULL AND
       region_snapshot_region_id IS NULL AND
       region_snapshot_snapshot_id IS NULL
      )
     )
    OR
     (
      (usage_type = 'region_snapshot') AND
      (region_id IS NULL) AND
      (
       region_snapshot_dataset_id IS NOT NULL AND
       region_snapshot_region_id IS NOT NULL AND
       region_snapshot_snapshot_id IS NOT NULL
      )
     )
    )
);

CREATE INDEX IF NOT EXISTS lookup_volume_resource_usage_by_region on omicron.public.volume_resource_usage (
    region_id
);

CREATE INDEX IF NOT EXISTS lookup_volume_resource_usage_by_snapshot on omicron.public.volume_resource_usage (
    region_snapshot_dataset_id, region_snapshot_region_id, region_snapshot_snapshot_id
);

CREATE UNIQUE INDEX IF NOT EXISTS one_record_per_volume_resource_usage on omicron.public.volume_resource_usage (
    volume_id,
    usage_type,
    region_id,
    region_snapshot_dataset_id,
    region_snapshot_region_id,
    region_snapshot_snapshot_id
);

CREATE TYPE IF NOT EXISTS omicron.public.audit_log_actor_kind AS ENUM (
    'user_builtin',
    'silo_user',
    'unauthenticated',
    'scim'
);

CREATE TYPE IF NOT EXISTS omicron.public.audit_log_result_kind AS ENUM (
    'success',
    'error',
    -- represents the case where we had to clean up a row and artificially
    -- complete it in order to get it into the log (because entries don't show
    -- up in the log until they're completed)
    'timeout'
);

CREATE TYPE IF NOT EXISTS omicron.public.audit_log_auth_method AS ENUM (
    'session_cookie',
    'access_token',
    'scim_token',
    'spoof'
);

CREATE TABLE IF NOT EXISTS omicron.public.audit_log (
    id UUID PRIMARY KEY,
    time_started TIMESTAMPTZ NOT NULL,
    -- request IDs are UUIDs but let's give them a little extra space
    -- https://github.com/oxidecomputer/dropshot/blob/83f78e7/dropshot/src/server.rs#L743
    request_id STRING(63) NOT NULL,
    request_uri STRING(512) NOT NULL,
    operation_id STRING(512) NOT NULL,
    source_ip INET NOT NULL,
    -- Pulled from request header if present and truncated
    user_agent STRING(256),

    -- these are all null if the request is unauthenticated. actor_id can
    -- be present while silo ID is null if the user is built in (non-silo).
    actor_id UUID,
    actor_silo_id UUID,
    -- actor kind indicating builtin user, silo user, or unauthenticated
    actor_kind omicron.public.audit_log_actor_kind NOT NULL,
    -- below are fields we can only fill in after the operation

    time_completed TIMESTAMPTZ,
    http_status_code INT4,

    -- only present on errors
    error_code STRING,
    error_message STRING,

    -- result kind indicating success, error, or timeout
    result_kind omicron.public.audit_log_result_kind,

    -- The name of the authn scheme used
    auth_method omicron.public.audit_log_auth_method,

    -- ID of the credential used to authenticate. Session ID, access token ID,
    -- or SCIM token ID.
    credential_id UUID,

    -- make sure time_completed and result_kind are either both null or both not
    CONSTRAINT time_completed_and_result_kind CHECK (
        (time_completed IS NULL AND result_kind IS NULL)
        OR (time_completed IS NOT NULL AND result_kind IS NOT NULL)
    ),

    -- Enforce consistency between result_kind and related fields:
    -- 'timeout': no HTTP status or error details
    -- 'success': requires HTTP status, no error details
    -- 'error': requires HTTP status and error message
    -- other/NULL: no HTTP status or error details
    CONSTRAINT result_kind_state_consistency CHECK (
        CASE result_kind
            WHEN 'timeout' THEN http_status_code IS NULL AND error_code IS NULL
                AND error_message IS NULL
            WHEN 'success' THEN error_code IS NULL AND error_message IS NULL AND
                http_status_code IS NOT NULL
            WHEN 'error' THEN http_status_code IS NOT NULL AND error_message IS
                NOT NULL
            ELSE http_status_code IS NULL AND error_code IS NULL AND error_message
                IS NULL
        END
    ),

    -- Ensure valid actor ID combinations
    -- Constraint: actor_kind and actor_id must be consistent
    CONSTRAINT actor_kind_and_id_consistent CHECK (
        -- For user_builtin: must have actor_id, must not have actor_silo_id
        (actor_kind = 'user_builtin' AND actor_id IS NOT NULL AND actor_silo_id IS NULL)
        OR
        -- For silo_user: must have both actor_id and actor_silo_id
        (actor_kind = 'silo_user' AND actor_id IS NOT NULL AND actor_silo_id IS NOT NULL)
        OR
        -- For a scim actor: must have a actor_silo_id
        (actor_kind = 'scim' AND actor_id IS NULL AND actor_silo_id IS NOT NULL)
        OR
        -- For unauthenticated: must not have actor_id or actor_silo_id
        (actor_kind = 'unauthenticated' AND actor_id IS NULL AND actor_silo_id IS NULL)
    )
);

-- Ensure credential_id is consistent with auth_method:
-- - spoof and unauthenticated: credential_id must be NULL
-- - session_cookie, access_token, scim_token: credential_id must be set
-- NOT VALID because existing audit_log entries may have auth_method set but
-- credential_id NULL (since credential_id didn't exist before this was added).
-- NOTE: NOT VALID only works with ALTER TABLE. Inline NOT VALID in CREATE TABLE
-- parses but is silently ignored: https://github.com/cockroachdb/cockroach/pull/53485
ALTER TABLE omicron.public.audit_log
ADD CONSTRAINT IF NOT EXISTS auth_method_and_credential_id_consistent CHECK (
    (auth_method IS NULL AND credential_id IS NULL)
    OR (auth_method = 'spoof' AND credential_id IS NULL)
    OR (auth_method IN ('session_cookie', 'access_token', 'scim_token')
        AND credential_id IS NOT NULL)
) NOT VALID;

-- When we query the audit log, we filter by time_completed and order by
-- (time_completed, id). CRDB docs talk about hash-sharded indexes for
-- sequential keys, but the PK on this table is the ID alone.
CREATE UNIQUE INDEX IF NOT EXISTS audit_log_by_time_completed
    ON omicron.public.audit_log (time_completed, id)
    WHERE time_completed IS NOT NULL;

-- Supports "find stale incomplete rows ordered by time_started".
CREATE INDEX IF NOT EXISTS audit_log_incomplete_by_time_started
    ON omicron.public.audit_log (time_started, id)
    WHERE time_completed IS NULL;

-- View of audit log entries that have been "completed". This lets us treat that
-- subset of rows as its own table in the data model code. Completing an entry
-- means updating the entry after an operation is complete with the result of
-- the operation. Because we do not intend to fail or roll back the operation
-- if the completion write fails (while we do abort if the audit log entry
-- initialization call fails), it is always possible (though rare) that there
-- will be some incomplete entries remaining for operations that have in fact
-- completed. We intend to complete those periodically with some kind of job
-- and most likely mark them with a special third status that is neither success
-- nor failure.
CREATE VIEW IF NOT EXISTS omicron.public.audit_log_complete AS
SELECT
    id,
    time_started,
    request_id,
    request_uri,
    operation_id,
    source_ip,
    user_agent,
    actor_id,
    actor_silo_id,
    actor_kind,
    time_completed,
    http_status_code,
    error_code,
    error_message,
    result_kind,
    auth_method,
    credential_id
FROM omicron.public.audit_log
WHERE
    time_completed IS NOT NULL
    AND result_kind IS NOT NULL;

/*
 * Alerts
 */


/*
 * Alert webhook receivers, receiver secrets, and receiver subscriptions.
 */

CREATE TABLE IF NOT EXISTS omicron.public.alert_receiver (
    /* Identity metadata (resource) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    -- Child resource generation for secrets.
    secret_gen INT NOT NULL,

    -- Child resource generation for subscriptions. This is separate from
    -- `secret_gen`, as updating secrets and updating subscriptions are separate
    -- operations which don't conflict with each other.
    subscription_gen INT NOT NULL,
    -- URL of the endpoint webhooks are delivered to.
    endpoint STRING(512) NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_alert_rx_by_id
ON omicron.public.alert_receiver (id)
WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS lookup_alert_rx_by_name
ON omicron.public.alert_receiver (
    name
) WHERE
    time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.webhook_secret (
    -- ID of this secret.
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    -- N.B. that this will always be equal to `time_created` for secrets, as
    -- they are never modified once created.
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    -- UUID of the webhook receiver (foreign key into
    -- `omicron.public.webhook_rx`)
    rx_id UUID NOT NULL,
    -- Secret value.
    secret STRING(512) NOT NULL
);

CREATE INDEX IF NOT EXISTS lookup_webhook_secrets_by_rx
ON omicron.public.webhook_secret (
    rx_id
) WHERE
    time_deleted IS NULL;

-- Alert classes.
--
-- When creating new alert classes, be sure to add them here!
CREATE TYPE IF NOT EXISTS omicron.public.alert_class AS ENUM (
    -- Liveness probes, which are technically not real alerts, but, you know...
    'probe',
    -- Test classes used to test globbing.
    --
    -- These are not publicly exposed.
    'test.foo',
    'test.foo.bar',
    'test.foo.baz',
    'test.quux.bar',
    'test.quux.bar.baz',
    'hardware.power_shelf.psu.insert',
    'hardware.power_shelf.psu.remove',
    'silo.certificate.expiring',
    'silo.certificate.expired'
    -- Add new alert classes here!
);

-- The set of alert class filters (either alert class names or alert class glob
-- patterns) associated with a alert receiver.
--
-- This is used when creating entries in the alert_subscription table to
-- indicate that a alert receiver is interested in a given event class.
CREATE TABLE IF NOT EXISTS omicron.public.alert_glob (
    -- UUID of the alert receiver (foreign key into
    -- `omicron.public.alert_receiver`)
    rx_id UUID NOT NULL,
    -- An event class glob to which this receiver is subscribed.
    glob STRING(512) NOT NULL,
    -- Regex used when evaluating this filter against concrete alert classes.
    regex STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    -- The database schema version at which this glob was last expanded.
    --
    -- This is used to detect when a glob must be re-processed to generate exact
    -- subscriptions on schema changes.
    --
    -- If this is NULL, no exact subscriptions have been generated for this glob
    -- yet (i.e. it was just created)
    schema_version STRING(64),

    PRIMARY KEY (rx_id, glob)
);

-- Look up all event class globs for an alert receiver.
CREATE INDEX IF NOT EXISTS lookup_alert_globs_for_rx
ON omicron.public.alert_glob (
    rx_id
);

CREATE INDEX IF NOT EXISTS lookup_alert_globs_by_schema_version
ON omicron.public.alert_glob (schema_version);

CREATE TABLE IF NOT EXISTS omicron.public.alert_subscription (
    -- UUID of the alert receiver (foreign key into
    -- `omicron.public.alert_receiver`)
    rx_id UUID NOT NULL,
    -- An alert class to which the receiver is subscribed.
    alert_class omicron.public.alert_class NOT NULL,
    -- If this subscription is a concrete instantiation of a glob pattern, the
    -- value of the glob that created it (and, a foreign key into
    -- `webhook_rx_event_glob`). If the receiver is subscribed to this exact
    -- event class, then this is NULL.
    --
    -- This is used when deleting a glob subscription, as it is necessary to
    -- delete any concrete subscriptions to individual event classes matching
    -- that glob.
    glob STRING(512),

    time_created TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (rx_id, alert_class)
);

-- Look up all receivers subscribed to an alert class. This is used by
-- the dispatcher to determine who is interested in a particular event.
CREATE INDEX IF NOT EXISTS lookup_alert_rxs_for_class
ON omicron.public.alert_subscription (
    alert_class
);

-- Look up all exact event class subscriptions for a receiver.
--
-- This is used when generating a view of all user-provided original
-- subscriptions provided for a receiver. That list is generated by looking up
-- all exact event class subscriptions for the receiver ID in this table,
-- combined with the list of all globs in the `alert_glob` table.
CREATE INDEX IF NOT EXISTS lookup_exact_subscriptions_for_alert_rx
on omicron.public.alert_subscription (
    rx_id
) WHERE glob IS NULL;

/*
 * Alert message queue.
 */

CREATE TABLE IF NOT EXISTS omicron.public.alert (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    -- The class of alert that this is.
    alert_class omicron.public.alert_class NOT NULL,
    -- Actual alert data. The structure of this depends on the alert class and
    -- version.
    payload JSONB NOT NULL,

    -- Set when dispatch entries have been created for this alert.
    time_dispatched TIMESTAMPTZ,
    -- The number of receivers that this alart was dispatched to.
    num_dispatched INT8 NOT NULL,

    -- The ID of the fault management case that created this alert, if any.
    case_id UUID,

    -- The version of the alert class' schema that this alert's payload conforms
    -- to, starting at version 0.
    alert_version INT8 NOT NULL,

    CONSTRAINT time_dispatched_set_if_dispatched CHECK (
        (num_dispatched = 0) OR (time_dispatched IS NOT NULL)
    ),

    CONSTRAINT num_dispatched_is_positive CHECK (
        (num_dispatched >= 0)
    ),

    CONSTRAINT alert_version_is_non_negative CHECK (
        (alert_version >= 0)
    )
);

-- Singleton probe alert
INSERT INTO omicron.public.alert (
    id,
    time_created,
    time_modified,
    alert_class,
    payload,
    time_dispatched,
    num_dispatched,
    alert_version
) VALUES (
    -- NOTE: this UUID is duplicated in nexus_db_model::alert.
    '001de000-7768-4000-8000-000000000001',
    NOW(),
    NOW(),
    'probe',
    '{}',
    -- Pretend to be dispatched so we won't show up in "list alerts needing
    -- dispatch" queries
    NOW(),
    0,
    0
) ON CONFLICT DO NOTHING;

-- This index is used by the `alert_select_next_for_dispatch` query in the alert
-- dispatcher background task, which selects the oldest not-yet-dispatched
-- alert:
--
--     WHERE time_dispatched IS NULL ORDER BY time_created ASC LIMIT 1
--
-- The `time_dispatched` prefix constrains the scan to undispatched alerts, and
-- the `time_created` suffix provides the ordering, so this is a single indexed
-- seek with no sort (rather than sorting every undispatched alert).
--
-- The `EXPLAIN` output will encourage us to make this into a covering index. I
-- didn't do that, because duplicating all the fields, including the JSON, is a
-- lot of work to do in the write path, and the pkey index join in the
-- `alert_select_next_for_dispatch` isn't a big deal, since the query only ever
-- reads one row at a time.
CREATE INDEX IF NOT EXISTS lookup_alerts_by_time_dispatched
ON omicron.public.alert (
    time_dispatched,
    time_created
);

CREATE INDEX IF NOT EXISTS lookup_alerts_by_time_created
ON omicron.public.alert (
    time_created
);

CREATE INDEX IF NOT EXISTS lookup_alerts_by_class
ON omicron.public.alert (
    alert_class
);

CREATE INDEX IF NOT EXISTS lookup_alerts_for_fm_case
ON omicron.public.alert (
    case_id
);

/*
 * Alert message dispatching and delivery attempts.
 */

-- Describes why an alert delivery was triggered
CREATE TYPE IF NOT EXISTS omicron.public.alert_delivery_trigger AS ENUM (
    --  This delivery was triggered by the alert being dispatched.
    'alert',
    -- This delivery was triggered by an explicit call to the alert resend API.
    'resend',
    --- This delivery is a liveness probe.
    'probe'
);

-- Describes the state of an alert delivery
CREATE TYPE IF NOT EXISTS omicron.public.alert_delivery_state AS ENUM (
    --  This delivery has not yet completed.
    'pending',
    -- This delivery has failed.
    'failed',
    --- This delivery has completed successfully.
    'delivered'
);

-- Delivery dispatch table for webhook receivers.
CREATE TABLE IF NOT EXISTS omicron.public.webhook_delivery (
    -- UUID of this delivery.
    id UUID PRIMARY KEY,
    --- UUID of the alert (foreign key into `omicron.public.alert`).
    alert_id UUID NOT NULL,
    -- UUID of the webhook receiver (foreign key into
    -- `omicron.public.alert_receiver`)
    rx_id UUID NOT NULL,

    triggered_by omicron.public.alert_delivery_trigger NOT NULL,

    --- Delivery attempt count. Starts at 0.
    attempts INT2 NOT NULL,

    time_created TIMESTAMPTZ NOT NULL,
    -- If this is set, then this webhook message has either been delivered
    -- successfully, or is considered permanently failed.
    time_completed TIMESTAMPTZ,

    state omicron.public.alert_delivery_state NOT NULL,

    -- Deliverator coordination bits
    deliverator_id UUID,
    time_leased TIMESTAMPTZ,

    CONSTRAINT attempts_is_non_negative CHECK (attempts >= 0),
    CONSTRAINT active_deliveries_have_started_timestamps CHECK (
        (deliverator_id IS NULL) OR (
            deliverator_id IS NOT NULL AND time_leased IS NOT NULL
        )
    ),
    CONSTRAINT time_completed_iff_not_pending CHECK (
        (state = 'pending' AND time_completed IS NULL) OR
            (state != 'pending' AND time_completed IS NOT NULL)
    )
);

-- Ensure that initial delivery attempts (nexus-dispatched) are unique to avoid
-- duplicate work when an alert is dispatched. For deliveries created by calls
-- to the webhook event resend API, we don't enforce this constraint, to allow
-- re-delivery to be triggered multiple times.
CREATE UNIQUE INDEX IF NOT EXISTS one_webhook_event_dispatch_per_rx
ON omicron.public.webhook_delivery (
    alert_id, rx_id
)
WHERE
    triggered_by = 'alert';

-- Index for looking up all webhook messages dispatched to a receiver ID
CREATE INDEX IF NOT EXISTS lookup_webhook_delivery_dispatched_to_rx
ON omicron.public.webhook_delivery (
    rx_id, alert_id
);

-- Index for looking up all delivery attempts for an alert
CREATE INDEX IF NOT EXISTS lookup_webhook_deliveries_for_alert
ON omicron.public.webhook_delivery (
    alert_id
);

-- Index for looking up all currently in-flight webhook messages, and ordering
-- them by their creation times.
CREATE INDEX IF NOT EXISTS webhook_deliveries_in_flight
ON omicron.public.webhook_delivery (
    time_created, id
) WHERE
    time_completed IS NULL;


-- Order/filter deliveries by creation time, regardless of completion state.
CREATE INDEX IF NOT EXISTS lookup_webhook_deliveries_by_time_created
ON omicron.public.webhook_delivery (
    time_created, id
);

-- Filter deliveries by their delivery state.
CREATE INDEX IF NOT EXISTS lookup_webhook_deliveries_by_state
ON omicron.public.webhook_delivery (
    state
);

-- Filter deliveries by their trigger.
CREATE INDEX IF NOT EXISTS lookup_webhook_deliveries_by_trigger
ON omicron.public.webhook_delivery (
    triggered_by
);

CREATE TYPE IF NOT EXISTS omicron.public.webhook_delivery_attempt_result as ENUM (
    -- The delivery attempt failed with an HTTP error.
    'failed_http_error',
    -- The delivery attempt failed because the receiver endpoint was
    -- unreachable.
    'failed_unreachable',
    --- The delivery attempt connected successfully but no response was received
    --  within the timeout.
    'failed_timeout',
    -- The delivery attempt succeeded.
    'succeeded'
);

CREATE TABLE IF NOT EXISTS omicron.public.webhook_delivery_attempt (
    -- Primary key
    id UUID PRIMARY KEY,
    -- Foreign key into `omicron.public.webhook_delivery`.
    delivery_id UUID NOT NULL,
    -- attempt number.
    attempt INT2 NOT NULL,

    -- UUID of the webhook receiver (foreign key into
    -- `omicron.public.webhook_rx`)
    rx_id UUID NOT NULL,

    result omicron.public.webhook_delivery_attempt_result NOT NULL,

    -- This is an INT4 to ensure we can store any unsigned 16-bit number,
    -- although status code > 599 would be Very Surprising...
    response_status INT4,
    response_duration INTERVAL,
    time_created TIMESTAMPTZ NOT NULL,
    -- UUID of the Nexus who did this delivery attempt.
    deliverator_id UUID NOT NULL,
    unreachable_reason STRING,

    -- Attempt numbers start at 1
    CONSTRAINT attempts_start_at_1 CHECK (attempt >= 1),

    -- Ensure response status codes are not negative.
    -- We could be more prescriptive here, and also check that they're >= 100
    -- and <= 599, but some servers may return weird stuff, and we'd like to be
    -- able to record that they did that.
    CONSTRAINT response_status_is_unsigned CHECK (
        (response_status IS NOT NULL AND response_status >= 0) OR
            (response_status IS NULL)
    ),

    CONSTRAINT response_iff_not_unreachable CHECK (
        (
            -- If the result is 'succeedeed' or 'failed_http_error', response
            -- data must be present.
            (result = 'succeeded' OR result = 'failed_http_error') AND (
                response_status IS NOT NULL AND
                response_duration IS NOT NULL
            )
        ) OR (
            -- If the result is 'failed_unreachable' or 'failed_timeout', no
            -- response data is present.
            (result = 'failed_unreachable' OR result = 'failed_timeout') AND (
                response_status IS NULL AND
                response_duration IS NULL
            )
        )
    ),

    -- If the result is 'failed_unreachable', we must also record the error
    -- message. Otherwise, that field must be NULL.
    CONSTRAINT unreachable_reason_iff_unreachable CHECK (
        (result = 'failed_unreachable' AND unreachable_reason IS NOT NULL) OR
        (result != 'failed_unreachable' AND unreachable_reason IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS lookup_attempts_for_webhook_delivery
ON omicron.public.webhook_delivery_attempt (
    delivery_id
);

CREATE INDEX IF NOT EXISTS lookup_webhook_delivery_attempts_to_rx
ON omicron.public.webhook_delivery_attempt (
    rx_id
);

CREATE TYPE IF NOT EXISTS omicron.public.user_data_export_resource_type AS ENUM (
  'snapshot',
  'image'
);

CREATE TYPE IF NOT EXISTS omicron.public.user_data_export_state AS ENUM (
  'requested',
  'assigning',
  'live',
  'deleting',
  'deleted'
);

/*
 * This table contains a record when a snapshot is being exported.
 */
CREATE TABLE IF NOT EXISTS omicron.public.user_data_export (
    id UUID PRIMARY KEY,

    state omicron.public.user_data_export_state NOT NULL,
    operating_saga_id UUID,
    generation INT8 NOT NULL,

    resource_id UUID NOT NULL,
    resource_type omicron.public.user_data_export_resource_type NOT NULL,
    resource_deleted BOOL NOT NULL,

    pantry_ip INET,
    pantry_port INT4 CHECK (pantry_port BETWEEN 0 AND 65535),
    volume_id UUID
);

CREATE INDEX IF NOT EXISTS lookup_export_by_resource_type
ON omicron.public.user_data_export (resource_type);

CREATE UNIQUE INDEX IF NOT EXISTS one_export_record_per_resource
ON omicron.public.user_data_export (resource_id)
WHERE state != 'deleted';

CREATE INDEX IF NOT EXISTS lookup_export_by_volume
ON omicron.public.user_data_export (volume_id);

CREATE INDEX IF NOT EXISTS lookup_export_by_state
ON omicron.public.user_data_export (state);

/*
 * Ereports
 *
 * See RFD 520 for details:
 * https://rfd.shared.oxide.computer/rfd/520
 */

 CREATE TYPE IF NOT EXISTS omicron.public.ereporter_type AS ENUM (
    'sp',
    'host'
);

 CREATE TABLE IF NOT EXISTS omicron.public.ereport (
    /*
     * the primary key for an ereport is formed from the tuple of the
     * reporter's restart ID (a randomly generated UUID) and the ereport's ENA
     * (a 64-bit integer that uniquely identifies the ereport within that
     * restart of the reporter).
     *
     * see: https://rfd.shared.oxide.computer/rfd/520#ereport-metadata
     */
    restart_id UUID NOT NULL,
    ena INT8 NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* time at which the ereport was collected */
    time_collected TIMESTAMPTZ NOT NULL,
    /* UUID of the Nexus instance that collected the ereport */
    collector_id UUID NOT NULL,

    /*
     * VPD identity of the reporter.
     *
     * unlike the SP location and sled UUID, these fields are always nullable,
     * regardless of whether the ereport was reported by a SP or the host OS.
     * this is necessary because an ereport may be generated in a state where
     * the SP doesn't know who or what it is.
     * consider that "i don't know my own identity" is a reasonable condition
     * to want to generate an ereport about!
     */
    part_number STRING,
    serial_number STRING,

    /*
     * The ereport class, which indicates the category of event reported.
     *
     * This is nullable, as it is extracted from the report JSON, and reports
     * missing class information must still be ingested.
     */
    class STRING,

    /*
     * JSON representation of the ereport as received from the SP.
     *
     * the raw JSON representation of the ereport is always stored, alongside
     * any more structured data that we extract from it, as extracting data
     * from the received ereport requires additional knowledge of the ereport
     * formats generated by the SP and its various tasks. as these may change,
     * and new ereports may be added which Nexus may not yet be aware of,
     * we always store the raw JSON representation of the ereport. as Nexus
     * becomes aware of new ereport schemas, it can go back and extract
     * structured data from previously collected ereports with those schemas,
     * but this is only possible if the JSON blob is persisted.
     *
     * see also: https://rfd.shared.oxide.computer/rfd/520#data-model
     */
    report JSONB NOT NULL,

    /*
     * whether this ereport was generated by SP firmware or the host OS.
     *
     * This determines the key used to identify the reporter:
     * - for SP ereports, the reporter is identified by its SP type and slot,
     *   which is how the SP is indexed when requesting ereports from MGS.
     * - for host OS ereports, the reporter is identified by the sled UUID.
     *
     * The reporter type dictates the following:
     * - whether a sled UUID is present (for host OS reporters, this identifies
     *   the sled-agent from which the ereports were received).
     * - whether the `slot` number field is nullable (it is always present for
     *   SP ereports).
     */
    reporter omicron.public.ereporter_type NOT NULL,

    /* sled UUID for host OS reporters. */
    sled_id UUID,

    /*
     * physical location of the reporter is represented by the slot type and
     * slot number.
     */
    slot_type omicron.public.sp_type NOT NULL,
    /*
     * for SP reporters, the slot number is never NULL, as the slot type and
     * number are used to identify the SP's location when requesting ereports
     * from MGS.
     *
     * for host OS reporters, the slot number may be NULL, as it is possible
     * for a sled to be part of the control plane before Nexus is aware of
     * its location, since inventory collection is performed asynchronously.
     */
    slot INT4,

    /*
     * if this is non-NULL, the ereport has *definitely* been seen by at least
     * one committed sitrep at some point in time. if it is `NULL`, the
     * ereport may or may not have been included in a sitrep, and you will
     * have to actually check the sitrep to find out.
     *
     * when this is non-NULL, the value is the ID of the sitrep which the
     `fm_rendezvous` task was executing when this ereport was marked as seen.
     * because execution may lag arbitrarily behind the generation of new
     * sitreps, this does *not* indicate that this was the *first* sitrep in
     * which this ereport was seen (which is why this is called "marked seen
     * in" rather than "first seen in" or similar) --- in general, this field
     * should basically just be treated as a `bool` (`true` if non-NULL,
     * `false` if NULL), and the actual value of the sitrep ID is included
    * only to provide *some* record for human-readable debugging purposes.
     *
     * have fun!
     */
    marked_seen_in UUID,

    CONSTRAINT reporter_identity_validity CHECK (
        (
            -- ereports from SPs must have a SP type and slot, and must not
            -- have a sled ID.
            reporter = 'sp'
                AND slot IS NOT NULL
                AND sled_id IS NULL
        ) OR (
            -- ereports from the sled host OS must have a sled ID, and must
            -- have the 'sled' slot type (as switches and PSCs do not have
            -- a host OS)
            reporter = 'host'
                AND sled_id IS NOT NULL
                AND slot_type = 'sled'
        )
    ),

    PRIMARY KEY (restart_id, ena)
);

CREATE INDEX IF NOT EXISTS lookup_ereports_by_location
ON omicron.public.ereport (
    slot_type,
    slot,
    time_collected
)
WHERE
    time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_ereports_by_sled
ON omicron.public.ereport (
    sled_id,
    time_collected
)
WHERE
    sled_id IS NOT NULL
    AND time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_ereports_by_serial
ON omicron.public.ereport (
    serial_number
)
STORING (
    time_collected,
    reporter,
    sled_id,
    slot_type,
    slot
)
WHERE
     time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_ereports_by_class
ON omicron.public.ereport (
    class
)
WHERE
    time_deleted IS NULL;

-- Targeted partial index supporting fm_analysis preparation: filter by class
-- (FM analysis's `known_ereport_classes`) restricted to ereports that are
-- still unprocessed, ordered by the (restart_id, ena) pagination key.
CREATE INDEX IF NOT EXISTS lookup_unmarked_ereports_by_class
ON omicron.public.ereport (
    class, restart_id, ena
)
WHERE
    marked_seen_in IS NULL
    AND time_deleted IS NULL;

CREATE INDEX IF NOT EXISTS lookup_unseen_ereports
ON omicron.public.ereport (
    restart_id, ena
)
WHERE
    marked_seen_in IS NULL
    AND time_deleted IS NULL;

-- Table tracking the timestamp of the first ereport received from each restart
-- ID.
CREATE TABLE IF NOT EXISTS omicron.public.ereporter_restart (
    -- The reporter restart ID.
    --
    -- This corresponds to the `restart_id` column in `omicron.public.ereport`.
    id UUID PRIMARY KEY,
    -- The timestamp at which the first ereport received from this restart ID
    -- was collected.
    --
    -- This is set when inserting a tranche of ereports with a restart ID that
    -- does not already exist in the database. If ereports with an *earlier*
    -- `time_collected` timestamp are inserted, this timestamp may be adjusted
    -- backwards in time to reflect that the restart ID was encountered earlier
    -- than we believe it to have been.
    time_first_seen TIMESTAMPTZ NOT NULL,
    -- Whether this ereport was generated by SP firmware or the host OS.
    reporter omicron.public.ereporter_type NOT NULL,
    -- The type of the physical slot occupied by the reporter.
    slot_type omicron.public.sp_type NOT NULL,
    -- The number of the physical slot occupied by the reporter.
    --
    -- For sled host OS reporters, this may be NULL if the sled's location is
    -- not known to the system when the ereport was received. If the physical
    -- location of the sled is determined later, subsequent attempts to insert
    -- ereports will update this field.
    slot INT4,
    -- The ID of the rack that the reporter is located in.
    rack_id UUID NOT NULL,
    -- The time at which the most recently received ereport from this restart
    -- ID was collected.
    --
    -- As new ereports are inserted into the database, this field is updated to
    -- the collection time of those ereports, if their collection time is more
    -- recent than the current value. This value will only ever move forwards
    -- in time as new ereports are collected.
    time_latest_ereport_received TIMESTAMPTZ NOT NULL,

    CONSTRAINT reporter_validity CHECK (
        (
            -- ereports from SPs must always have a SP type and slot, so we need
            -- not worry about temporarily accepting NULL slots so that they can
            -- be back-populated later as we do for host OS reporters.
            reporter = 'sp'  AND slot IS NOT NULL
        ) OR (
            -- ereports from the sled host OS must have the 'sled' slot type (as
            -- switches and PSCs do not have a host OS)
            reporter = 'host' AND slot_type = 'sled'
        )
    )
);

/*
    * Fault management situation reports (and accessories)
    *
    * See RFD 603 for details:
    * https://rfd.shared.oxide.computer/rfd/603
*/
CREATE TABLE IF NOT EXISTS omicron.public.fm_sitrep (
    -- The ID of this sitrep.
    id UUID PRIMARY KEY,
    --  The ID of the parent sitrep.
    --
    -- A sitrep's _parent_ is the sitrep that was current when the planning
    -- phase that produced that sitrep ran. The parent sitrep is a planning
    -- input that produced this sitrep.
    --
    -- This is effectively a foreign key back to this table; however, it is
    -- allowed to be NULL: the initial sitrep has no parent. Additionally,
    -- it may be non-NULL but no longer reference a row in this table: once a
    -- child sitrep has been created from a parent, it's possible for the
    -- parent to be deleted. We do not NULL out this field on such a deletion,
    -- so we can always see that there had been a particular parent even if
    -- it's now gone.
    parent_sitrep_id UUID,
    -- The ID of the inventory collection that was used as input to this
    -- sitrep.
    --
    -- This is a foreign key that references a row in the `inv_collection`
    -- table (and other inventory records associated with that collection).
    --
    -- Note that inventory collections are pruned on a separate schedule
    -- from sitreps, so the inventory collection records may not exist.
    inv_collection_id UUID NOT NULL,

    -- The time at which this sitrep was created.
    --
    -- This field is not semantically meaningful and is intended for
    -- debugging purposes.
    time_created TIMESTAMPTZ NOT NULL,
    -- The Omicron zone UUID of the Nexus instance that created this
    -- sitrep.
    --
    -- This field is not semantically meaningful and is intended for
    -- debugging purposes.
    creator_id UUID NOT NULL,
    -- A human-readable description of the changes represented by this
    -- sitrep.
    --
    -- This field is not semantically meaningful and is intended for
    -- debugging purposes.
    comment TEXT NOT NULL,

    -- The earliest time at which an inventory collection may have started if
    -- it is to be considered newer than the inventory collection that was used
    -- to produce this sitrep.
    next_inv_min_time_started TIMESTAMPTZ NOT NULL,

    -- Generation counter for alerts: `SitrepBuilder` increments this each time
    -- it builds a sitrep whose alert request set differs from its parent's.
    -- Alert creation compares it against the latest sitrep's value, rejecting
    -- inserts from a rendezvous task working from a stale sitrep. (It is the
    -- `rendezvous_alert_created` marker, not this generation, that prevents a
    -- deleted alert from being resurrected.)
    alert_generation INT8 NOT NULL,

    -- Generation counter for support bundles: `SitrepBuilder` increments this
    -- each time it builds a sitrep whose support bundle request set differs
    -- from its parent's. Support bundle creation compares it against the
    -- latest sitrep's value, rejecting inserts from a rendezvous task working
    -- from a stale sitrep. (It is the `rendezvous_support_bundle_created`
    -- marker, not this generation, that prevents a deleted bundle from being
    -- resurrected.)
    support_bundle_generation INT8 NOT NULL,

    -- Generation counter for the set of requested Problems. This is incremented
    -- every time the set of problems which exist in the sitrep differs from the
    -- parent, like the alert and support bundle generations. Note that this
    -- generation only applies to the set of problems which *exist*; changes to
    -- problems once they are created are tracked by the individual problems'
    -- revision counters.
    problem_generation INT8 NOT NULL
);

-- Index for looking up all potential children of a given parent sitrep.
CREATE INDEX IF NOT EXISTS
    lookup_sitreps_by_parent_id
ON omicron.public.fm_sitrep (parent_sitrep_id);

-- The history of current sitreps.
--
-- The sitrep with the highest `version` in this table is the current sitrep.
CREATE TABLE IF NOT EXISTS omicron.public.fm_sitrep_history (
    -- Monotonically increasing version for all FM sitreps.
    version INT8 PRIMARY KEY,

    -- Effectively a foreign key into the `fm_sitrep` table, but may
    -- reference a fm_sitrep that has been deleted (if this sitrep is
    --  no longer current; the current sitrep must not be deleted).
    sitrep_id UUID NOT NULL,

    -- Timestamp for when this sitrep was made current.
    time_made_current TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS
    lookup_sitrep_version_by_id
ON omicron.public.fm_sitrep_history (sitrep_id);

-- Human-readable debugging reports for a sitrep.
--
-- These are for diagnostic purposes only (i.e. for use by omdb, inclusion in
-- support bundles, etc), and are not intended as operational data.
CREATE TABLE IF NOT EXISTS omicron.public.fm_sitrep_analysis_report (
    -- The ID of the sitrep that these reports describe.
    -- This is a foreign key into the `fm_sitrep` table.
    sitrep_id UUID PRIMARY KEY,

    -- The Git commit of the Nexus that produced this report.
    git_commit STRING(64) NOT NULL,

    -- A JSON object describing the inputs to the analysis phase that produced
    -- this sitrep (collected during the analysis phase).
    input_report JSONB NOT NULL,

    -- A JSON object describing the analysis phase that produced this sitrep.
    analysis_report JSONB NOT NULL
);


CREATE TYPE IF NOT EXISTS omicron.public.diagnosis_engine AS ENUM (
    'power_shelf',
    'physical_disk',
    'saga',
    'certificate',
    'smf_service'
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_case (
    -- Case UUID
    id UUID NOT NULL,
    -- UUID of the sitrep in which the case had this state.
    sitrep_id UUID NOT NULL,

    de omicron.public.diagnosis_engine NOT NULL,

    -- UUID of the sitrep in which the case was created.
    created_sitrep_id UUID NOT NULL,

    -- UUID of the sitrep in which the case was closed. If this is not NULL,
    -- then the case has been closed.
    closed_sitrep_id UUID,

    comment TEXT NOT NULL,

    PRIMARY KEY (sitrep_id, id)
);

CREATE INDEX IF NOT EXISTS
    lookup_fm_cases_for_sitrep
ON omicron.public.fm_case (sitrep_id);

-- Per-engine "facts" attached to a case. Each diagnosis engine persists its
-- facts in its own table (one table per engine), with a fact's content
-- represented as typed columns. The `fm_fact_physical_disk` table below holds
-- the physical-disk engine's facts.
CREATE TYPE IF NOT EXISTS omicron.public.fm_fact_physical_disk_kind AS ENUM (
    'zpool_unhealthy'
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_fact_physical_disk (
    -- Stable UUID for this fact across sitreps.
    id UUID NOT NULL,
    -- Sitrep this row belongs to.
    sitrep_id UUID NOT NULL,
    -- UUID of the case this fact attaches to.
    case_id UUID NOT NULL,
    -- UUID of the sitrep in which this fact was first added. Preserved
    -- unchanged when the fact is carried forward into a child sitrep, so
    -- this can be used to tell at a glance how long a fact has been
    -- attached to its case. Debug-only.
    created_sitrep_id UUID NOT NULL,
    -- Free-form, debug-only comment.
    comment TEXT NOT NULL,

    -- The physical disk this fact is about. Common to every kind of
    -- physical-disk fact (the case is keyed by it), so it is always present
    -- regardless of `kind`.
    physical_disk_id UUID NOT NULL,

    -- Which physical-disk fact this row represents. The columns below are
    -- populated according to this discriminant (see the CHECK constraint).
    kind omicron.public.fm_fact_physical_disk_kind NOT NULL,

    -- Columns for a 'zpool_unhealthy' fact. NULL for any other kind.
    zpool_id UUID,
    last_seen_health omicron.public.inv_zpool_health,
    observed_in_inv UUID,
    time_observed TIMESTAMPTZ,

    PRIMARY KEY (sitrep_id, id),

    -- Each kind's constraint checks only that its own columns are present,
    -- not that others are NULL, so future kinds may share columns.
    CONSTRAINT zpool_unhealthy_columns_present CHECK (
        kind != 'zpool_unhealthy' OR (
            zpool_id IS NOT NULL
            AND last_seen_health IS NOT NULL
            AND observed_in_inv IS NOT NULL
            AND time_observed IS NOT NULL
        )
    )
);

-- The saga diagnosis engine's facts. See the comment on the physical-disk
-- engine above: one table per engine, fact content as typed columns.
CREATE TYPE IF NOT EXISTS omicron.public.fm_fact_saga_kind AS ENUM (
    'not_progressing',
    'owner_not_current_generation',
    'abandoned'
);

CREATE TYPE IF NOT EXISTS omicron.public.fm_fact_saga_orphan_reason AS ENUM (
    'quiesced',
    'expunged'
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_fact_saga (
    -- Stable UUID for this fact across sitreps.
    id UUID NOT NULL,
    -- Sitrep this row belongs to.
    sitrep_id UUID NOT NULL,
    -- UUID of the case this fact attaches to.
    case_id UUID NOT NULL,
    -- UUID of the sitrep in which this fact was first added. Preserved
    -- unchanged when the fact is carried forward into a child sitrep.
    -- Debug-only.
    created_sitrep_id UUID NOT NULL,
    -- Free-form, debug-only comment.
    comment TEXT NOT NULL,

    -- The saga this fact is about. Common to every kind of saga fact (the
    -- case is keyed by it), so it is always present regardless of `kind`.
    --
    -- Fact payloads carry only the fields that define the condition; data
    -- that merely describes the saga (e.g., its name) is looked up from the
    -- saga table when a case is acted on.
    saga_id UUID NOT NULL,

    -- Which saga fact this row represents. The columns below are populated
    -- according to this discriminant (see the CHECK constraint).
    kind omicron.public.fm_fact_saga_kind NOT NULL,

    -- Columns for a 'not_progressing' fact. NULL for any other kind.
    saga_state omicron.public.saga_state,
    last_event_time TIMESTAMPTZ,

    -- Columns for an 'owner_not_current_generation' fact. NULL for any other
    -- kind.
    current_sec UUID,
    orphan_reason omicron.public.fm_fact_saga_orphan_reason,

    PRIMARY KEY (sitrep_id, id),

    -- Each kind's constraint checks only that its own columns are present,
    -- not that others are NULL, so future kinds may share columns.
    CONSTRAINT not_progressing_columns_present CHECK (
        kind != 'not_progressing' OR (
            saga_state IN ('running', 'unwinding')
            AND last_event_time IS NOT NULL
        )
    ),
    CONSTRAINT owner_not_current_generation_columns_present CHECK (
        kind != 'owner_not_current_generation' OR (
            current_sec IS NOT NULL
            AND orphan_reason IS NOT NULL
        )
    )
);

-- The certificate diagnosis engine's facts. See the comment on the
-- physical-disk engine above: one table per engine, fact content as typed
-- columns.
CREATE TYPE IF NOT EXISTS omicron.public.fm_fact_certificate_kind AS ENUM (
    'best_certificate_expiring',
    'best_certificate_expired'
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_fact_certificate (
    -- Stable UUID for this fact across sitreps.
    id UUID NOT NULL,
    -- Sitrep this row belongs to.
    sitrep_id UUID NOT NULL,
    -- UUID of the case this fact attaches to.
    case_id UUID NOT NULL,
    -- UUID of the sitrep in which this fact was first added. Preserved
    -- unchanged when the fact is carried forward into a child sitrep.
    -- Debug-only.
    created_sitrep_id UUID NOT NULL,
    -- Free-form, debug-only comment.
    comment TEXT NOT NULL,

    -- The silo this fact is about. Common to every kind of certificate fact
    -- (the case is keyed by it), so it is always present regardless of
    -- `kind`.
    --
    -- Fact payloads carry only the fields that define the condition; data
    -- that merely describes the silo or certificate (e.g., their names) is
    -- looked up from the silo and certificate tables when a case is acted on.
    silo_id UUID NOT NULL,

    -- Which certificate fact this row represents.
    kind omicron.public.fm_fact_certificate_kind NOT NULL,

    -- Both kinds carry the same payload: the silo's best certificate (latest
    -- leaf `not_after`) when the fact was recorded, and that `not_after`. A
    -- kind with a different payload would add nullable columns here with a
    -- CHECK constraint keyed on `kind`, as `fm_fact_saga` does.
    certificate_id UUID NOT NULL,
    not_after TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (sitrep_id, id)
);

-- The SMF service diagnosis engine's facts.
CREATE TYPE IF NOT EXISTS omicron.public.fm_fact_smf_service_kind AS ENUM (
    'in_maintenance'
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_fact_smf_service (
    -- Stable UUID for this fact across sitreps.
    id UUID NOT NULL,
    -- Sitrep this row belongs to.
    sitrep_id UUID NOT NULL,
    -- UUID of the case this fact attaches to.
    case_id UUID NOT NULL,
    -- UUID of the sitrep in which this fact was first added. Preserved
    -- unchanged when the fact is carried forward into a child sitrep.
    -- Debug-only.
    created_sitrep_id UUID NOT NULL,
    -- Free-form, debug-only comment.
    comment TEXT NOT NULL,

    -- The SMF service instance this fact is about. Common to every kind of
    -- SMF service fact (the case is keyed by it), so it is always present
    -- regardless of `kind`.
    sled_id UUID NOT NULL,
    zone_name TEXT NOT NULL,
    fmri TEXT NOT NULL,

    -- Which SMF service fact this row represents.
    kind omicron.public.fm_fact_smf_service_kind NOT NULL,

    -- The inventory collection in which the service was observed, and when
    -- the sled agent observed it.
    observed_in_inv UUID NOT NULL,
    time_observed TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (sitrep_id, id)
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_ereport_in_case (
    -- ID of this association. When an ereport is assigned to a case, that
    -- association is assigned a UUID. These are used primarily to aid in
    -- paginating queries to this table, which would otherwise require a
    -- three-column pagination utility in order to paginate by (case_id,
    -- restart_id, ena).
    id UUID NOT NULL,
    --  The ereport's identity.
    restart_id UUID NOT NULL,
    ena INT8 NOT NULL,

    -- UUID of the case the ereport is assigned to.
    case_id UUID NOT NULL,

    -- UUID of the sitrep in which this assignment exists.
    sitrep_id UUID NOT NULL,
    -- UUID of the sitrep in which the ereport was initially assigned to this
    -- case.
    assigned_sitrep_id UUID NOT NULL,

    comment TEXT NOT NULL,

    PRIMARY KEY (sitrep_id, id)
);

-- The same ereport may not be assigned to the same case multiple times.
CREATE UNIQUE INDEX IF NOT EXISTS
    lookup_ereport_assignments_by_ereport
ON omicron.public.fm_ereport_in_case (
    sitrep_id,
    case_id,
    restart_id,
    ena
);

CREATE INDEX IF NOT EXISTS
    lookup_ereports_assigned_to_fm_case
ON omicron.public.fm_ereport_in_case (sitrep_id, case_id);

-- Alerts requested by a fault management sitrep.
--
-- These represent the list of alerts which the fault management system would
-- like to have created as of a given sitrep. If (and only if) the sitrep is
-- made current, then the `fm_rendezvous` background task will create
-- corresponding entries in the `omicron.public.fm_alert` table. The primary
-- keys for these alerts (the alert UUID) is provided by the alert request,
-- preventing the same alert from being created multiple times.
--
-- Records in this table are inserted when a sitrep is created, and are deleted
-- when the sitrep corresponding to the alert request record's `sitrep_id` is
-- deleted. However, alert requests are carried forwards into subsequent sitreps
-- for as long as the fault management case containing them exists, so that the
-- fault management system may track which events within a case it has already
-- requested alerts for.
CREATE TABLE IF NOT EXISTS omicron.public.fm_alert_request (
    -- Requested alert UUID
    id UUID NOT NULL,
    -- UUID of the current sitrep that this alert request record is part of.
    --
    -- Note that this is *not* the sitrep in which the alert was requested.
    sitrep_id UUID NOT NULL,
    -- UUID of the original sitrep in which the alert was first requested.
    requested_sitrep_id UUID NOT NULL,
    -- UUID of the case to which this alert request belongs.
    case_id UUID NOT NULL,

    -- The class of alert that was requested
    alert_class omicron.public.alert_class NOT NULL,
    -- Actual alert data. The structure of this depends on the alert class and
    -- version.
    payload JSONB NOT NULL,
    -- A human-readable comment from the diagnosis engine explaining why it
    -- requested this alert.
    comment TEXT NOT NULL,

    -- The version of the alert class' schema that this alert's payload conforms
    -- to, starting at version 0.
    alert_version INT8 NOT NULL,

    PRIMARY KEY (sitrep_id, id),

    CONSTRAINT alert_version_is_non_negative CHECK (
        (alert_version >= 0)
    )
);

CREATE INDEX IF NOT EXISTS
    lookup_fm_alert_requests_for_case
ON omicron.public.fm_alert_request (sitrep_id, case_id);

CREATE TABLE IF NOT EXISTS omicron.public.fm_support_bundle_request (
    -- Requested support bundle UUID.
    id UUID NOT NULL,
    -- UUID of the current sitrep that this request record is part of.
    --
    -- Note that this is *not* the sitrep in which the bundle was requested.
    sitrep_id UUID NOT NULL,
    -- UUID of the original sitrep in which the bundle was first requested.
    requested_sitrep_id UUID NOT NULL,
    -- UUID of the case to which this request belongs.
    case_id UUID NOT NULL,
    -- A human-readable comment from the diagnosis engine explaining why it
    -- requested this support bundle.
    comment TEXT NOT NULL,

    PRIMARY KEY (sitrep_id, id)
);

CREATE INDEX IF NOT EXISTS
    lookup_fm_support_bundle_requests_for_case
ON omicron.public.fm_support_bundle_request (sitrep_id, case_id);

CREATE INDEX IF NOT EXISTS
    lookup_fm_support_bundle_request_by_id
ON omicron.public.fm_support_bundle_request (id)
STORING (requested_sitrep_id);

-- Child data selection tables owned by `fm_support_bundle_request`. The flags
-- table stores boolean columns for payload-less categories; the host_info and
-- ereports tables use row existence for categories that carry additional data.

CREATE TABLE IF NOT EXISTS omicron.public.fm_support_bundle_request_data_selection_flags (
    sitrep_id UUID NOT NULL,
    request_id UUID NOT NULL,
    include_reconfigurator BOOL NOT NULL,
    include_sled_cubby_info BOOL NOT NULL,
    include_sp_dumps BOOL NOT NULL,
    include_sp_components BOOL NOT NULL,

    PRIMARY KEY (sitrep_id, request_id)
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_support_bundle_request_data_selection_host_info (
    sitrep_id UUID NOT NULL,
    request_id UUID NOT NULL,
    all_sleds BOOL NOT NULL,
    sled_ids UUID[] NOT NULL DEFAULT ARRAY[],

    PRIMARY KEY (sitrep_id, request_id),
    CONSTRAINT all_sleds_and_specific_sleds_are_mutually_exclusive CHECK (
        NOT (all_sleds AND cardinality(sled_ids) > 0)
    )
);

CREATE TABLE IF NOT EXISTS omicron.public.fm_support_bundle_request_data_selection_ereports (
    sitrep_id UUID NOT NULL,
    request_id UUID NOT NULL,
    only_serials TEXT[] NOT NULL DEFAULT ARRAY[],
    only_classes TEXT[] NOT NULL DEFAULT ARRAY[],

    PRIMARY KEY (sitrep_id, request_id)
);

-- Bundle-wide time range applied to time-bounded categories (host-info logs
-- and ereports) at collection time. Row existence indicates a range was set.
CREATE TABLE IF NOT EXISTS omicron.public.fm_support_bundle_request_data_selection_time_range (
    sitrep_id UUID NOT NULL,
    request_id UUID NOT NULL,
    start_time TIMESTAMPTZ,
    end_time TIMESTAMPTZ,

    PRIMARY KEY (sitrep_id, request_id),
    CONSTRAINT start_before_end CHECK (
        start_time IS NULL OR end_time IS NULL OR start_time <= end_time
    )
);

-- Marker written by `SitrepGuardedInsert` atomically with a corresponding
-- alert row when FM rendezvous successfully creates an alert. This serves as
-- a guard against resurrection: if the alert is deleted after its initial
-- creation, but an executing sitrep still contains an fm_alert_request for the
-- same alert, this marker prevents `SitrepGuardedInsert` from re-creating
-- the alert.
--
-- A marker can be GC'ed in FM rendezvous when:
--   * its alert_id is not present in any fm_alert_request in the executing
--     sitrep,
--   * its created_at_generation is less than that of the alert_generation on
--     the sitrep being executed.
-- Taken together, these two conditions ensure that no sitrep will ever attempt
-- to resurrect a deleted alert, meaning the marker is no longer needed.
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_alert_created (
    alert_id UUID PRIMARY KEY,
    created_at_generation INT8 NOT NULL
);

-- Marker written by `SitrepGuardedInsert` atomically with a corresponding
-- support_bundle row when FM rendezvous successfully creates a bundle. This
-- serves as a guard against resurrection: if the bundle is deleted after its
-- initial creation, but an executing sitrep still contains an
-- fm_support_bundle_request for the same bundle, this marker prevents
-- `SitrepGuardedInsert` from re-creating the bundle.
--
-- Note that this means creation is attempted exactly once per requested
-- bundle id: once the marker exists, fault management treats the request as
-- satisfied and will not create the bundle again, even if bundle collection
-- subsequently fails, the bundle expires, or a user deletes it. Collecting
-- another bundle requires a new request with a new bundle id.
--
-- A marker can be GC'ed in FM rendezvous when:
--   * its support_bundle_id is not present in any fm_support_bundle_request in
--     the executing sitrep,
--   * its created_at_generation is less than that of the
--     support_bundle_generation on the sitrep being executed.
-- Taken together, these two conditions ensure that no sitrep will ever attempt
-- to resurrect a deleted bundle, meaning the marker is no longer needed.
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_support_bundle_created (
    support_bundle_id UUID PRIMARY KEY,
    created_at_generation INT8 NOT NULL
);

/*
 * List of datasets available to be sliced up and passed to VMMs for encrypted
 * instance local storage.
 *
 * This is a Reconfigurator rendezvous table: it reflects resources that
 * Reconfigurator has ensured exist. It is always possible that a resource
 * chosen from this table could be deleted after it's selected, but any
 * non-deleted row in this table is guaranteed to have been created.
 */
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_local_storage_dataset (
    /* ID of dataset */
    id UUID PRIMARY KEY,

    /* Time this dataset was added to the table */
    time_created TIMESTAMPTZ NOT NULL,

    /*
     * If not NULL, indicates this dataset has been expunged in a blueprint.
     * Multiple Nexus instances operate concurrently, and it's possible any
     * given Nexus is operating on an old blueprint. We need to avoid a Nexus
     * operating on an old blueprint from inserting a dataset that has already
     * been expunged and removed from this table by a later blueprint, so
     * instead of hard deleting, we tombstone rows via this column.
     *
     * Hard deletion of tombstoned datasets will require some care with respect
     * to the problem above. For now we keep tombstoned datasets around forever.
     */
    time_tombstoned TIMESTAMPTZ,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was created.
     *
     * In practice, this will often be the same blueprint ID in which this
     * dataset was added, but it's not guaranteed to be (it could be any
     * descendent blueprint in which this dataset is still in service).
     */
    blueprint_id_when_created UUID NOT NULL,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was tombstoned.
     *
     * In practice, this will often be the same blueprint ID in which this
     * dataset was expunged, but it's not guaranteed to be (it could be any
     * descendent blueprint in which this dataset is expunged and not yet
     * pruned).
     */
    blueprint_id_when_tombstoned UUID,

    /* ID of the zpool on which this dataset is placed */
    pool_id UUID NOT NULL,

    /*
     * An upper bound on the amount of space that might be in-use
     *
     * This field is owned by Nexus. When a new row is inserted during the
     * Reconfigurator rendezvous process, this field is set to 0. Reconfigurator
     * otherwise ignores this field. It's updated by Nexus as vmm allocations
     * and deletions are performed using this dataset.
     */
    size_used INT NOT NULL,

    /* Do not consider this dataset during local storage allocation */
    no_provision BOOL NOT NULL,

    /*
     * Either both `*_tombstoned` columns should be set (if this row has been
     * tombstoned) or neither should (if it has not).
     */
    CONSTRAINT tombstoned_consistency CHECK (
        (time_tombstoned IS NULL
            AND blueprint_id_when_tombstoned IS NULL)
        OR
        (time_tombstoned IS NOT NULL
            AND blueprint_id_when_tombstoned IS NOT NULL)
    )
);

/* Create an index on the size usage for any local storage dataset */
CREATE INDEX IF NOT EXISTS lookup_local_storage_dataset_by_size_used ON
    omicron.public.rendezvous_local_storage_dataset (size_used)
  WHERE time_tombstoned IS NULL;

/* Create an index on the zpool id */
CREATE INDEX IF NOT EXISTS lookup_local_storage_dataset_by_zpool ON
    omicron.public.rendezvous_local_storage_dataset (pool_id, id)
  WHERE time_tombstoned IS NULL;

/*
 * List of datasets available to be sliced up and passed to VMMs for
 * unencrypted instance local storage.
 *
 * This is a Reconfigurator rendezvous table: it reflects resources that
 * Reconfigurator has ensured exist. It is always possible that a resource
 * chosen from this table could be deleted after it's selected, but any
 * non-deleted row in this table is guaranteed to have been created.
 */
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_local_storage_unencrypted_dataset (
    /* ID of dataset */
    id UUID PRIMARY KEY,

    /* Time this dataset was added to the table */
    time_created TIMESTAMPTZ NOT NULL,

    /*
     * If not NULL, indicates this dataset has been expunged in a blueprint.
     * Multiple Nexus instances operate concurrently, and it's possible any
     * given Nexus is operating on an old blueprint. We need to avoid a Nexus
     * operating on an old blueprint from inserting a dataset that has already
     * been expunged and removed from this table by a later blueprint, so
     * instead of hard deleting, we tombstone rows via this column.
     *
     * Hard deletion of tombstoned datasets will require some care with respect
     * to the problem above. For now we keep tombstoned datasets around forever.
     */
    time_tombstoned TIMESTAMPTZ,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was created.
     *
     * In practice, this will often be the same blueprint ID in which this
     * dataset was added, but it's not guaranteed to be (it could be any
     * descendent blueprint in which this dataset is still in service).
     */
    blueprint_id_when_created UUID NOT NULL,

    /*
     * ID of the target blueprint the Reconfigurator reconciliation RPW was
     * acting on when this row was tombstoned.
     *
     * In practice, this will often be the same blueprint ID in which this
     * dataset was expunged, but it's not guaranteed to be (it could be any
     * descendent blueprint in which this dataset is expunged and not yet
     * pruned).
     */
    blueprint_id_when_tombstoned UUID,

    /* ID of the zpool on which this dataset is placed */
    pool_id UUID NOT NULL,

    /*
     * An upper bound on the amount of space that might be in-use
     *
     * This field is owned by Nexus. When a new row is inserted during the
     * Reconfigurator rendezvous process, this field is set to 0. Reconfigurator
     * otherwise ignores this field. It's updated by Nexus as vmm allocations
     * and deletions are performed using this dataset.
     */
    size_used INT NOT NULL,

    /* Do not consider this dataset during local storage allocation */
    no_provision BOOL NOT NULL,

    /*
     * Either both `*_tombstoned` columns should be set (if this row has been
     * tombstoned) or neither should (if it has not).
     */
    CONSTRAINT tombstoned_consistency CHECK (
        (time_tombstoned IS NULL
            AND blueprint_id_when_tombstoned IS NULL)
        OR
        (time_tombstoned IS NOT NULL
            AND blueprint_id_when_tombstoned IS NOT NULL)
    )
);

/* Create an index on the size usage for any local storage dataset */
CREATE INDEX IF NOT EXISTS lookup_local_storage_unencrypted_dataset_by_size_used ON
    omicron.public.rendezvous_local_storage_unencrypted_dataset (size_used)
  WHERE time_tombstoned IS NULL;

/* Create an index on the zpool id */
CREATE INDEX IF NOT EXISTS lookup_local_storage_unencrypted_dataset_by_zpool ON
    omicron.public.rendezvous_local_storage_unencrypted_dataset (pool_id, id)
  WHERE time_tombstoned IS NULL;

-- Metadata for the schema itself.
--
-- This table may be read by Nexuses with different notions of "what the schema should be".
-- Unlike other tables in the database, caution should be taken when upgrading this schema.
CREATE TABLE IF NOT EXISTS omicron.public.db_metadata (
    -- There should only be one row of this table for the whole DB.
    -- It's a little goofy, but filter on "singleton = true" before querying
    -- or applying updates, and you'll access the singleton row.
    --
    -- We also add a constraint on this table to ensure it's not possible to
    -- access the version of this table with "singleton = false".
    singleton BOOL NOT NULL PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    -- Semver representation of the DB version
    version STRING(64) NOT NULL,

    -- (Optional) Semver representation of the DB version to which we're upgrading
    target_version STRING(64),

    CHECK (singleton = true)
);

CREATE TYPE IF NOT EXISTS omicron.public.db_metadata_nexus_state AS ENUM (
    -- This Nexus is allowed to access this database
    'active',

    -- This Nexus is not yet allowed to access the database
    'not_yet',

    -- This Nexus has committed to no longer accessing this database
    'quiesced'
);

-- Nexuses which may be attempting to access the database, and a state
-- which identifies if they should be allowed to do so.
--
-- This table is used during upgrade implement handoff between old and new
-- Nexus zones. It is read by all Nexuses during initialization to identify
-- if they should have access to the database.
CREATE TABLE IF NOT EXISTS omicron.public.db_metadata_nexus (
    nexus_id UUID NOT NULL PRIMARY KEY,
    last_drained_blueprint_id UUID,
    state omicron.public.db_metadata_nexus_state NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_db_metadata_nexus_by_state on omicron.public.db_metadata_nexus (
    state,
    nexus_id
);

CREATE TABLE IF NOT EXISTS omicron.public.scim_client_bearer_token (
    /* Identity metadata */
    id UUID PRIMARY KEY,

    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,
    time_expires TIMESTAMPTZ,

    silo_id UUID NOT NULL,

    bearer_token TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS
    lookup_scim_client_by_silo_id
ON
    omicron.public.scim_client_bearer_token (silo_id, id)
WHERE
    time_deleted IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS
    bearer_token_unique_for_scim_client
ON
    omicron.public.scim_client_bearer_token (bearer_token)
WHERE
    time_deleted IS NULL;

-- RFD 488: Multicast

/* Create versioning sequence for multicast group changes */
CREATE SEQUENCE IF NOT EXISTS omicron.public.multicast_group_version START 1 INCREMENT 1;

-- Multicast group state for RPW
CREATE TYPE IF NOT EXISTS omicron.public.multicast_group_state AS ENUM (
    'creating',
    'active',
    'deleting'
);

-- Multicast group member state for RPW pattern
CREATE TYPE IF NOT EXISTS omicron.public.multicast_group_member_state AS ENUM (
    'joining',
    'joined',
    'left'
);

-- Kind of parent referenced by a multicast group member's parent_id
CREATE TYPE IF NOT EXISTS omicron.public.multicast_group_member_parent_kind AS ENUM (
    /* A guest instance. */
    'instance',
    /* A probe (network connectivity diagnostic). */
    'probe'
);

/*
 * External multicast groups (customer-facing, allocated from IP pools)
 * Following the bifurcated design from RFD 488
 */
CREATE TABLE IF NOT EXISTS omicron.public.multicast_group (
    /* Identity metadata (following Resource pattern) */
    id UUID PRIMARY KEY,
    name STRING(63) NOT NULL,
    description STRING(512) NOT NULL,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* VNI for multicast group (derived or random) */
    vni INT4 NOT NULL,

    /* IP allocation from pools */
    ip_pool_id UUID NOT NULL,
    ip_pool_range_id UUID NOT NULL,
    multicast_ip INET NOT NULL,

    /* Associated underlay group for NAT */
    /* We fill this as part of the RPW */
    underlay_group_id UUID,

    /* DPD tag to couple external/underlay state for this group */
    tag STRING(80),

    /* Sync versioning */
    version_added INT8 NOT NULL DEFAULT nextval('omicron.public.multicast_group_version'),
    version_removed INT8,

    /* Salt for underlay IP collision avoidance (XORed into mapping) */
    underlay_salt INT2,

    /* Current state of the multicast group (for RPW) */
    /* Note: Recreated by migration, must be at end for schema compatibility */
    state omicron.public.multicast_group_state NOT NULL DEFAULT 'creating',

    /* Constraints */
    -- External groups: IPv4 multicast or non-admin-local IPv6
    -- ff04::/16 (admin-local) is reserved for underlay multicast groups
    CONSTRAINT external_multicast_ip_valid CHECK (
        (family(multicast_ip) = 4 AND multicast_ip << '224.0.0.0/4') OR
        (family(multicast_ip) = 6 AND multicast_ip << 'ff00::/8' AND
         NOT multicast_ip << 'ff04::/16')
    ),

    -- Reserved range validation for IPv4 (only link-local is blocked)
    CONSTRAINT external_ipv4_not_reserved CHECK (
        family(multicast_ip) != 4 OR NOT multicast_ip << '224.0.0.0/24'
    ),

    -- Reserved range validation for IPv6
    CONSTRAINT external_ipv6_not_reserved CHECK (
        family(multicast_ip) != 6 OR (
            family(multicast_ip) = 6 AND
            NOT multicast_ip << 'ff00::/16' AND         -- Reserved scope
            NOT multicast_ip << 'ff01::/16' AND         -- Interface-local scope
            NOT multicast_ip << 'ff02::/16'             -- Link-local scope
        )
    )

);

/*
 * Underlay multicast groups (admin-local IPv6 for VPC internal forwarding)
 */
CREATE TABLE IF NOT EXISTS omicron.public.underlay_multicast_group (
    /* Identity */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* Admin-local IPv6 multicast address (NAT target) */
    multicast_ip INET NOT NULL,

    /* DPD tag to couple external/underlay state for this group */
    tag STRING(80),

    /* Sync versioning */
    version_added INT8 NOT NULL DEFAULT nextval('omicron.public.multicast_group_version'),
    version_removed INT8,

    /* Constraints */
    -- Underlay groups: admin-local scoped IPv6 only (ff04::/16)
    CONSTRAINT underlay_ipv6_admin_scoped CHECK (
        family(multicast_ip) = 6 AND multicast_ip << 'ff04::/16'
    )
);

/*
 * Multicast group membership (external groups)
 */
CREATE TABLE IF NOT EXISTS omicron.public.multicast_group_member (
    /* Identity */
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    /* External group for customer/external membership */
    external_group_id UUID NOT NULL,

    /* Parent instance or service (following external_ip pattern) */
    parent_id UUID NOT NULL,

    /* Sled hosting the parent instance (NULL when stopped) */
    sled_id UUID,

    /* RPW state for reliable operations */
    state omicron.public.multicast_group_member_state NOT NULL,

    /* Sync versioning */
    version_added INT8 NOT NULL DEFAULT nextval('omicron.public.multicast_group_version'),
    version_removed INT8,

    /* Denormalized multicast IP from the group (for API convenience) */
    /* Note: Column added via migration, must be at end for schema compatibility */
    multicast_ip INET NOT NULL,

    /* Source IPs for this member's multicast subscription */
    /* Each member can subscribe to different sources */
    /* Empty array means any source is allowed (ASM) */
    /* Non-empty array enables source filtering (IGMPv3/MLDv2) */
    /* The group's source_ips in API views is the union of all active members */
    source_ips INET[] NOT NULL DEFAULT ARRAY[]::INET[],

    /* Discriminator for parent_id (instance or probe) */
    parent_kind omicron.public.multicast_group_member_parent_kind NOT NULL
);

/* External Multicast Group Indexes */

-- Version tracking for Omicron internal change detection
-- Supports: SELECT ... WHERE version_added >= ? ORDER BY version_added
CREATE UNIQUE INDEX IF NOT EXISTS multicast_group_version_added ON omicron.public.multicast_group (
    version_added
) STORING (
    name,
    multicast_ip,
    time_created,
    time_deleted
);

-- Version tracking for Omicron internal change detection
-- Supports: SELECT ... WHERE version_removed >= ? ORDER BY version_removed
CREATE UNIQUE INDEX IF NOT EXISTS multicast_group_version_removed ON omicron.public.multicast_group (
    version_removed
) STORING (
    name,
    multicast_ip,
    time_created,
    time_deleted
);

-- IP address uniqueness and conflict detection
-- Supports: SELECT ... WHERE multicast_ip = ? AND time_deleted IS NULL
CREATE UNIQUE INDEX IF NOT EXISTS lookup_external_multicast_by_ip ON omicron.public.multicast_group (
    multicast_ip
) WHERE time_deleted IS NULL;

-- Pool management and allocation queries
-- Supports: SELECT ... WHERE ip_pool_id = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS external_multicast_by_pool ON omicron.public.multicast_group (
    ip_pool_id,
    ip_pool_range_id,
    multicast_ip
) WHERE time_deleted IS NULL;

-- Underlay NAT group association
-- Supports: SELECT ... WHERE underlay_group_id = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS external_multicast_by_underlay ON omicron.public.multicast_group (
    underlay_group_id
) WHERE time_deleted IS NULL AND underlay_group_id IS NOT NULL;

-- Fleet-wide unique name constraint (groups are fleet-scoped like IP pools)
-- Supports: SELECT ... WHERE name = ? AND time_deleted IS NULL
CREATE UNIQUE INDEX IF NOT EXISTS lookup_multicast_group_by_name ON omicron.public.multicast_group (
    name
) WHERE time_deleted IS NULL;

-- RPW cleanup of soft-deleted groups
-- Supports: SELECT ... WHERE state = 'deleting' (includes rows with time_deleted set)
-- Without WHERE clause to allow queries on Deleting state regardless of time_deleted
CREATE INDEX IF NOT EXISTS multicast_group_cleanup ON omicron.public.multicast_group (
    state,
    id
);

-- RPW queries for active groups (Creating, Active states)
-- Supports: SELECT ... WHERE state = ? AND time_deleted IS NULL ORDER BY id
-- Optimizes the common case of querying non-deleted groups by state with pagination
CREATE INDEX IF NOT EXISTS multicast_group_active ON omicron.public.multicast_group (
    state,
    id
) WHERE time_deleted IS NULL;

/* Underlay Multicast Group Indexes */

-- Version tracking for Omicron internal change detection
-- Supports: SELECT ... WHERE version_added >= ? ORDER BY version_added
CREATE UNIQUE INDEX IF NOT EXISTS underlay_multicast_group_version_added ON omicron.public.underlay_multicast_group (
    version_added
) STORING (
    multicast_ip,
    time_created,
    time_deleted
);

-- Version tracking for Omicron internal change detection
-- Supports: SELECT ... WHERE version_removed >= ? ORDER BY version_removed
CREATE UNIQUE INDEX IF NOT EXISTS underlay_multicast_group_version_removed ON omicron.public.underlay_multicast_group (
    version_removed
) STORING (
    multicast_ip,
    time_created,
    time_deleted
);

-- Admin-local IPv6 address uniqueness
-- Supports: SELECT ... WHERE multicast_ip = ? AND time_deleted IS NULL
CREATE UNIQUE INDEX IF NOT EXISTS lookup_underlay_multicast_by_ip ON omicron.public.underlay_multicast_group (
    multicast_ip
) WHERE time_deleted IS NULL;

-- Lifecycle management via group tags
-- Supports: SELECT ... WHERE tag = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS underlay_multicast_by_tag ON omicron.public.underlay_multicast_group (
    tag
) WHERE time_deleted IS NULL AND tag IS NOT NULL;

/* Multicast Group Member Indexes */

-- Version tracking for Omicron internal change detection
-- Supports: SELECT ... WHERE version_added >= ? ORDER BY version_added
CREATE UNIQUE INDEX IF NOT EXISTS multicast_member_version_added ON omicron.public.multicast_group_member (
    version_added
) STORING (
    external_group_id,
    parent_id,
    time_created,
    time_deleted
);

-- Version tracking for Omicron internal change detection
-- Supports: SELECT ... WHERE version_removed >= ? ORDER BY version_removed
CREATE UNIQUE INDEX IF NOT EXISTS multicast_member_version_removed ON omicron.public.multicast_group_member (
    version_removed
) STORING (
    external_group_id,
    parent_id,
    time_created,
    time_deleted
);

-- Group membership listing and pagination
-- Supports: SELECT ... WHERE external_group_id = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS multicast_member_by_external_group ON omicron.public.multicast_group_member (
    external_group_id
) WHERE time_deleted IS NULL;

-- Instance membership queries (all groups for an instance)
-- Supports: SELECT ... WHERE parent_id = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS multicast_member_by_parent ON omicron.public.multicast_group_member (
    parent_id
) WHERE time_deleted IS NULL;

-- RPW reconciler sled-based switch port resolution
-- Supports: SELECT ... WHERE sled_id = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS multicast_member_by_sled ON omicron.public.multicast_group_member (
    sled_id
) WHERE time_deleted IS NULL;

-- Instance-focused composite queries with group filtering
-- Supports: SELECT ... WHERE parent_id = ? AND external_group_id = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS multicast_member_by_parent_and_group ON omicron.public.multicast_group_member (
    parent_id,
    external_group_id
) WHERE time_deleted IS NULL;

-- Parent UUIDs are expected to be unique across resource kinds.
-- Only one non-deleted membership is allowed per group and parent UUID.
-- Supports: SELECT ... WHERE external_group_id = ? AND parent_id = ? AND time_deleted IS NULL
CREATE UNIQUE INDEX IF NOT EXISTS multicast_member_unique_parent_per_group ON omicron.public.multicast_group_member (
    external_group_id,
    parent_id
) WHERE time_deleted IS NULL;

-- RPW reconciler state processing by group
-- Supports: SELECT ... WHERE external_group_id = ? AND state = ? AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS multicast_member_group_state ON omicron.public.multicast_group_member (
    external_group_id,
    state
) WHERE time_deleted IS NULL;

-- RPW cleanup of soft-deleted members
-- Supports: DELETE FROM multicast_group_member WHERE state = 'Left' AND time_deleted IS NOT NULL
CREATE INDEX IF NOT EXISTS multicast_member_cleanup ON omicron.public.multicast_group_member (
    state
) WHERE time_deleted IS NOT NULL;

-- Saga unwinding hard deletion by group
-- Supports: DELETE FROM multicast_group_member WHERE external_group_id = ?
CREATE INDEX IF NOT EXISTS multicast_member_hard_delete_by_group ON omicron.public.multicast_group_member (
    external_group_id
);

-- Pagination optimization for group member listing
-- Supports: SELECT ... WHERE external_group_id = ? ORDER BY id LIMIT ? OFFSET ?
CREATE INDEX IF NOT EXISTS multicast_member_group_id_order ON omicron.public.multicast_group_member (
    external_group_id,
    id
) WHERE time_deleted IS NULL;

-- Pagination optimization for instance member listing
-- Supports: SELECT ... WHERE parent_id = ? ORDER BY id LIMIT ? OFFSET ?
CREATE INDEX IF NOT EXISTS multicast_member_parent_id_order ON omicron.public.multicast_group_member (
    parent_id,
    id
) WHERE time_deleted IS NULL;

-- Instance lifecycle state transitions optimization
-- Supports: UPDATE ... WHERE parent_id = ? AND state IN (?, ?) AND time_deleted IS NULL
CREATE INDEX IF NOT EXISTS multicast_member_parent_state ON omicron.public.multicast_group_member (
    parent_id,
    state
) WHERE time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.disk_type_local_storage (
    disk_id UUID PRIMARY KEY,

    required_dataset_overhead INT8 NOT NULL,

    local_storage_dataset_allocation_id UUID,

    local_storage_unencrypted_dataset_allocation_id UUID
);

CREATE TABLE IF NOT EXISTS omicron.public.local_storage_dataset_allocation (
    id UUID PRIMARY KEY,

    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    local_storage_dataset_id UUID NOT NULL,
    pool_id UUID NOT NULL,
    sled_id UUID NOT NULL,

    dataset_size INT8 NOT NULL
);

CREATE INDEX IF NOT EXISTS
  lookup_local_storage_dataset_allocation_by_dataset
ON
  omicron.public.local_storage_dataset_allocation (local_storage_dataset_id)
WHERE
  time_deleted IS NULL;

CREATE TABLE IF NOT EXISTS omicron.public.local_storage_unencrypted_dataset_allocation (
    id UUID PRIMARY KEY,

    time_created TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    local_storage_unencrypted_dataset_id UUID NOT NULL,
    pool_id UUID NOT NULL,
    sled_id UUID NOT NULL,

    dataset_size INT8 NOT NULL
);

CREATE INDEX IF NOT EXISTS
  lookup_local_storage_unencrypted_dataset_allocation_by_dataset
ON
  omicron.public.local_storage_unencrypted_dataset_allocation (local_storage_unencrypted_dataset_id)
WHERE
  time_deleted IS NULL;

-- The state of a given trust quorum configuration
CREATE TYPE IF NOT EXISTS omicron.public.trust_quorum_configuration_state AS ENUM (
    -- Nexus is waiting for prepare acknowledgments by polling the coordinator
    -- In this case, a normal trust quorum reconfiguration is being prepared
    'preparing',
    -- Nexus is waiting for prepare acknowledgments by polling the coordinator
    -- In this case, an LRTQ upgrade is being prepared.
    'preparing-lrtq-upgrade',
    -- The configuration has committed to the dataabase, and nexus may still be
    -- trying to inform nodes about the commit.
    'committing',
    -- All nodes in the trust quorum have committed the configuration and nexus
    -- has no more work to do.
    'committed',
    -- Only some nodes have acknowledged commitment, but a new configuration
    -- was inserted.
    --
    -- We set this value so that we can tell that nexus is done trying to commit
    -- that old configuration.
    'committed-partially',
    -- The configuration has aborted and will not commit. The epoch can be
    -- skipped.
    'aborted'
);

-- See `TrustQuorumAbortKind` in nexus-types.
CREATE TYPE IF NOT EXISTS omicron.public.trust_quorum_abort_kind AS ENUM (
    -- Legacy kind for rows before we started recording the kind.
    'prehistoric',
    'operator',
    'coordinator_not_in_service'
);

-- Information for tracking trust quorum memberships over time
CREATE TABLE IF NOT EXISTS omicron.public.trust_quorum_configuration (
    -- Foreign key into the rack table
    rack_id UUID NOT NULL,

    -- Monotonically increasing version per rack_id
    epoch INT8 NOT NULL,

    -- The last committed epoch that this configuration was validated against
    --
    -- Optional because initial configs don't have a last committed epoch
    last_committed_epoch INT8,

    -- The current state of this configuration
    state omicron.public.trust_quorum_configuration_state NOT NULL,

    -- The number of shares needed to compute the rack secret
    --
    -- In some documentation we call this the `K` parameter.
    threshold INT2 NOT NULL CHECK (threshold > 0),

    -- The number of additional nodes beyond threshold to commit
    --
    -- This represents the number of prepared nodes that can be offline after
    -- a commit at Nexus and still allow the secret to be reconstructed during
    -- rack unlock. If this number is equivalent to the total membership (`N`)
    -- minus `threshold` nodes, then all nodes in the membership set for this
    -- epoch must ack a prepare for a commit to occur. By varying this value we
    -- allow commit to occur even if some nodes haven't prepared, thus providing
    -- fault tolerance during the prepare phase and also during unlock.
    --
    -- In some documentation we call this the `Z` parameter.
    commit_crash_tolerance INT2 NOT NULL CHECK (commit_crash_tolerance >= 0),

    -- Which member is coordinating the prepare phase of the protocol this epoch
    -- Foreign key into the `hw_baseboard_id` table
    coordinator UUID NOT NULL,

    -- Encrypted rack secrets for prior committed epochs
    --
    -- These are only filled in during a reconfiguration and retrieved
    -- during the prepare phase of the protocol by Nexus from the coordinator.
    --
    -- Salt is a hex-encoded string
    -- TODO: Add a check constraint that both are null or not null
    encrypted_rack_secrets_salt STRING(64),
    encrypted_rack_secrets BYTES,

    -- metadata for debugging only
    time_created TIMESTAMPTZ NOT NULL,
    time_committing TIMESTAMPTZ,
    time_committed TIMESTAMPTZ,
    time_aborted TIMESTAMPTZ,
    abort_reason TEXT,

    -- For an aborted configuration, who or what aborted it.
    abort_kind omicron.public.trust_quorum_abort_kind,

    CONSTRAINT encrypted_rack_secrets_both_or_neither_null CHECK (
        (encrypted_rack_secrets_salt IS NULL
            AND encrypted_rack_secrets IS NULL)
        OR
        (encrypted_rack_secrets_salt IS NOT NULL
            AND encrypted_rack_secrets IS NOT NULL)
    ),

    CONSTRAINT time_committing_and_time_committed CHECK (
       (time_committing IS NULL AND time_committed IS NULL)
       OR
       (time_committing IS NOT NULL AND time_committed IS NULL)
       OR
       (time_committing IS NOT NULL AND time_committed IS NOT NULL)
    ),

    CONSTRAINT time_committing_or_abort_mutually_exlusive CHECK (
       (time_committing IS NULL AND time_aborted IS NULL)
       OR
       (time_committing IS NOT NULL AND time_aborted IS NULL)
       OR
       (time_committing IS NULL AND time_aborted is NOT NULL)
    ),

    CONSTRAINT abort CHECK (
       (time_aborted IS NULL AND abort_reason IS NULL AND state != 'aborted')
       OR
       (time_aborted IS NOT NULL AND abort_reason IS NOT NULL AND state = 'aborted')
    ),

    CONSTRAINT abort_kind_iff_aborted CHECK (
        (state = 'aborted') = (abort_kind IS NOT NULL)
    ),

    -- Each rack has its own trust quorum
    PRIMARY KEY (rack_id, epoch DESC)
);

-- A partial index to retrieve all "active" trust quorum configurations.
--
-- These are configurations that are either still preparing or committing and
-- therefore require work from Nexus.
CREATE UNIQUE INDEX IF NOT EXISTS trust_quorum_active_configurations
    on omicron.public.trust_quorum_configuration(rack_id, epoch DESC)
    WHERE state = 'preparing'
        OR state = 'preparing-lrtq-upgrade'
        OR state = 'committing';

-- Whether a node has prepared or committed yet
CREATE TYPE IF NOT EXISTS omicron.public.trust_quorum_member_state AS ENUM (
    -- The node has not acknowledged either a `Prepare` or `Commit` message
    'unacked',
    -- The node has acknoweledged a `Prepare` message
    'prepared',
    -- The node has acknowledged a `Commit` or `PrepareAndCommit` message
    -- `committed` implies `prepared`
    'committed'
);

-- Total group membership in trust quorum for a given epoch
CREATE TABLE IF NOT EXISTS omicron.public.trust_quorum_member (
    -- Foreign key into the rack table
    -- Foreign key into the `trust_quorum_configuration` table along with `epoch`
    rack_id UUID NOT NULL,

    -- Foreign key into the `trust_quorum_configuration` table along with `rack_id`
    epoch INT8 NOT NULL,

    -- Foreign key into the `hw_baseboard_id` table
    hw_baseboard_id UUID NOT NULL,

    -- Whether a node has acknowledged a prepare or commit yet
    state omicron.public.trust_quorum_member_state NOT NULL,

    -- The sha3-256 hash of the key share for this node. This is only filled in
    -- after Nexus has retrieved the configuration from the coordinator during
    -- the prepare phase of the protocol.
    --
    -- Hex formatted string
    share_digest STRING(64),

    -- For debugging only
    time_prepared TIMESTAMPTZ,
    time_committed TIMESTAMPTZ,

    CONSTRAINT time_committed_and_committed CHECK (
        (time_committed IS NULL AND state != 'committed')
        OR
        (time_committed IS NOT NULL AND state = 'committed')
    ),

    PRIMARY KEY (rack_id, epoch DESC, hw_baseboard_id)
);


-- Overrides to the fault management system's global configuration.
--
-- If no overrides are set, this table is empty and the system uses the default
-- configuration. Otherwise, the row in this table with the highest `version` is
-- selected and used as the active configuration.
--
-- All values that represent config settings (i.e. every column except for
-- `version` and `comment`) are nullable. If they are NULL, the system will use
-- the default value defined in the current software version for that setting.
CREATE TABLE IF NOT EXISTS omicron.public.fm_config (
    -- The version number of the configuration.
    --
    -- Configuration changes are made by inserting a new row with a higher
    -- version number.
    version INT8 PRIMARY KEY,
    -- A comment describing why this override was created.
    comment TEXT NOT NULL,
    -- The time at which this config version was created.
    time_modified TIMESTAMPTZ NOT NULL,
    -- BREAK GLASS TO COMPLETELY DISABLE FAULT MANAGEMENT ANALYSIS
    analysis_enabled BOOL,
    -- The maximum number of sitreps to keep in the database.
    --
    -- If the number of records in the `omicron.public.fm_sitrep` table
    -- (including both sitreps in the history and orphaned sitreps that have
    -- yet to be garbage-collected) exceeds this limit, the FM analysis
    -- background task will not produce a new sitrep until old ones are
    -- deleted.
    sitrep_limit INT8,
    -- The number of entries in the `omicron.public.fm_sitrep_history` table at
    -- which the `fm_sitrep_history_pruner` background task will begin deleting
    -- the oldest sitreps from the history.
    --
    -- This must be less than `sitrep_limit`, and must be at least 2.
    history_pruning_threshold INT8,
    -- The number of days before a silo's external TLS certificate expires at
    -- which the certificate diagnosis engine opens a case and requests an
    -- alert, if no later-expiring certificate is installed for the silo.
    --
    -- This must be at least 1 and at most 3650.
    certificate_expiry_warning_days INT8,

    CONSTRAINT versions_are_positive CHECK (version > 0),

    -- Comments are mandatory when overriding the default config, so we enforce
    -- that this is both non-NULL and not the empty string. We can't force the
    -- operator to write a *good* comment, but at least we can force you to type
    -- SOMETHING if you really don't want to say anything... :)
    CONSTRAINT comment_required CHECK (comment != '' AND comment != ' '),

    CONSTRAINT sitrep_limit_validity CHECK (
        sitrep_limit IS NULL OR (
            sitrep_limit >= 5 AND
            sitrep_limit <= 5000
        )
    ),
    CONSTRAINT history_pruning_threshold_validity CHECK (
        history_pruning_threshold IS NULL OR (
            history_pruning_threshold <= 5000 AND
            history_pruning_threshold >= 2
        )
    ),
    CONSTRAINT history_limit_is_less_than_sirep_limit CHECK (
        (history_pruning_threshold IS NULL OR sitrep_limit IS NULL) OR
            history_pruning_threshold < sitrep_limit
    ),
    CONSTRAINT certificate_expiry_warning_days_validity CHECK (
        certificate_expiry_warning_days IS NULL OR (
            certificate_expiry_warning_days >= 1 AND
            certificate_expiry_warning_days <= 3650
        )
    )
);

-- A problem detected by the fault management subsystem (see RFD 699).
--
-- This table contains relatively little data, because most of the data
-- associated with a problem exists at a given revision. In order to allow
-- exporting the historical revisions of a problem, we store all revisions of
-- the problem since it was created. Therefore, this table basically just stores
-- the unique ID of the problem and the latest revision number, and can be
-- JOINed with `problem_revision` and other tables to fetch the latest revision.
--
-- Everything which may be changed across revisions lives instead in the
-- `problem_revision` table and its friends.
CREATE TABLE IF NOT EXISTS omicron.public.problem (
    id UUID PRIMARY KEY,

    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    time_deleted TIMESTAMPTZ,

    -- The latest revision number of this problem. This can be used to
    -- select the current revision from the `problem_revision` table.
    current_revision INT8 NOT NULL,

    -- A problem is allowed to exist at its zeroth revision if and only if it
    -- is in the process of being created. Such problems are not returned when
    -- listing problems.
    CONSTRAINT revision_is_non_negative CHECK (current_revision >= 0)
);

CREATE INDEX IF NOT EXISTS
    lookup_problem_by_time_created
ON
    omicron.public.problem (time_created)
WHERE
    time_deleted IS NULL;

-- A revision of a problem (see RFD 699). This table allows us to store the
-- revision history of a given problem, along with the current revision.
-- Querying the current version is done by looking up the problem from the
-- `problem` table and then selecting the entry from *this* table as of the
-- `current_revision` revision.
CREATE TABLE IF NOT EXISTS omicron.public.problem_revision (
    problem_id UUID NOT NULL,
    -- The revision number of this revision.
    --
    -- This is referenced by the `current_revision` field in the
    -- `problem` table.
    revision INT8 NOT NULL,

    -- The time at which *this revision* was created. This is **not** the time
    -- the problem itself was created, and will correspond to the `time_modified`
    -- at which this revision was made current.
    --
    -- This column is used primarily when exporting the complete revision
    -- history of a problem.
    time_created TIMESTAMPTZ NOT NULL,

    -- If this is NULL, the problem is in the "active" state, and if it is
    -- non-NULL, the problem is in the "resolved" state.
    time_resolved TIMESTAMPTZ,

    -- The problem's problem code as of this revision.
    --
    -- This determines the problem class, as well as the problem's
    -- documentation.
    code INT8 NOT NULL,

    -- A human-readable summary (one sentence) describing this problem at this
    -- revision.
    summary STRING NOT NULL,

    -- A human-readable description (one or more paragraphs) describing the
    -- problem at this revision.
    description STRING NOT NULL,

    -- A human-readable description (one or more paragraphs) of any operator
    -- actions required to address this problem.
    action_required STRING NOT NULL,

    -- A human-readable string describing why the system believes this problem
    -- no longer exists.
    --
    -- This is non-NULL if, and only if, `time_resolved` is non-NULL.
    resolution STRING,

    CONSTRAINT revision_is_non_zero CHECK (revision > 0),
    CONSTRAINT problem_code_is_non_negative CHECK (code >= 0),

    -- A resolved problem must have a resolution, while an un-resolved problem
    -- must not have one.
    CONSTRAINT resolution_iff_resolved CHECK (
        (time_resolved IS NOT NULL AND resolution IS NOT NULL) OR
        (time_resolved IS NULL AND resolution IS NULL)
    ),

    PRIMARY KEY (problem_id, revision)
);

-- Alerts attached to a problem (see RFD 699).
--
-- This table is used to list the set of alerts attached to a problem as of a
-- particular revision of that problem. Alerts may be attached to multiple
-- problems, so a join table (rather than a foreign key on `alert`) is used to
-- express this relationship.
--
-- Records in this table are logically "owned" by the problem, and are removed
-- only when the problem itself is deleted. Because these records are not
-- removed while the problem still exists, the alerts attached to a problem at a
-- given revision number are any records where the attachment's revision number
-- is less than or equal to that revision number. Queries that list alerts for a
-- given problem should always include a `WHERE` clause that selects only rows
-- attached at the problem's current revision or earlier. This ensures that
-- external API callers do not encounter revisions that have not yet been fully
-- created.
--
-- These association records may exist before the alert record is created, and
-- may outlive it if it is deleted. Listing alerts for a problem selects records
-- from the alert table, so it will not return records that do not yet exist or
-- have been deleted.
--
-- Records in this table are created by FM rendezvous based on requests in the
-- sitrep (represented by the `omicron.public.fm_problem_alert` table).
CREATE TABLE IF NOT EXISTS omicron.public.problem_alert (
    -- The ID of the problem.
    problem_id UUID NOT NULL,
    -- The ID of the attached alert.
    alert_id UUID NOT NULL,
    -- The revision of the problem in which the alert was attached.
    revision INT8 NOT NULL,

    CONSTRAINT revision_is_non_zero CHECK (revision > 0),

    -- An alert may be attached to a given problem at most once, so the
    -- revision is not part of the primary key.
    PRIMARY KEY (problem_id, alert_id)
);

-- Support bundles attached to a problem (see RFD 699).
--
-- This table is used to list the set of support bundles attached to a problem
-- as of a particular revision of that problem. Support bundles may be attached
-- to multiple problems, so a join table (rather than a foreign key on
-- `support_bundle`) is used to express this relationship.
--
-- Records in this table are logically "owned" by the problem, and are removed
-- only when the problem itself is deleted. Because these records are not
-- removed while the problem still exists, the support bundles attached to a
-- problem at a given revision number are any records where the attachment's
-- revision number is less than or equal to that revision number. Queries that
-- list support bundles for a given problem should always include a `WHERE`
-- clause that selects only rows attached at the problem's current revision or
-- earlier. This ensures that external API callers do not encounter revisions
-- that have not yet been fully created.
--
-- These association records may exist before the support bundle record is
-- created, and may outlive it if it is deleted. Listing support bundles for a
-- problem selects records from the support bundle table, so it will not return
-- records that do not yet exist or have been deleted.
--
-- Records in this table are created by FM rendezvous based on requests in the
-- sitrep (represented by the `omicron.public.fm_problem_support_bundle` table).
CREATE TABLE IF NOT EXISTS omicron.public.problem_support_bundle (
    -- The ID of the problem.
    problem_id UUID NOT NULL,
    -- The ID of the attached support bundle.
    support_bundle_id UUID NOT NULL,
    -- The revision of the problem in which the support bundle was attached.
    revision INT8 NOT NULL,

    CONSTRAINT revision_is_non_zero CHECK (revision > 0),

    PRIMARY KEY (problem_id, support_bundle_id)
);

-- Causal relationships between cause and consequence problems (see RFD 699).
--
-- A causal link is part of a revision of its consequence, and is created
-- along with that revision's other records. It refers to an existing revision
-- of its cause, but is not part of that revision, so links may be added to a
-- cause (such as a resolved one) without creating a new revision of it. Links
-- may be created before the cause exists, and are only visible once both the
-- consequence's and the cause's referenced revisions have been published.
CREATE TABLE IF NOT EXISTS omicron.public.problem_causality (
    -- The ID of the causing problem (foreign key into `omicron.public.problem`)
    cause_id UUID NOT NULL,
    -- The revision of the causing problem that this link refers to. This
    -- revision may have been published long before the link was created.
    cause_revision INT8 NOT NULL,
    -- The ID of the caused problem (foreign key into `omicron.public.problem`)
    consequence_id UUID NOT NULL,
    -- The revision of the consequence problem at which this link was created.
    consequence_revision INT8 NOT NULL,
    -- A human-readable description of how the cause and consequence problems
    -- are related.
    reason TEXT NOT NULL,

    -- The revisions of both problems must be greater than zero.
    CONSTRAINT cause_revision_is_non_zero CHECK (cause_revision > 0),
    CONSTRAINT consequence_revision_is_non_zero CHECK (
        consequence_revision > 0
    ),
    CONSTRAINT reason_is_non_empty CHECK (reason <> ''),
    -- The cause and consequence IDs must reference different problems.
    CONSTRAINT problems_cant_cause_themselves CHECK (
        cause_id <> consequence_id
    ),

    PRIMARY KEY (cause_id, consequence_id)
);

-- Lists the causes of a consequence problem, ordered by cause ID.
CREATE INDEX IF NOT EXISTS lookup_problem_causes
    ON omicron.public.problem_causality (consequence_id, cause_id);

-- A request from a fault management diagnosis engine that an active problem be
-- created if it does not already exist.
--
-- This is the sitrep's internal representation of a problem. The
-- external-API-visible representation of the problem is an entry in the
-- `omicron.public.problem` table. An entry in this table indicates that the
-- sitrep wishes for a corresponding entry in the `omicron.public.problem` table
-- to exist for this problem. Sitrep rendezvous creates entries in
-- `omicron.public.problem` for all problems requested in the current sitrep.
--
-- Records in this table are inserted when a sitrep is created, and are deleted
-- when the sitrep corresponding to the record's `sitrep_id` is deleted.
--
-- Problems are carried forwards into subsequent sitreps until *both* of the
-- following conditions are met:
--
-- 1. The problem's latest revision has transitioned it to the `resolved` state
--    (i.e. the revision's `time_resolved` is non-null), and,
-- 2. All requested revisions of the problem have been created by rendezvous,
--    including any alert link records, support bundle records, or impact list
--    records in those revisions.
--
-- Once a problem has been resolved, diagnosis engines should no longer request
-- further revisions of that problem. However, resolved problems must still be
-- tracked by the sitrep until all records in the externally-visible tables have
-- been created.
CREATE TABLE IF NOT EXISTS omicron.public.fm_problem_request (
    -- UUID of the problem.
    id UUID NOT NULL,
    -- UUID of the current sitrep that this record is part of.
    sitrep_id UUID NOT NULL,
    -- UUID of the original sitrep in which the problem was first requested.
    requested_sitrep_id UUID NOT NULL,

    -- A human-readable comment explaining why the diagnosis engine created
    -- this problem. This is *not* part of the externally visible problem, and
    -- is only used for debugging the sitrep itself.
    comment TEXT NOT NULL,

    PRIMARY KEY (sitrep_id, id)
);

-- Marker written by `SitrepGuardedInsert` atomically with a corresponding
-- problem row when FM rendezvous successfully creates a problem requested by
-- the sitrep. This serves as a guard against resurrection: if the problem is
-- deleted after its initial creation, but an executing sitrep still contains an
-- fm_problem_request record for the same problem, this marker prevents
-- `SitrepGuardedInsert` from re-creating the problem.
--
-- A marker can be GC'ed in FM rendezvous when:
--   * its problem_id is not present in any fm_problem_request record in
--     the executing sitrep,
--   * its created_at_generation is less than that of the
--     problem_generation on the sitrep being executed.
-- Taken together, these two conditions ensure that no sitrep will ever attempt
-- to resurrect a deleted problem, meaning the marker is no longer needed.
CREATE TABLE IF NOT EXISTS omicron.public.rendezvous_problem_created (
    problem_id UUID PRIMARY KEY,
    created_at_generation INT8 NOT NULL
);

-- A request from a fault management diagnosis engine to create a revision of
-- an active problem if it does not already exist.
--
-- This table is part of the fault management sitrep, and is the sitrep's
-- internal representation of a revision of a problem. The
-- external-API-visible representation of the problem is an entry in the
-- `omicron.public.problem_revision` table. An entry in *this* table indicates
-- that the sitrep wishes for a corresponding entry in the
-- `omicron.public.problem_revision` table to exist for this revision. Sitrep
-- rendezvous creates entries in `omicron.public.problem_revision` for all
-- revision requests in the current sitrep.
--
-- Records in this table are inserted when a sitrep is created, and are deleted
-- when the sitrep corresponding to the record's `sitrep_id` is deleted.
--
-- Revision request records are carried forwards into subsequent sitreps until
-- the problem has transitioned to the `resolved` state (i.e., its current
-- revision has a non-NULL `time_resolved`), and the corresponding public
-- revision record has been created by sitrep rendezvous.
--
-- Diagnosis engines may not request revisions that un-resolve a resolved
-- problem. If the current revision of a problem has a non-NULL `time_resolved`,
-- the sitrep builder should not permit additional revision requests for that
-- problem.
CREATE TABLE IF NOT EXISTS omicron.public.fm_problem_revision_request (
    -- UUID of the problem.
    problem_id UUID NOT NULL,
    -- The revision number of this revision.
    --
    -- This is referenced by the `current_revision` field in the
    -- `problem` table.
    revision INT8 NOT NULL,

    -- UUID of the current sitrep that this record is part of.
    sitrep_id UUID NOT NULL,
    -- UUID of the original sitrep in which this revision of the problem was
    -- first requested.
    requested_sitrep_id UUID NOT NULL,

    -- If this is NULL, the problem is in the "active" state, and if it is
    -- non-NULL, the problem is in the "resolved" state.
    time_resolved TIMESTAMPTZ,

    -- The problem's problem code as of this revision.
    --
    -- This determines the problem class as well as the problem's
    -- documentation.
    code INT8 NOT NULL,

    -- A human-readable summary (one sentence) describing this problem at this
    -- revision.
    summary STRING NOT NULL,

    -- A human-readable description (one or more paragraphs) describing the
    -- problem at this revision.
    description STRING NOT NULL,

    -- A human-readable description (one or more paragraphs) of any operator
    -- actions required to address this problem.
    action_required STRING NOT NULL,

    -- A human-readable string describing why the system believes this problem
    -- no longer exists. This is copied to the `resolution` column of the
    -- corresponding `omicron.public.problem_revision` record.
    --
    -- This is non-NULL if, and only if, `time_resolved` is non-NULL.
    resolution STRING,

    CONSTRAINT revision_is_non_zero CHECK (revision > 0),
    CONSTRAINT problem_code_is_non_negative CHECK (code >= 0),

    -- A resolved problem must have a resolution, while an un-resolved problem
    -- must not have one.
    CONSTRAINT resolution_iff_resolved CHECK (
        (time_resolved IS NOT NULL AND resolution IS NOT NULL) OR
        (time_resolved IS NULL AND resolution IS NULL)
    ),

    PRIMARY KEY (sitrep_id, problem_id, revision)
);

-- Associations (many-to-many) between cases and problems.
--
-- These are tracked for internal use by diagnosis engines, such as to determine
-- which of their open cases have existing problems. Unlike problem revision
-- requests, alert links, and support bundle links, these records do *not*
-- correspond to any records in tables outside of the sitrep. They are used by
-- diagnosis engines for internal bookkeeping only, and do not represent
-- requests for rendezvous to perform any externally visible actions.
--
-- Entries in this table are part of a fault management sitrep, and live as long
-- as the sitrep with `sitrep_id` exists.
--
-- The lifetime of this association is tied to that of the case: when the linked
-- case is no longer present in the current sitrep, these associations are not
-- carried forward into the next sitrep. However, they may outlive the presence
-- of the linked *problem* in the sitrep: if the problem is resolved, this
-- record should be kept to represent that a resolved problem was created for
-- the case.
CREATE TABLE IF NOT EXISTS omicron.public.fm_case_problem (
    -- The ID of the case associated with this problem.
    case_id UUID NOT NULL,
    -- The ID of the problem associated with this case.
    problem_id UUID NOT NULL,
    -- The ID of the current sitrep in which this association exists.
    sitrep_id UUID NOT NULL,
    -- The ID of the *first* sitrep in which this association between the case
    -- and the problem was created. This is *not* the sitrep in which either
    -- the case or the problem was created.
    linked_sitrep_id UUID NOT NULL,

    -- A human-readable comment explaining why the problem is related to the
    -- case.
    comment TEXT NOT NULL,

    PRIMARY KEY (sitrep_id, case_id, problem_id)
);

-- Links between problems and alerts in a sitrep.
--
-- An alert may be linked to a problem either in the sitrep that
-- requests the alert, or in any later sitrep, so a link refers to the alert
-- only by its ID and does not require a corresponding `fm_alert_request` row
-- in the same sitrep.
--
-- A link exists for as long as the problem it belongs to remains in the
-- sitrep, and is never removed or modified once created.
-- Therefore, rendezvous can create link records without needing a separate
-- generation counter: as long as the problem itself exists, its links
-- may be created during execution.
--
-- If the problem with `problem_id` is no longer part of the next sitrep, *and
-- the requested link record has been created by rendezvous*, these records need
-- not be carried forward into the next sitrep.
--
-- Rendezvous may create the externally visible `problem_alert` record before
-- the alert record itself has been created. Listing a problem's alerts selects
-- from the `alert` table, so a link to an alert that does not exist is not
-- visible.
CREATE TABLE IF NOT EXISTS omicron.public.fm_problem_alert (
    -- The ID of the problem.
    problem_id UUID NOT NULL,
    -- The ID of the linked alert.
    alert_id UUID NOT NULL,
    -- The ID of the current sitrep in which this link exists.
    sitrep_id UUID NOT NULL,
    -- The ID of the *first* sitrep in which this link was created. This is
    -- *not* the sitrep that requested the alert.
    linked_sitrep_id UUID NOT NULL,
    -- The problem revision with which the alert is associated, used to
    -- order a problem's alerts by revision.
    revision INT8 NOT NULL,

    -- A human-readable comment explaining why the alert is linked to the
    -- problem.
    comment TEXT NOT NULL,

    CONSTRAINT revision_is_non_zero CHECK (revision > 0),

    PRIMARY KEY (sitrep_id, problem_id, alert_id)
);

-- Links between problems and support bundles in a sitrep.
--
-- Like `fm_problem_alert`, a link may be created in the sitrep that
-- requests the support bundle or in any later sitrep, and does not require a
-- corresponding `fm_support_bundle_request` row in the same sitrep.
--
-- If the problem with `problem_id` is no longer part of the next sitrep, *and
-- the requested link record has been created by rendezvous*, these records need
-- not be carried forward into the next sitrep.
--
-- Rendezvous may create the externally visible `problem_support_bundle` record
-- before the support bundle record itself has been created, so listing a
-- problem's support bundles must select from the `support_bundle` table, so
-- that a link to a support bundle that does not exist is not visible.
CREATE TABLE IF NOT EXISTS omicron.public.fm_problem_support_bundle (
    -- The ID of the problem.
    problem_id UUID NOT NULL,
    -- The ID of the linked support bundle.
    support_bundle_id UUID NOT NULL,
    -- The ID of the current sitrep in which this link exists.
    sitrep_id UUID NOT NULL,
    -- The ID of the *first* sitrep in which this link was created. This is
    -- *not* the sitrep that requested the support bundle.
    linked_sitrep_id UUID NOT NULL,
    -- The problem revision with which the support bundle is associated.
    revision INT8 NOT NULL,

    -- A human-readable comment explaining why the support bundle is linked to
    -- the problem.
    comment TEXT NOT NULL,

    CONSTRAINT revision_is_non_zero CHECK (revision > 0),

    PRIMARY KEY (sitrep_id, problem_id, support_bundle_id)
);

-- A causal link between two problems requested in a fault management sitrep.
--
-- This is the sitrep's representation of a `problem_causality` record (see
-- above), and links a _cause_ problem to a _consequence_ problem. Like the
-- alert and support bundle links, a causal link is part of a revision of the
-- consequence problem (the `consequence_revision` column). Causal links
-- reference the cause as of a revision given by `cause_revision`.
--
-- Records in this table request that FM rendezvous create corresponding records
-- in the `problem_causality` table. Once the consequence problem is no longer
-- part of the sitrep, and rendezvous has created the externally-visible link
-- record, this record need not be carried forward into subsequent sitreps.
CREATE TABLE IF NOT EXISTS omicron.public.fm_problem_causality (
    -- The ID of the current sitrep in which this link exists.
    sitrep_id UUID NOT NULL,
    -- The ID of the *first* sitrep in which this link was created.
    linked_sitrep_id UUID NOT NULL,
    -- The ID of the causing problem.
    cause_id UUID NOT NULL,
    -- The revision of the causing problem that this link refers to.
    cause_revision INT8 NOT NULL,
    -- The ID of the caused problem.
    consequence_id UUID NOT NULL,
    -- The revision of the consequence problem at which this link was created.
    consequence_revision INT8 NOT NULL,
    -- A human-readable description of how the cause and consequence problems
    -- are related.
    reason TEXT NOT NULL,

    CONSTRAINT cause_revision_is_non_zero CHECK (cause_revision > 0),
    CONSTRAINT consequence_revision_is_non_zero CHECK (
        consequence_revision > 0
    ),
    CONSTRAINT reason_is_non_empty CHECK (reason <> ''),
    CONSTRAINT problems_cant_cause_themselves CHECK (
        cause_id <> consequence_id
    ),

    PRIMARY KEY (sitrep_id, cause_id, consequence_id)
);

-- Top-level table for operator-controlled wicket SSH auth settings (see RFD
-- 785). Generation 1 is always "unauthenticated" and is inserted by Nexus when
-- it populates its builtin data; all subsequent generations are created in
-- response to operator changes. Rows in this table are immutable; if the
-- operator changes the config, we record the new desired config as a new
-- generation.
--
-- This table (and its partner, `wicket_ssh_auth_key`) is also used when
-- reading blueprints and inventory collections. Both record a wicket SSH auth
-- setting per sled config, but to avoid duplicating all the SSH keys for each
-- sled in every blueprint and collection, they store _only_ the generation
-- number (in `bp_sled_metadata` and `inv_omicron_sled_config`). Reading them
-- "rehydrates" that generation number into the full auth settings via these
-- tables.
--
-- These references mean any future pruning of this table must take into account
-- any references by inventory collections/blueprints (deleting a generation
-- they reference will render them unable to load), and inserting inventory
-- collections/blueprints will fail if they reference an unknown generation
-- (enforced at runtime; there's no conceivable reason this check should fail).
CREATE TABLE IF NOT EXISTS omicron.public.wicket_ssh_auth (
    -- Monotonically increasing generation
    generation INT8 PRIMARY KEY CHECK (generation >= 1),

    -- Time at which this generation was inserted.
    time_created TIMESTAMPTZ NOT NULL,

    -- A human-readable description of this generation's setting.
    description STRING NOT NULL,

    -- Column encoding the kind of auth applied in this setting:
    --
    -- NULL => unauthenticated
    -- true => authenticated with baked-in keys plus any operator-specified keys
    -- false => authenticated with only operator-specified keys
    --
    -- In either of the latter cases, look up all rows in
    -- `wicket_ssh_auth_key` with this `generation` to find the
    -- operator-specified keys.
    allow_support_keys BOOL
);

-- Operator-specified wicket SSH keys for the setting of a given
-- `wicket_ssh_auth` generation.
CREATE TABLE IF NOT EXISTS omicron.public.wicket_ssh_auth_key (
    -- Foreign key into `wicket_ssh_auth`
    generation INT8 NOT NULL CHECK (generation >= 1),

    -- The authorized_key line.
    authorized_key STRING NOT NULL,

    -- A human-readable description of this key.
    description STRING NOT NULL,

    PRIMARY KEY (generation, authorized_key)
);

-- The state of a sled expunge request.
--
-- These values mirror `SledExpungeRequestStateKind` in nexus-types. See that
-- type for information on what each variant means.
--
-- The finished states are `done`, `aborted`, and `invariant_violation`.
CREATE TYPE IF NOT EXISTS omicron.public.sled_expunge_request_state AS ENUM (
    'waiting_for_trust_quorum',
    'powering_off',
    'expunging',
    'done',
    'aborted',
    'invariant_violation'
);

-- The power-off outcome of a sled expunge request.
--
-- These values mirror `SledExpungePowerOff` in nexus-types. See that type for
-- information on what each variant means.
CREATE TYPE IF NOT EXISTS omicron.public.sled_expunge_power_off_outcome AS ENUM (
    'powered_off',
    'already_off',
    'not_found'
);

-- The source from which a sled expunge request's `sp_slot` (last known cubby)
-- was obtained.
--
-- These values mirror `SledExpungeSpSlotSource` in nexus-types. See that type
-- for information on what each variant means.
CREATE TYPE IF NOT EXISTS omicron.public.sled_expunge_sp_slot_source AS ENUM (
    'inventory',
    'found_after_absent',
    'relocated'
);

-- Sled expunge requests
--
-- Each row is one operator request to power off and expunge a sled (RFD 747).
CREATE TABLE IF NOT EXISTS omicron.public.sled_expunge_request (
    id UUID PRIMARY KEY,
    time_created TIMESTAMPTZ NOT NULL,
    time_modified TIMESTAMPTZ NOT NULL,
    generation INT8 NOT NULL,

    rack_id UUID NOT NULL,
    sled_id UUID NOT NULL,

    -- The baseboard's ID (a foreign key into the `hw_baseboard_id` table) is
    -- captured at creation time and stored here.
    --
    -- See `SledExpungeRequest::hw_baseboard_id` in nexus-types for why a
    -- request records the baseboard and not just the sled.
    hw_baseboard_id UUID NOT NULL,

    -- The sled's last known cubby, and information on how we learned it.
    -- `sp_slot` and `sp_slot_source` are either both set or both NULL.
    --
    -- See `SledExpungeRecordedCubby` in nexus-types for when this is
    -- recorded.
    sp_slot INT4,
    sp_slot_source omicron.public.sled_expunge_sp_slot_source,

    -- The version of the rack membership change that removes the sled.
    tq_epoch INT8 NOT NULL,

    state omicron.public.sled_expunge_request_state NOT NULL,
    -- The time `state` was last modified.
    --
    -- Unlike `time_modified`, this isn't changed on writes that don't change
    -- the state, such as recording a cubby or error. Finished states are
    -- final, so in those cases this is the time at which it was completed.
    time_state_updated TIMESTAMPTZ NOT NULL,

    -- `power_off_outcome` is set once the powering-off step settles.
    power_off_outcome omicron.public.sled_expunge_power_off_outcome,

    -- * `last_error` describes a problem that is being retried. This is only
    --   set for unfinished requests.
    -- * `stop_reason` contains freeform information about why the request
    --   ended in an unsuccessful (aborted or invariant_violation) state.
    --
    -- See `SledExpungeRequestState` in nexus-types for what these may contain.
    last_error TEXT,
    stop_reason TEXT,

    CONSTRAINT stop_reason_iff_aborted_or_invariant_violation CHECK (
        (state IN ('aborted', 'invariant_violation'))
        = (stop_reason IS NOT NULL)
    ),

    -- An `invariant_violation` request may or may not have an outcome, because
    -- an invariant can be found to be broken before the power-off step
    -- finishes, or afterwards while the request is expunging.
    CONSTRAINT power_off_outcome_matches_state CHECK (
        (state IN ('waiting_for_trust_quorum', 'powering_off', 'aborted')
            AND power_off_outcome IS NULL)
        OR
        (state IN ('expunging', 'done') AND power_off_outcome IS NOT NULL)
        OR
        state = 'invariant_violation'
    ),

    -- See the note on `lookup_unfinished_sled_expunge_request_by_sled` below
    -- for why we use the != syntax over NOT IN. Strictly speaking, != syntax is
    -- not necessary for CHECK constraints, but we use it anyway for
    -- consistency.
    CONSTRAINT last_error_only_if_unfinished CHECK (
        (state != 'done'
            AND state != 'aborted'
            AND state != 'invariant_violation')
        OR
        last_error IS NULL
    ),

    CONSTRAINT sp_slot_source_iff_sp_slot CHECK (
        (sp_slot IS NULL) = (sp_slot_source IS NULL)
    ),

    -- Sled cubbies are numbered 0 to 31, inclusive. The background task
    -- decides what to power off based on the recorded cubby, so here we reject
    -- an invalid cubby value.
    CONSTRAINT sp_slot_is_sled_cubby CHECK (
        sp_slot BETWEEN 0 AND 31
    ),

    -- Trust quorum epochs start at 1.
    CONSTRAINT tq_epoch_is_positive CHECK (tq_epoch > 0),

    -- Every outcome except `not_found` is with reference to a particular cubby.
    CONSTRAINT power_off_outcome_matches_sp_slot CHECK (
        power_off_outcome IS NULL
        OR
        power_off_outcome = 'not_found'
        OR
        sp_slot IS NOT NULL
    )
);

-- At most one request per sled, and at most one per baseboard, can be
-- unfinished.
--
-- Notes:
--
-- 1. You might notice that we're filtering by _finished_ states rather than
--    unfinished ones. This is because we expect the set of finished states
--    to be static and the set of unfinished ones to potentially grow in
--    the future (e.g., for power cycling rather than merely turning off).
--    If we filtered by unfinished states, we'd have to drop and recreate
--    the indexes as new ones were added. (Maybe we'll add another finished
--    state in the future and this assumption will be completely wrong,
--    though!)
--
-- 2. We use != syntax rather than NOT IN. This is required to make
--    CockroachDB 22.1 avoid full table scans with bound parameters.
--    See `DbSledExpungeRequestState::FINISHED`.
CREATE UNIQUE INDEX IF NOT EXISTS lookup_unfinished_sled_expunge_request_by_sled
    ON omicron.public.sled_expunge_request (sled_id)
    WHERE state != 'done'
        AND state != 'aborted'
        AND state != 'invariant_violation';

CREATE INDEX IF NOT EXISTS lookup_sled_expunge_request_by_sled
    ON omicron.public.sled_expunge_request (sled_id);

CREATE UNIQUE INDEX IF NOT EXISTS lookup_unfinished_sled_expunge_request_by_baseboard
    ON omicron.public.sled_expunge_request (hw_baseboard_id)
    WHERE state != 'done'
        AND state != 'aborted'
        AND state != 'invariant_violation';

CREATE UNIQUE INDEX IF NOT EXISTS lookup_sled_expunge_request_by_creation
    ON omicron.public.sled_expunge_request (time_created, id);

-- Keep this at the end of file so that the database does not contain a version
-- until it is fully populated.
INSERT INTO omicron.public.db_metadata (
    singleton,
    time_created,
    time_modified,
    version,
    target_version
) VALUES
    (TRUE, NOW(), NOW(), '343.0.0', NULL)
ON CONFLICT DO NOTHING;

COMMIT;
