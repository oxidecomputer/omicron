// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Background task that collects and emits capacity metrics.
//!
//! Note: because background tasks run on each Nexus instance, these metrics are
//! emitted once for each Nexus--as of this writing, in triplicate. Callers
//! should take the mean or maximum datum value over Nexus instance IDs to
//! deduplicate.
//!
//! Note: the `silo_quota` and `project_quota` metrics are related to, but
//! distinct from, the `collection_target` metric. The quota metrics are emitted
//! on a regular interval, and labeled by silo or project ID. Meanwhile,
//! `collection_target` is currently emitted only when silo utilization changes,
//! resulting in a sparse timeseries, and only covers utilization. Users who
//! wish to show quota utilization ratios (i.e. utilization divided by
//! capacity), or who require regular timeseries, should use the quota metrics.

use crate::app::background::BackgroundTask;
use dropshot::PaginationOrder;
use futures::FutureExt;
use futures::future::BoxFuture;
use itertools::Itertools;
use nexus_auth::context::OpContext;
use nexus_db_model::Resources;
use nexus_db_model::Sled;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::SQL_BATCH_SIZE;
use nexus_db_queries::db::pagination::Paginator;
use nexus_types::deployment::DiskFilter;
use nexus_types::deployment::SledFilter;
use nexus_types::external_api::sled::SledProvisionPolicy;
use nexus_types::identity::Asset;
use nexus_types::identity::Resource;
use nexus_types::internal_api::background::CapacityMetricsStatus;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolUuid;
use oximeter::MetricsError;
use oximeter::Sample;
use oximeter::queue::BoundedQueue;
use oximeter::types::ProducerRegistry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

oximeter::use_timeseries!("silo-quota.toml");
oximeter::use_timeseries!("project-quota.toml");
oximeter::use_timeseries!("sled-utilization.toml");
oximeter::use_timeseries!("zpool-utilization.toml");
oximeter::use_timeseries!("ip-pool-utilization.toml");
oximeter::use_timeseries!("subnet-pool-utilization.toml");

use ip_pool_utilization::IpPoolUtilization;
use project_quota::ProjectQuota;
use silo_quota::SiloQuota;
use sled_utilization::SledUtilization;
use subnet_pool_utilization::SubnetPoolUtilization;
use zpool_utilization::ZpoolUtilization;

const QUEUE_SIZE: usize = 8192;

pub(crate) struct CapacityMetrics {
    datastore: Arc<DataStore>,
    metrics: Arc<Mutex<BoundedQueue<Sample>>>,
    nexus_id: OmicronZoneUuid,
}

impl CapacityMetrics {
    pub(crate) fn new(
        datastore: Arc<DataStore>,
        producer_registry: &ProducerRegistry,
        nexus_id: OmicronZoneUuid,
    ) -> Self {
        let metrics = Arc::new(Mutex::new(BoundedQueue::new(QUEUE_SIZE)));
        producer_registry.register_producer(Producer(metrics.clone())).unwrap();
        Self { datastore, metrics, nexus_id }
    }

    async fn fetch_samples(
        &self,
        opctx: &OpContext,
        nexus_id: OmicronZoneUuid,
    ) -> CapacityMetricsStatus {
        let now = chrono::Utc::now();
        let nexus_id = nexus_id.into_untyped_uuid();

        let mut status = CapacityMetricsStatus {
            silo_samples: 0,
            project_samples: 0,
            sled_samples: 0,
            zpool_samples: 0,
            ip_pool_samples: 0,
            subnet_pool_samples: 0,
        };

        match self.fetch_silo_samples(opctx, nexus_id, now).await {
            Ok(samples) => {
                status.silo_samples = samples.len();
                self.enqueue_samples(opctx, samples);
            }
            Err(error) => {
                slog::warn!(opctx.log, "failed to collect silo metrics"; "error" => format!("{error:#}"));
            }
        };
        match self.fetch_project_samples(opctx, nexus_id, now).await {
            Ok(samples) => {
                status.project_samples = samples.len();
                self.enqueue_samples(opctx, samples);
            }
            Err(error) => {
                slog::warn!(opctx.log, "failed to collect project metrics"; "error" => format!("{error:#}"));
            }
        };

        match self
            .datastore
            .sled_list_all_batched(opctx, SledFilter::InService)
            .await
        {
            Ok(sleds) => {
                match self
                    .fetch_sled_samples(opctx, nexus_id, &sleds, now)
                    .await
                {
                    Ok(samples) => {
                        status.sled_samples = samples.len();
                        self.enqueue_samples(opctx, samples);
                    }
                    Err(error) => {
                        slog::warn!(opctx.log, "failed to collect sled capacity/reservation metrics"; "error" => format!("{error:#}"));
                    }
                }
                match self
                    .fetch_zpool_samples(opctx, nexus_id, &sleds, now)
                    .await
                {
                    Ok(samples) => {
                        status.zpool_samples = samples.len();
                        self.enqueue_samples(opctx, samples);
                    }
                    Err(error) => {
                        slog::warn!(opctx.log, "failed to collect zpool capacity/reservation metrics"; "error" => format!("{error:#}"));
                    }
                }
            }
            Err(error) => {
                slog::warn!(opctx.log, "failed to list sleds"; "error" => format!("{error:#}"));
            }
        };

        match self.fetch_ip_pool_samples(opctx, nexus_id, now).await {
            Ok(samples) => {
                status.ip_pool_samples = samples.len();
                self.enqueue_samples(opctx, samples);
            }
            Err(error) => {
                slog::warn!(opctx.log, "failed to collect ip pool metrics"; "error" => format!("{error:#}"));
            }
        };

        match self.fetch_subnet_pool_samples(opctx, nexus_id, now).await {
            Ok(samples) => {
                status.subnet_pool_samples = samples.len();
                self.enqueue_samples(opctx, samples);
            }
            Err(error) => {
                slog::warn!(opctx.log, "failed to collect subnet pool metrics"; "error" => format!("{error:#}"));
            }
        };

        status
    }

    async fn fetch_sled_samples(
        &self,
        opctx: &OpContext,
        nexus_id: Uuid,
        sleds: &[Sled],
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Vec<Sample>> {
        let mut samples = Vec::<Sample>::new();

        let sled_ids: Vec<SledUuid> =
            sleds.iter().map(|sled| sled.id()).collect();
        let reservations: HashMap<SledUuid, Resources> = self
            .datastore
            .sled_vmm_reservation_list(opctx, &sled_ids)
            .await?
            .into_iter()
            .map(|r| (r.sled_id.into(), r.resources))
            .collect();

        for sled in sleds {
            // Produce sled capacity metrics.
            let sled_target = SledUtilization {
                nexus_id,
                rack_id: sled.rack_id().into_untyped_uuid(),
                sled_id: sled.id().into_untyped_uuid(),
                sled_model: sled.part_number().to_string().into(),
                sled_revision: sled.revision(),
                sled_serial: sled.serial_number().to_string().into(),
                sled_cpu_family: sled.cpu_family.as_str().into(),
                sled_provision_policy: provision_policy_label(sled).into(),
            };
            samples.extend([
                Sample::new_with_timestamp(
                    now,
                    &sled_target,
                    &sled_utilization::HardwareThreadsCapacity {
                        datum: u64::from(*sled.usable_hardware_threads),
                    },
                )?,
                Sample::new_with_timestamp(
                    now,
                    &sled_target,
                    &sled_utilization::PhysicalRamCapacity {
                        datum: sled.usable_physical_ram.to_bytes(),
                    },
                )?,
                Sample::new_with_timestamp(
                    now,
                    &sled_target,
                    &sled_utilization::ReservoirRamCapacity {
                        datum: sled.reservoir_size.to_bytes(),
                    },
                )?,
            ]);

            // Produce sled vmm reservation metrics, emitting zeros if the sled
            // doesn't appear in the aggregated reservation list.
            let (hardware_threads, reservoir_ram) =
                match reservations.get(&sled.id()) {
                    Some(reservation) => (
                        u64::from(*reservation.hardware_threads),
                        reservation.reservoir_ram.to_bytes(),
                    ),
                    None => (0, 0),
                };
            samples.extend([
                Sample::new_with_timestamp(
                    now,
                    &sled_target,
                    &sled_utilization::HardwareThreadsReserved {
                        datum: hardware_threads,
                    },
                )?,
                Sample::new_with_timestamp(
                    now,
                    &sled_target,
                    &sled_utilization::ReservoirRamReserved {
                        datum: reservoir_ram,
                    },
                )?,
            ]);
        }

        Ok(samples)
    }

    /// Produce samples for `zpool_utilization` metrics.
    ///
    /// Note: these metrics are meant to show whether a given crucible region or
    /// local disk can fit within a given zpool. As such, they capture the size
    /// of each pool, as well as the amount of storage set aside for the control
    /// plane, and reserved by existing regions and disks. These metrics are
    /// based on the allocation logic in
    /// `nexus/db-queries/src/db/queries/region_allocation.rs` and
    /// `nexus/db-queries/src/db/queries/sled_reservation.rs`, but aren't meant
    /// to capture the full nuance of that logic.
    async fn fetch_zpool_samples(
        &self,
        opctx: &OpContext,
        nexus_id: Uuid,
        sleds: &[Sled],
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Vec<Sample>> {
        let mut samples = Vec::<Sample>::new();

        let sled_ids: HashMap<SledUuid, &Sled> =
            sleds.iter().map(|sled| (sled.id(), sled)).collect();

        // To describe zpool capacity and control plane reservation, look up all
        // current zpools, as well as their size as reported by inventory.
        let zpools = self
            .datastore
            .zpool_list_all_external_with_capacity_batched(
                opctx,
                DiskFilter::InService,
            )
            .await?;

        // Zpool reservation is spread across crucible volumes and local disks,
        // which themselves include encrypted and unencrypted disks (although
        // only unencrypted disks are implemented as of this writing). Look up
        // the parent zfs datasets for each of these disk types to describe
        // zpool reservation.
        let crucible_datasets =
            self.datastore.crucible_dataset_list_all_batched(opctx).await?;
        let crucible_pools: HashMap<ZpoolUuid, i64> = crucible_datasets
            .iter()
            .map(|dataset| (dataset.pool_id(), dataset.size_used))
            .into_grouping_map()
            .fold(0, |acc, _, size| acc.saturating_add(size));

        let local_datasets = self
            .datastore
            .local_storage_dataset_list_all_batched(opctx)
            .await?;
        let local_unencrypted_datasets = self
            .datastore
            .local_storage_unencrypted_dataset_list_all_batched(opctx)
            .await?;
        let local_pools: HashMap<ZpoolUuid, i64> = local_datasets
            .iter()
            .filter(|dataset| !dataset.is_tombstoned())
            .map(|dataset| (dataset.pool_id(), dataset.size_used))
            .into_grouping_map()
            .fold(0, |acc, _, size| acc.saturating_add(size));
        let local_unencrypted_pools: HashMap<ZpoolUuid, i64> =
            local_unencrypted_datasets
                .iter()
                .filter(|dataset| !dataset.is_tombstoned())
                .map(|dataset| (dataset.pool_id(), dataset.size_used))
                .into_grouping_map()
                .fold(0, |acc, _, size| acc.saturating_add(size));

        for (pool, physical_disk, pool_capacity) in zpools {
            let Some(sled) = sled_ids.get(&pool.sled_id()) else {
                warn!(opctx.log, "sled for zpool record not found"; "pool_id" => %pool.id(), "sled_id" => %pool.sled_id());
                continue;
            };
            let zpool_target = ZpoolUtilization {
                nexus_id,
                pool_id: pool.id().into_untyped_uuid(),
                physical_disk_id: physical_disk.id().into_untyped_uuid(),
                rack_id: sled.rack_id().into_untyped_uuid(),
                sled_id: pool.sled_id().into_untyped_uuid(),
                sled_model: sled.part_number().to_string().into(),
                sled_revision: sled.revision(),
                sled_serial: sled.serial_number().to_string().into(),
                sled_cpu_family: sled.cpu_family.as_str().into(),
                sled_provision_policy: provision_policy_label(sled).into(),
            };

            let crucible_reservation =
                crucible_pools.get(&pool.id()).copied().unwrap_or(0);
            let local_reservation = local_pools
                .get(&pool.id())
                .copied()
                .unwrap_or(0)
                .saturating_add(
                    local_unencrypted_pools
                        .get(&pool.id())
                        .copied()
                        .unwrap_or(0),
                );

            // Skip capacity samples for zpools that haven't reported via
            // inventory.
            if let Some(capacity) = pool_capacity {
                samples.push(Sample::new_with_timestamp(
                    now,
                    &zpool_target,
                    &zpool_utilization::TotalSize {
                        datum: capacity.to_bytes(),
                    },
                )?)
            }
            samples.push(Sample::new_with_timestamp(
                now,
                &zpool_target,
                &zpool_utilization::ControlPlaneBuffer {
                    datum: pool.control_plane_storage_buffer().to_bytes(),
                },
            )?);

            match u64::try_from(crucible_reservation) {
                Ok(datum) => samples.push(Sample::new_with_timestamp(
                    now,
                    &zpool_target,
                    &zpool_utilization::DistributedVolumeReserved { datum },
                )?),
                Err(error) => slog::warn!(
                    opctx.log,
                    "invalid crucible reservation; skipping metric sample";
                    "pool_id" => %pool.id(),
                    "value" => crucible_reservation,
                    "error" => %error,
                ),
            }

            match u64::try_from(local_reservation) {
                Ok(datum) => samples.push(Sample::new_with_timestamp(
                    now,
                    &zpool_target,
                    &zpool_utilization::LocalDiskReserved { datum },
                )?),
                Err(error) => slog::warn!(
                    opctx.log,
                    "invalid local reservation; skipping metric sample";
                    "pool_id" => %pool.id(),
                    "value" => local_reservation,
                    "error" => %error,
                ),
            }
        }

        Ok(samples)
    }

    async fn fetch_silo_samples(
        &self,
        opctx: &OpContext,
        nexus_id: Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Vec<Sample>> {
        let mut samples = Vec::<Sample>::new();

        let mut paginator =
            Paginator::new(SQL_BATCH_SIZE, PaginationOrder::Ascending);
        while let Some(p) = paginator.next() {
            let utils = self
                .datastore
                .silo_utilization_list(
                    opctx,
                    &PaginatedBy::Id(p.current_pagparams()),
                )
                .await?;
            paginator = p.found_batch(&utils, &|util| {
                util.silo_id().into_untyped_uuid()
            });

            for util in utils {
                let target = SiloQuota {
                    silo_id: util.silo_id().into_untyped_uuid(),
                    nexus_id,
                };
                samples.extend([
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &silo_quota::MemoryCapacity {
                            datum: util.memory_allocated.to_bytes(),
                        },
                    )?,
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &silo_quota::MemoryProvisioned {
                            datum: util.memory_provisioned.to_bytes(),
                        },
                    )?,
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &silo_quota::VirtualStorageCapacity {
                            datum: util.storage_allocated.to_bytes(),
                        },
                    )?,
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &silo_quota::VirtualStorageProvisioned {
                            datum: util.storage_provisioned.to_bytes(),
                        },
                    )?,
                ]);

                match u64::try_from(util.cpus_allocated) {
                    Ok(datum) => samples.push(Sample::new_with_timestamp(
                        now,
                        &target,
                        &silo_quota::CpuCapacity { datum },
                    )?),
                    Err(error) => slog::warn!(
                        opctx.log,
                        "invalid CPU count; skipping metric sample";
                        "silo_id" => %util.silo_id,
                        "value" => util.cpus_allocated,
                        "error" => %error,
                    ),
                }

                match u64::try_from(util.cpus_provisioned) {
                    Ok(datum) => samples.push(Sample::new_with_timestamp(
                        now,
                        &target,
                        &silo_quota::CpuProvisioned { datum },
                    )?),
                    Err(error) => slog::warn!(
                        opctx.log,
                        "invalid CPU count; skipping metric sample";
                        "silo_id" => %util.silo_id,
                        "value" => util.cpus_provisioned,
                        "error" => %error,
                    ),
                }
            }
        }

        Ok(samples)
    }

    async fn fetch_project_samples(
        &self,
        opctx: &OpContext,
        nexus_id: Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Vec<Sample>> {
        let mut samples = Vec::<Sample>::new();

        let mut paginator =
            Paginator::new(SQL_BATCH_SIZE, PaginationOrder::Ascending);
        while let Some(p) = paginator.next() {
            let utils = self
                .datastore
                .project_utilization_list(opctx, &p.current_pagparams())
                .await?;
            paginator = p.found_batch(&utils, &|util| util.project_id());

            for util in utils {
                let target = ProjectQuota {
                    project_id: util.project_id().into_untyped_uuid(),
                    silo_id: util.silo_id().into_untyped_uuid(),
                    nexus_id,
                };
                samples.extend([
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &project_quota::MemoryProvisioned {
                            datum: util.memory_provisioned.to_bytes(),
                        },
                    )?,
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &project_quota::VirtualStorageProvisioned {
                            datum: util.storage_provisioned.to_bytes(),
                        },
                    )?,
                ]);

                match u64::try_from(util.cpus_provisioned) {
                    Ok(datum) => samples.push(Sample::new_with_timestamp(
                        now,
                        &target,
                        &project_quota::CpuProvisioned { datum },
                    )?),
                    Err(error) => slog::warn!(
                        opctx.log,
                        "invalid CPU count; skipping metric sample";
                        "project_id" => %util.project_id,
                        "value" => util.cpus_provisioned,
                        "error" => %error,
                    ),
                }
            }
        }

        Ok(samples)
    }

    async fn fetch_ip_pool_samples(
        &self,
        opctx: &OpContext,
        nexus_id: Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Vec<Sample>> {
        let mut samples = Vec::<Sample>::new();

        let mut paginator =
            Paginator::new(SQL_BATCH_SIZE, PaginationOrder::Ascending);
        while let Some(p) = paginator.next() {
            let pools = self
                .datastore
                .ip_pools_list_with_utilization(
                    opctx,
                    &PaginatedBy::Id(p.current_pagparams()),
                )
                .await?;
            paginator = p.found_batch(&pools, &|pool| pool.ip_pool.id());

            for pool in pools {
                let target = IpPoolUtilization {
                    ip_pool_id: pool.ip_pool.id(),
                    ip_version: pool.ip_pool.ip_version.to_string().into(),
                    pool_type: pool.ip_pool.pool_type.to_string().into(),
                    assignment: pool.ip_pool.assignment.to_string().into(),
                    nexus_id,
                };
                samples.extend([
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &ip_pool_utilization::Capacity {
                            datum: pool.capacity as f64,
                        },
                    )?,
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &ip_pool_utilization::Allocated {
                            datum: pool.allocated as f64,
                        },
                    )?,
                ]);
            }
        }

        Ok(samples)
    }

    async fn fetch_subnet_pool_samples(
        &self,
        opctx: &OpContext,
        nexus_id: Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Vec<Sample>> {
        let mut samples = Vec::<Sample>::new();

        let mut paginator =
            Paginator::new(SQL_BATCH_SIZE, PaginationOrder::Ascending);
        while let Some(p) = paginator.next() {
            let pools = self
                .datastore
                .list_subnet_pools_with_utilization(
                    opctx,
                    &PaginatedBy::Id(p.current_pagparams()),
                )
                .await?;
            paginator = p.found_batch(&pools, &|pool| {
                pool.subnet_pool.id().into_untyped_uuid()
            });

            for pool in pools {
                let target = SubnetPoolUtilization {
                    subnet_pool_id: pool.subnet_pool.id().into_untyped_uuid(),
                    ip_version: pool.subnet_pool.ip_version.to_string().into(),
                    nexus_id,
                };
                // Note: we count the number of allocated addresses, but because
                // of fragmentation both within a subnet pool member and across
                // members, the availability of some number of addresses doesn't
                // guarantee that an external subnet of that same size can be
                // allocated.
                //
                // For example, a subnet pool with two members, each of size
                // /24, has a capacity of 512 addresses, but because an external
                // subnet can't span two pool members, it can't really fit a
                // /23. Similarly, a pool of size /24 that contains /26 and /28
                // external subnets might appear to have room for a /25, but in
                // reality can only fit that /25 if both existing subnets fall
                // within the same half of the /24.
                //
                // We can consider adding a new metric (and field in the
                // corresponding nexus endpoint) showing largest allocatable
                // range if the current metrics prove inadequate.
                samples.extend([
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &subnet_pool_utilization::Capacity {
                            datum: pool.capacity,
                        },
                    )?,
                    Sample::new_with_timestamp(
                        now,
                        &target,
                        &subnet_pool_utilization::Allocated {
                            datum: pool.allocated,
                        },
                    )?,
                ]);
            }
        }

        Ok(samples)
    }

    fn enqueue_samples(&self, opctx: &OpContext, samples: Vec<Sample>) {
        let mut metrics = self.metrics.lock().unwrap();
        let n_new_samples = samples.len();
        let n_current_samples = metrics.len();
        let n_dropped_samples = metrics.extend(samples);
        if n_dropped_samples > 0 {
            slog::warn!(
                opctx.log,
                "sample queue is too full, dropping oldest samples";
                "n_new_samples" => n_new_samples,
                "n_current_samples" => n_current_samples,
                "n_dropped_samples" => n_dropped_samples,
            );
        }
    }
}

impl BackgroundTask for CapacityMetrics {
    fn activate<'a>(
        &'a mut self,
        opctx: &'a OpContext,
    ) -> BoxFuture<'a, serde_json::Value> {
        async move {
            let status = self.fetch_samples(opctx, self.nexus_id).await;
            serde_json::json!(status)
        }
        .boxed()
    }
}

#[derive(Debug)]
struct Producer(Arc<Mutex<BoundedQueue<Sample>>>);

impl oximeter::Producer for Producer {
    fn produce(
        &mut self,
    ) -> Result<Box<dyn Iterator<Item = Sample>>, MetricsError> {
        let samples = self.0.lock().unwrap().drain();
        Ok(Box::new(samples.into_iter()))
    }
}

fn provision_policy_label(sled: &Sled) -> &'static str {
    match sled.policy().provision_policy() {
        Some(SledProvisionPolicy::Provisionable) => "provisionable",
        Some(SledProvisionPolicy::NonProvisionable) | None => {
            "non_provisionable"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_bb8_diesel::AsyncRunQueryDsl;
    use nexus_auth::{authn, authz};
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::DnsGroup;
    use nexus_db_model::Project;
    use nexus_db_model::SledCpuFamily;
    use nexus_db_model::SledResourceVmm;
    use nexus_db_model::SledResourceVmmState;
    use nexus_db_queries::db::datastore::DnsVersionUpdateBuilder;
    use nexus_db_queries::db::pub_test_utils::helpers::SledUpdateBuilder;
    use nexus_db_schema::schema::sled_resource_vmm;
    use nexus_test_utils::http_testing::AuthnMode;
    use nexus_test_utils::resource_helpers::{
        create_local_user, grant_iam, test_params,
    };
    use nexus_test_utils_macros::nexus_test;
    use nexus_types::external_api::policy::SiloRole;
    use nexus_types::external_api::project::ProjectCreate;
    use nexus_types::external_api::silo::{
        SiloCreate, SiloIdentityMode, SiloQuotasCreate,
    };
    use nexus_types::identity::Resource;
    use omicron_common::api::external::{
        ByteCount, IdentityMetadataCreateParams,
    };
    use omicron_uuid_kinds::InstanceUuid;
    use omicron_uuid_kinds::PropolisUuid;
    use oximeter::types::{Datum, FieldValue, ProducerResultsItem};
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use uuid::Uuid;

    type ControlPlaneTestContext =
        nexus_test_utils::ControlPlaneTestContext<crate::Server>;

    fn collect_samples(registry: &ProducerRegistry) -> Vec<Sample> {
        let mut results = registry.collect();
        assert_eq!(results.len(), 1);
        match results.pop().unwrap() {
            ProducerResultsItem::Ok(samples) => samples,
            ProducerResultsItem::Err(error) => {
                panic!("produce failed: {error}")
            }
        }
    }

    // Integration test for quota capacity metrics. Create silos, projects,
    // and utilization records; collect samples from the producer registry;
    // and assert the expected samples.
    #[nexus_test(server = crate::Server)]
    async fn test_quota_metrics(cptestctx: &ControlPlaneTestContext) {
        let datastore = cptestctx.server.server_context().nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );

        // Insert silo records.
        let mut silos = Vec::new();
        for (name, cpus, memory, storage) in
            [("populated", 32, 128, 1024), ("empty", 8, 32, 256)]
        {
            let silo = datastore
                .silo_create(
                    &opctx,
                    &opctx,
                    SiloCreate {
                        identity: IdentityMetadataCreateParams {
                            name: name.parse().unwrap(),
                            description: "Capacity metrics fixture".into(),
                        },
                        quotas: SiloQuotasCreate {
                            cpus,
                            memory: ByteCount::from_gibibytes_u32(memory),
                            storage: ByteCount::from_gibibytes_u32(storage),
                        },
                        identity_mode: SiloIdentityMode::LocalOnly,
                        admin_group_name: None,
                        tls_certificates: vec![],
                        mapped_fleet_roles: Default::default(),
                    },
                    &[],
                    DnsVersionUpdateBuilder::new(
                        DnsGroup::External,
                        "capacity metrics fixture".into(),
                        "test_capacity_metrics".into(),
                    ),
                )
                .await
                .unwrap();
            silos.push(silo);
        }
        let populated_silo = silos[0].id();
        let empty_silo = silos[1].id();

        // Insert project records, first provisioning a local user for the
        // operation, since we don't have a public method for creating projects
        // in a specified silo.
        let client = &cptestctx.external_client;
        let admin_user = create_local_user(
            client,
            &silos[0].clone().try_into().unwrap(),
            &"admin".parse().unwrap(),
            test_params::UserPassword::LoginDisallowed,
        )
        .await;
        grant_iam(
            client,
            &format!("/v1/system/silos/{populated_silo}"),
            SiloRole::Admin,
            admin_user.id,
            AuthnMode::PrivilegedUser,
        )
        .await;
        let setup_opctx = OpContext::for_background(
            opctx.log.clone(),
            Arc::new(authz::Authz::new(&opctx.log)),
            authn::Context::for_test_user(
                admin_user.id,
                populated_silo,
                authn::SiloAuthnPolicy::try_from(&silos[0]).unwrap(),
            ),
            datastore.clone(),
        );
        let project = Project::new(
            populated_silo,
            ProjectCreate {
                identity: IdentityMetadataCreateParams {
                    name: "capacity-metrics-project".parse().unwrap(),
                    description: "Capacity metrics fixture".into(),
                },
                defaults: None,
            },
        );
        let (_, project) =
            datastore.project_create(&setup_opctx, project).await.unwrap();
        let project_id = project.id();

        // Insert quota utilization records.
        datastore
            .virtual_provisioning_collection_insert_instance(
                &opctx,
                InstanceUuid::new_v4(),
                project_id,
                4,
                ByteCount::from_gibibytes_u32(16).into(),
            )
            .await
            .unwrap();
        datastore
            .virtual_provisioning_collection_insert_disk(
                &opctx,
                Uuid::new_v4(),
                project_id,
                ByteCount::from_gibibytes_u32(100).into(),
            )
            .await
            .unwrap();

        // Produce metrics.
        let registry = ProducerRegistry::new();
        let mut task = CapacityMetrics::new(
            datastore.clone(),
            &registry,
            OmicronZoneUuid::new_v4(),
        );
        assert!(collect_samples(&registry).is_empty());

        task.activate(&opctx).await;

        // Assert expected samples.
        let samples: Vec<_> = collect_samples(&registry)
            .into_iter()
            .filter(|sample| {
                matches!(sample.target_name(), "silo_quota" | "project_quota")
            })
            .collect();
        assert_eq!(samples.len(), 15);

        let mut expected = BTreeMap::new();
        for (silo_id, project_id, kind, cpu, memory, storage) in [
            (populated_silo, None, "capacity", 32, 128, 1024),
            (populated_silo, None, "provisioned", 4, 16, 100),
            (empty_silo, None, "capacity", 8, 32, 256),
            (empty_silo, None, "provisioned", 0, 0, 0),
            (
                populated_silo,
                Some(project_id.into_untyped_uuid()),
                "provisioned",
                4,
                16,
                100,
            ),
        ] {
            for (metric, value) in [
                ("cpu", cpu),
                ("memory", ByteCount::from_gibibytes_u32(memory).to_bytes()),
                (
                    "virtual_storage",
                    ByteCount::from_gibibytes_u32(storage).to_bytes(),
                ),
            ] {
                let target = if project_id.is_some() {
                    "project_quota"
                } else {
                    "silo_quota"
                };
                expected.insert(
                    (
                        silo_id.into_untyped_uuid(),
                        project_id,
                        format!("{target}:{metric}_{kind}"),
                    ),
                    Datum::U64(value),
                );
            }
        }

        let actual: BTreeMap<_, _> = samples
            .iter()
            .map(|sample| {
                let fields = sample.sorted_target_fields();
                let FieldValue::Uuid(silo_id) = fields["silo_id"].value else {
                    panic!("expected silo_id be a uuid");
                };
                let project_id = if sample.target_name() == "project_quota" {
                    let FieldValue::Uuid(project_id) =
                        fields["project_id"].value
                    else {
                        panic!("expected project_id to be a uuid");
                    };
                    Some(project_id)
                } else {
                    None
                };
                (
                    (silo_id, project_id, sample.timeseries_name.to_string()),
                    sample.measurement.datum().clone(),
                )
            })
            .collect();
        assert_eq!(actual, expected);
        assert!(
            collect_samples(&registry).is_empty(),
            "produce must drain the buffer"
        );
    }

    // Integration test for sled capacity metrics. Create sleds and vmms;
    // collect samples from the producer registry; and assert the expected
    // samples.
    #[nexus_test(server = crate::Server)]
    async fn test_sled_metrics(cptestctx: &ControlPlaneTestContext) {
        let datastore = cptestctx.server.server_context().nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );

        // Insert sled and vmm records, including sleds with different
        // capacities, and a sled with no associated vmms.
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let mut expected = BTreeMap::new();
        for (cpu_family, policy, threads, ram_gib, reservoir_gib, vmms) in [
            (
                SledCpuFamily::AmdMilan,
                SledProvisionPolicy::Provisionable,
                32,
                256,
                128,
                vec![
                    (SledResourceVmmState::Active, 4, 1, 16),
                    (SledResourceVmmState::Tombstoned, 2, 1, 8),
                ],
            ),
            (
                SledCpuFamily::AmdTurin,
                SledProvisionPolicy::Provisionable,
                64,
                512,
                256,
                vec![(SledResourceVmmState::Target, 2, 2, 8)],
            ),
            (
                SledCpuFamily::AmdTurinDense,
                SledProvisionPolicy::NonProvisionable,
                128,
                1024,
                512,
                vec![],
            ),
        ] {
            let mut builder = SledUpdateBuilder::new();
            builder
                .hardware()
                .usable_hardware_threads(threads)
                .usable_physical_ram(i64::from(ram_gib) << 30)
                .reservoir_size(i64::from(reservoir_gib) << 30)
                .cpu_family(cpu_family);
            let sled_id =
                datastore.sled_upsert(builder.build()).await.unwrap().id();
            if policy == SledProvisionPolicy::NonProvisionable {
                let (authz_sled, _) = LookupPath::new(&opctx, datastore)
                    .sled_id(sled_id)
                    .fetch_for(authz::Action::Modify)
                    .await
                    .unwrap();
                datastore
                    .sled_set_provision_policy(&opctx, &authz_sled, policy)
                    .await
                    .unwrap();
            }
            let policy_label = match policy {
                SledProvisionPolicy::Provisionable => "provisionable",
                SledProvisionPolicy::NonProvisionable => "non_provisionable",
            };

            let (mut reserved_threads, mut reserved_reservoir_gib) = (0, 0);
            for (state, vmm_threads, rss_gib, vmm_reservoir_gib) in vmms {
                diesel::insert_into(sled_resource_vmm::table)
                    .values(SledResourceVmm::new(
                        PropolisUuid::new_v4(),
                        InstanceUuid::new_v4(),
                        sled_id,
                        Resources::new(
                            vmm_threads,
                            ByteCount::from_gibibytes_u32(rss_gib).into(),
                            ByteCount::from_gibibytes_u32(vmm_reservoir_gib)
                                .into(),
                        ),
                        state,
                    ))
                    .execute_async(&*conn)
                    .await
                    .unwrap();
                reserved_threads += vmm_threads;
                reserved_reservoir_gib += vmm_reservoir_gib;
            }

            for (metric, value) in [
                (
                    "sled_utilization:hardware_threads_capacity",
                    u64::from(threads),
                ),
                (
                    "sled_utilization:physical_ram_capacity",
                    ByteCount::from_gibibytes_u32(ram_gib).to_bytes(),
                ),
                (
                    "sled_utilization:reservoir_ram_capacity",
                    ByteCount::from_gibibytes_u32(reservoir_gib).to_bytes(),
                ),
                (
                    "sled_utilization:hardware_threads_reserved",
                    u64::from(reserved_threads),
                ),
                (
                    "sled_utilization:reservoir_ram_reserved",
                    ByteCount::from_gibibytes_u32(reserved_reservoir_gib)
                        .to_bytes(),
                ),
            ] {
                expected.insert(
                    (sled_id.into_untyped_uuid(), metric.to_string()),
                    (
                        FieldValue::String(cpu_family.as_str().into()),
                        FieldValue::String(policy_label.into()),
                        Datum::U64(value),
                    ),
                );
            }
        }

        // Produce metrics.
        let registry = ProducerRegistry::new();
        let mut task = CapacityMetrics::new(
            datastore.clone(),
            &registry,
            OmicronZoneUuid::new_v4(),
        );
        assert!(collect_samples(&registry).is_empty());

        task.activate(&opctx).await;

        // Assert expected samples.
        //
        // Note: the test harness includes a simulated sled that our test
        // doesn't know about. Filter samples to the sleds managed by this test
        // for explicitness.
        let sled_ids: BTreeSet<Uuid> =
            expected.keys().map(|(sled_id, _)| *sled_id).collect();
        let samples: Vec<_> = collect_samples(&registry)
            .into_iter()
            .filter(|sample| {
                sample.target_name() == "sled_utilization"
                    && matches!(
                        sample.sorted_target_fields()["sled_id"].value,
                        FieldValue::Uuid(sled_id) if sled_ids.contains(&sled_id)
                    )
            })
            .collect();
        assert_eq!(samples.len(), 15);

        let actual: BTreeMap<_, _> = samples
            .iter()
            .map(|sample| {
                let fields = sample.sorted_target_fields();
                let FieldValue::Uuid(sled_id) = fields["sled_id"].value else {
                    panic!("expected sled_id to be a uuid");
                };
                (
                    (sled_id, sample.timeseries_name.to_string()),
                    (
                        fields["sled_cpu_family"].value.clone(),
                        fields["sled_provision_policy"].value.clone(),
                        sample.measurement.datum().clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(actual, expected);
        assert!(
            collect_samples(&registry).is_empty(),
            "produce must drain the buffer"
        );
    }

    #[nexus_test(server = crate::Server)]
    async fn test_ip_pool_metrics(cptestctx: &ControlPlaneTestContext) {
        use nexus_test_utils::resource_helpers::{
            create_floating_ip, create_ip_pool, create_project, link_ip_pool,
            object_create,
        };
        use nexus_types::external_api::floating_ip::AddressAllocator;
        use nexus_types::external_api::ip_pool::{
            IpPoolRange, IpRange, PoolSelector,
        };
        use std::net::{Ipv4Addr, Ipv6Addr};

        let client = &cptestctx.external_client;
        let datastore = cptestctx.server.server_context().nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );

        // Insert pool, range, and address records.
        let (v4_pool, _) = create_ip_pool(
            client,
            "metrics-v4",
            Some(
                IpRange::try_from((
                    Ipv4Addr::new(10, 0, 0, 1),
                    Ipv4Addr::new(10, 0, 0, 10),
                ))
                .unwrap(),
            ),
        )
        .await;
        object_create::<_, IpPoolRange>(
            client,
            "/v1/system/ip-pools/metrics-v4/ranges/add",
            &IpRange::try_from((
                Ipv4Addr::new(10, 0, 1, 1),
                Ipv4Addr::new(10, 0, 1, 5),
            ))
            .unwrap(),
        )
        .await;
        let (v6_pool, _) = create_ip_pool(
            client,
            "metrics-v6",
            Some(
                IpRange::try_from((
                    Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 0),
                    Ipv6Addr::new(
                        0xfd00, 0, 0, 0, 0xffff, 0xffff, 0xffff, 0xffff,
                    ),
                ))
                .unwrap(),
            ),
        )
        .await;
        link_ip_pool(
            client,
            "metrics-v4",
            &nexus_types::silo::DEFAULT_SILO_ID.into_untyped_uuid(),
            false,
        )
        .await;
        create_project(client, "capacity-metrics-project").await;
        for name in ["fip-1", "fip-2"] {
            create_floating_ip(
                client,
                name,
                "capacity-metrics-project",
                AddressAllocator::Auto {
                    pool_selector: PoolSelector::Explicit {
                        pool: v4_pool.identity.name.clone().into(),
                    },
                },
            )
            .await;
        }

        let mut expected = BTreeMap::new();
        for (pool_id, ip_version, capacity, allocated) in [
            (v4_pool.identity.id, "v4", 15.0, 2.0),
            (v6_pool.identity.id, "v6", 2f64.powi(64), 0.0),
        ] {
            for (metric, value) in [
                ("ip_pool_utilization:capacity", capacity),
                ("ip_pool_utilization:allocated", allocated),
            ] {
                expected.insert(
                    (pool_id, metric.to_string()),
                    (
                        FieldValue::String(ip_version.into()),
                        FieldValue::String("unicast".into()),
                        FieldValue::String("silos".into()),
                        Datum::F64(value),
                    ),
                );
            }
        }

        let registry = ProducerRegistry::new();
        let mut task = CapacityMetrics::new(
            datastore.clone(),
            &registry,
            OmicronZoneUuid::new_v4(),
        );
        assert!(collect_samples(&registry).is_empty());

        task.activate(&opctx).await;

        // Assert expected samples.
        let pool_ids: BTreeSet<Uuid> =
            expected.keys().map(|(pool_id, _)| *pool_id).collect();
        let samples: Vec<_> = collect_samples(&registry)
            .into_iter()
            .filter(|sample| {
                sample.target_name() == "ip_pool_utilization"
                    && matches!(
                        sample.sorted_target_fields()["ip_pool_id"].value,
                        FieldValue::Uuid(pool_id) if pool_ids.contains(&pool_id)
                    )
            })
            .collect();
        assert_eq!(samples.len(), 4);

        let actual: BTreeMap<_, _> = samples
            .iter()
            .map(|sample| {
                let fields = sample.sorted_target_fields();
                let FieldValue::Uuid(pool_id) = fields["ip_pool_id"].value
                else {
                    panic!("expected ip_pool_id to be a uuid");
                };
                (
                    (pool_id, sample.timeseries_name.to_string()),
                    (
                        fields["ip_version"].value.clone(),
                        fields["pool_type"].value.clone(),
                        fields["assignment"].value.clone(),
                        sample.measurement.datum().clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(actual, expected);
        assert!(
            collect_samples(&registry).is_empty(),
            "produce must drain the buffer"
        );
    }

    #[nexus_test(server = crate::Server)]
    async fn test_subnet_pool_metrics(cptestctx: &ControlPlaneTestContext) {
        use nexus_test_utils::resource_helpers::{
            create_default_subnet_pool, create_external_subnet_in_pool,
            create_project, create_subnet_pool, create_subnet_pool_member,
        };
        use nexus_types::external_api::ip_pool::IpVersion;

        let client = &cptestctx.external_client;
        let datastore = cptestctx.server.server_context().nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );

        // Insert pool, member, and subnet records.
        let v4_pool =
            create_default_subnet_pool(client, "metrics-v4", IpVersion::V4)
                .await;
        create_subnet_pool_member(
            client,
            "metrics-v4",
            "8.8.8.0/24".parse().unwrap(),
        )
        .await;
        create_subnet_pool_member(
            client,
            "metrics-v4",
            "8.8.9.0/25".parse().unwrap(),
        )
        .await;
        let v6_pool =
            create_subnet_pool(client, "metrics-v6", IpVersion::V6).await;
        create_subnet_pool_member(
            client,
            "metrics-v6",
            "fd00::/64".parse().unwrap(),
        )
        .await;
        create_project(client, "capacity-metrics-project").await;
        create_external_subnet_in_pool(
            client,
            "metrics-v4",
            "capacity-metrics-project",
            "subnet-1",
            28,
        )
        .await;

        let mut expected = BTreeMap::new();
        for (pool_id, ip_version, capacity, allocated) in [
            (v4_pool.identity.id, "v4", 384.0, 16.0),
            (v6_pool.identity.id, "v6", 2f64.powi(64), 0.0),
        ] {
            for (metric, value) in [
                ("subnet_pool_utilization:capacity", capacity),
                ("subnet_pool_utilization:allocated", allocated),
            ] {
                expected.insert(
                    (pool_id, metric.to_string()),
                    (FieldValue::String(ip_version.into()), Datum::F64(value)),
                );
            }
        }

        let registry = ProducerRegistry::new();
        let mut task = CapacityMetrics::new(
            datastore.clone(),
            &registry,
            OmicronZoneUuid::new_v4(),
        );
        assert!(collect_samples(&registry).is_empty());

        task.activate(&opctx).await;

        // Assert expected samples.
        let pool_ids: BTreeSet<Uuid> =
            expected.keys().map(|(pool_id, _)| *pool_id).collect();
        let samples: Vec<_> = collect_samples(&registry)
            .into_iter()
            .filter(|sample| {
                sample.target_name() == "subnet_pool_utilization"
                    && matches!(
                        sample.sorted_target_fields()["subnet_pool_id"].value,
                        FieldValue::Uuid(pool_id) if pool_ids.contains(&pool_id)
                    )
            })
            .collect();
        assert_eq!(samples.len(), 4);

        let actual: BTreeMap<_, _> = samples
            .iter()
            .map(|sample| {
                let fields = sample.sorted_target_fields();
                let FieldValue::Uuid(pool_id) = fields["subnet_pool_id"].value
                else {
                    panic!("expected subnet_pool_id to be a uuid");
                };
                (
                    (pool_id, sample.timeseries_name.to_string()),
                    (
                        fields["ip_version"].value.clone(),
                        sample.measurement.datum().clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(actual, expected);
        assert!(
            collect_samples(&registry).is_empty(),
            "produce must drain the buffer"
        );
    }

    // Integration test for zpool capacity metrics. Create zpools and inv_zpool
    // rows to populate capacity metrics; create dataset records for crucible
    // volumes and local disks to populate reservation metrics. Then collect
    // samples from the producer registry; and assert the expected samples.
    #[nexus_test(server = crate::Server)]
    async fn test_zpool_metrics(cptestctx: &ControlPlaneTestContext) {
        use nexus_db_model::CrucibleDataset;
        use nexus_db_model::InvZpool;
        use nexus_db_model::PhysicalDisk;
        use nexus_db_model::PhysicalDiskKind;
        use nexus_db_model::PhysicalDiskPolicy;
        use nexus_db_model::RendezvousLocalStorageDataset;
        use nexus_db_model::RendezvousLocalStorageUnencryptedDataset;
        use nexus_db_model::Zpool;
        use nexus_db_schema::schema::inv_zpool;
        use nexus_types::inventory::ZpoolHealth;
        use omicron_uuid_kinds::BlueprintUuid;
        use omicron_uuid_kinds::CollectionUuid;
        use omicron_uuid_kinds::DatasetUuid;
        use omicron_uuid_kinds::PhysicalDiskUuid;

        let datastore = cptestctx.server.server_context().nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Insert records for sleds, zpools, physical disks, and zpool
        // inventory, including a disk that's been expunged.
        let sled_id = datastore
            .sled_upsert(SledUpdateBuilder::new().build())
            .await
            .unwrap()
            .id();

        let mut pools = BTreeMap::new();
        for (name, disk_policy, buffer_gib) in [
            ("populated", PhysicalDiskPolicy::InService, 250),
            ("empty", PhysicalDiskPolicy::InService, 100),
            ("expunged", PhysicalDiskPolicy::Expunged, 250),
        ] {
            let mut disk = PhysicalDisk::from_parts(
                PhysicalDiskUuid::new_v4(),
                "test-vendor".to_string(),
                format!("zpool-metrics-{name}"),
                "test-model".to_string(),
                PhysicalDiskKind::U2,
                sled_id,
            );
            disk.disk_policy = disk_policy;
            let disk_id = disk.id();
            datastore.physical_disk_insert(&opctx, disk).await.unwrap();
            let pool_id = ZpoolUuid::new_v4();
            datastore
                .zpool_insert(
                    &opctx,
                    Zpool::new(
                        pool_id,
                        sled_id,
                        disk_id,
                        ByteCount::from_gibibytes_u32(buffer_gib).into(),
                    ),
                )
                .await
                .unwrap();
            pools.insert(name, pool_id);
        }

        for (pool, offset_seconds, size_gib) in
            [("populated", 0, 100), ("populated", 1, 200), ("expunged", 0, 400)]
        {
            diesel::insert_into(inv_zpool::table)
                .values(InvZpool::new(
                    CollectionUuid::new_v4(),
                    sled_id,
                    &nexus_types::inventory::Zpool {
                        time_collected: chrono::Utc::now()
                            + chrono::Duration::seconds(offset_seconds),
                        id: pools[pool],
                        total_size: ByteCount::from_gibibytes_u32(size_gib),
                        health: ZpoolHealth::Online,
                    },
                ))
                .execute_async(&*conn)
                .await
                .unwrap();
        }

        // Insert records for distributed volumes and local disks.
        for (pool, size_gib) in [("populated", 30), ("expunged", 60)] {
            let mut dataset = CrucibleDataset::new(
                DatasetUuid::new_v4(),
                pools[pool],
                "[::1]:0".parse().unwrap(),
            );
            dataset.size_used = i64::from(size_gib) << 30;
            datastore
                .crucible_dataset_insert_if_not_exists(dataset)
                .await
                .unwrap();
        }

        for (pool, size_gib) in [("populated", 5)] {
            let mut dataset = RendezvousLocalStorageDataset::new(
                DatasetUuid::new_v4(),
                pools[pool],
                BlueprintUuid::new_v4(),
            );
            dataset.size_used = i64::from(size_gib) << 30;
            datastore
                .local_storage_dataset_insert_if_not_exists(&opctx, dataset)
                .await
                .unwrap();
        }

        for (pool, size_gib) in [("populated", 7), ("expunged", 8)] {
            let mut dataset = RendezvousLocalStorageUnencryptedDataset::new(
                DatasetUuid::new_v4(),
                pools[pool],
                BlueprintUuid::new_v4(),
            );
            dataset.size_used = i64::from(size_gib) << 30;
            datastore
                .local_storage_unencrypted_dataset_insert_if_not_exists(
                    &opctx, dataset,
                )
                .await
                .unwrap();
        }

        let expected: BTreeMap<_, _> = [
            ("populated", "zpool_utilization:total_size", 200),
            ("populated", "zpool_utilization:control_plane_buffer", 250),
            ("populated", "zpool_utilization:distributed_volume_reserved", 30),
            ("populated", "zpool_utilization:local_disk_reserved", 12),
            ("empty", "zpool_utilization:control_plane_buffer", 100),
            ("empty", "zpool_utilization:distributed_volume_reserved", 0),
            ("empty", "zpool_utilization:local_disk_reserved", 0),
        ]
        .into_iter()
        .map(|(pool, metric, value_gib)| {
            (
                (pools[pool].into_untyped_uuid(), metric.to_string()),
                (
                    FieldValue::Uuid(sled_id.into_untyped_uuid()),
                    Datum::U64(
                        ByteCount::from_gibibytes_u32(value_gib).to_bytes(),
                    ),
                ),
            )
        })
        .collect();

        let registry = ProducerRegistry::new();
        let mut task = CapacityMetrics::new(
            datastore.clone(),
            &registry,
            OmicronZoneUuid::new_v4(),
        );
        assert!(collect_samples(&registry).is_empty());

        task.activate(&opctx).await;

        // Assert expected samples.
        let pool_ids: BTreeSet<Uuid> =
            pools.values().map(|pool| pool.into_untyped_uuid()).collect();
        let samples: Vec<_> = collect_samples(&registry)
            .into_iter()
            .filter(|sample| {
                sample.target_name() == "zpool_utilization"
                    && matches!(
                        sample.sorted_target_fields()["pool_id"].value,
                        FieldValue::Uuid(pool_id) if pool_ids.contains(&pool_id)
                    )
            })
            .collect();
        assert_eq!(samples.len(), 7);

        let actual: BTreeMap<_, _> = samples
            .iter()
            .map(|sample| {
                let fields = sample.sorted_target_fields();
                let FieldValue::Uuid(pool_id) = fields["pool_id"].value else {
                    panic!("expected pool_id to be a uuid");
                };
                (
                    (pool_id, sample.timeseries_name.to_string()),
                    (
                        fields["sled_id"].value.clone(),
                        sample.measurement.datum().clone(),
                    ),
                )
            })
            .collect();
        assert_eq!(actual, expected);
        assert!(
            collect_samples(&registry).is_empty(),
            "produce must drain the buffer"
        );
    }
}
