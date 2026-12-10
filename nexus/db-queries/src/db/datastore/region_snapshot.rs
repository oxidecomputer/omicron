// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on [`RegionSnapshot`]s.

use super::DataStore;
use super::count_to_u64;
use super::physical_disk::PhysicalDiskCrucibleResourcesMap;
use super::physical_disk::PhysicalDiskSelection;
use crate::context::OpContext;
use crate::db::model::PhysicalDiskPolicy;
use crate::db::model::RegionSnapshot;
use crate::db::model::to_db_typed_uuid;
use async_bb8_diesel::AsyncRunQueryDsl;
use diesel::OptionalExtension;
use diesel::prelude::*;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::public_error_from_diesel;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::LookupResult;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use uuid::Uuid;

impl DataStore {
    pub async fn region_snapshot_create(
        &self,
        region_snapshot: RegionSnapshot,
    ) -> CreateResult<()> {
        use nexus_db_schema::schema::region_snapshot::dsl;

        diesel::insert_into(dsl::region_snapshot)
            .values(region_snapshot.clone())
            .on_conflict_do_nothing()
            .execute_async(&*self.pool_connection_unauthorized().await?)
            .await
            .map(|_| ())
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn region_snapshot_get(
        &self,
        dataset_id: DatasetUuid,
        region_id: Uuid,
        snapshot_id: Uuid,
    ) -> LookupResult<Option<RegionSnapshot>> {
        use nexus_db_schema::schema::region_snapshot::dsl;

        dsl::region_snapshot
            .filter(dsl::dataset_id.eq(to_db_typed_uuid(dataset_id)))
            .filter(dsl::region_id.eq(region_id))
            .filter(dsl::snapshot_id.eq(snapshot_id))
            .select(RegionSnapshot::as_select())
            .first_async::<RegionSnapshot>(
                &*self.pool_connection_unauthorized().await?,
            )
            .await
            .optional()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn region_snapshot_remove(
        &self,
        dataset_id: DatasetUuid,
        region_id: Uuid,
        snapshot_id: Uuid,
    ) -> DeleteResult {
        use nexus_db_schema::schema::region_snapshot::dsl;

        let conn = self.pool_connection_unauthorized().await?;

        let result = diesel::delete(dsl::region_snapshot)
            .filter(dsl::dataset_id.eq(to_db_typed_uuid(dataset_id)))
            .filter(dsl::region_id.eq(region_id))
            .filter(dsl::snapshot_id.eq(snapshot_id))
            .execute_async(&*conn)
            .await
            .map(|_rows_deleted| ())
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server));

        // Whenever a region snapshot is hard-deleted, validate invariants for
        // all volumes
        #[cfg(any(test, feature = "testing"))]
        Self::validate_volume_invariants(&conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        result
    }

    /// Find region snapshots on expunged disks
    pub async fn find_region_snapshots_on_expunged_physical_disks(
        &self,
        opctx: &OpContext,
    ) -> LookupResult<Vec<RegionSnapshot>> {
        let conn = self.pool_connection_authorized(opctx).await?;

        use nexus_db_schema::schema::crucible_dataset::dsl as dataset_dsl;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::region_snapshot::dsl as region_snapshot_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        region_snapshot_dsl::region_snapshot
            .filter(region_snapshot_dsl::dataset_id.eq_any(
                dataset_dsl::crucible_dataset
                    .filter(dataset_dsl::time_deleted.is_null())
                    .filter(dataset_dsl::pool_id.eq_any(
                        zpool_dsl::zpool
                            .filter(zpool_dsl::time_deleted.is_null())
                            .filter(zpool_dsl::physical_disk_id.eq_any(
                                physical_disk_dsl::physical_disk
                                    .filter(physical_disk_dsl::disk_policy.eq(PhysicalDiskPolicy::Expunged))
                                    .select(physical_disk_dsl::id)
                            ))
                            .select(zpool_dsl::id)
                    ))
                    .select(dataset_dsl::id)
            ))
            .select(RegionSnapshot::as_select())
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Counts the region snapshots on each of the selected physical disks.
    ///
    /// For expunged disks, this uses the same criteria as
    /// `find_region_snapshots_on_expunged_physical_disks()`, but it returns
    /// only counts, grouped by physical disk.  Only physical disks that hold
    /// at least one region snapshot are included.
    pub(super) async fn count_region_snapshots_on_physical_disks(
        &self,
        opctx: &OpContext,
        disks: PhysicalDiskSelection,
    ) -> Result<PhysicalDiskCrucibleResourcesMap, Error> {
        use nexus_db_schema::schema::crucible_dataset::dsl as dataset_dsl;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::region_snapshot::dsl as region_snapshot_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        let rows: Vec<(Uuid, String, i64)> = region_snapshot_dsl::region_snapshot
            .inner_join(
                dataset_dsl::crucible_dataset
                    .on(region_snapshot_dsl::dataset_id.eq(dataset_dsl::id)),
            )
            .inner_join(
                zpool_dsl::zpool.on(dataset_dsl::pool_id.eq(zpool_dsl::id)),
            )
            .inner_join(
                physical_disk_dsl::physical_disk
                    .on(zpool_dsl::physical_disk_id.eq(physical_disk_dsl::id)),
            )
            .filter(physical_disk_dsl::id.eq_any(disks.disk_ids_query()))
            .filter(dataset_dsl::time_deleted.is_null())
            .filter(zpool_dsl::time_deleted.is_null())
            .group_by((physical_disk_dsl::id, physical_disk_dsl::serial))
            .select((
                physical_disk_dsl::id,
                physical_disk_dsl::serial,
                diesel::dsl::count_star(),
            ))
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        let mut rv = PhysicalDiskCrucibleResourcesMap::default();
        for (disk_id, disk_serial, count) in rows {
            rv.add_region_snapshots(
                PhysicalDiskUuid::from_untyped_uuid(disk_id),
                disk_serial,
                count_to_u64(count)?,
            );
        }
        Ok(rv)
    }

    /// Find region snapshots not on expunged disks that match a snapshot id
    pub async fn find_non_expunged_region_snapshots(
        &self,
        opctx: &OpContext,
        snapshot_id: Uuid,
    ) -> LookupResult<Vec<RegionSnapshot>> {
        let conn = self.pool_connection_authorized(opctx).await?;

        use nexus_db_schema::schema::crucible_dataset::dsl as dataset_dsl;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::region_snapshot::dsl as region_snapshot_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        region_snapshot_dsl::region_snapshot
            .filter(region_snapshot_dsl::dataset_id.eq_any(
                dataset_dsl::crucible_dataset
                    .filter(dataset_dsl::time_deleted.is_null())
                    .filter(dataset_dsl::pool_id.eq_any(
                        zpool_dsl::zpool
                            .filter(zpool_dsl::time_deleted.is_null())
                            .filter(zpool_dsl::physical_disk_id.eq_any(
                                physical_disk_dsl::physical_disk
                                    .filter(physical_disk_dsl::disk_policy.eq(PhysicalDiskPolicy::InService))
                                    .select(physical_disk_dsl::id)
                            ))
                            .select(zpool_dsl::id)
                    ))
                    .select(dataset_dsl::id)
            ))
            .filter(region_snapshot_dsl::snapshot_id.eq(snapshot_id))
            .select(RegionSnapshot::as_select())
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }
}
