// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on [`Zpool`]s.

use super::DataStore;
use super::SQL_BATCH_SIZE;
use crate::authz;
use crate::db::collection_insert::AsyncInsertError;
use crate::db::collection_insert::DatastoreCollection;
use crate::db::datastore::OpContext;
use crate::db::identity::Asset;
use crate::db::model::ByteCount;
use crate::db::model::DbTypedUuid;
use crate::db::model::PhysicalDisk;
use crate::db::model::PhysicalDiskPolicy;
use crate::db::model::PhysicalDiskState;
use crate::db::model::Sled;
use crate::db::model::Zpool;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::Utc;
use diesel::prelude::*;
use diesel::upsert::excluded;
use iddqd::{IdOrdItem, IdOrdMap, id_upcast};
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_model::ApplyPhysicalDiskFilterExt;
use nexus_db_model::PhysicalDiskKind;
use nexus_db_model::to_db_typed_uuid;
use nexus_types::deployment::DiskFilter;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::ResourceType;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolKind;
use omicron_uuid_kinds::ZpoolUuid;
use uuid::Uuid;

#[derive(Debug)]
pub struct ZpoolGetForSledReservationResult {
    pub pool: Zpool,

    /// Last reported inventory size for the zpool
    last_inv_total_size: i64,

    /// The rendezvous local storage dataset (unencrypted) for this zpool
    pub rendezvous_local_storage_unencrypted_dataset_id: DatasetUuid,

    /// Upper bound on Crucible dataset usage
    crucible_dataset_usage: i64,

    /// Upper bound on Local Storage dataset usage
    local_storage_usage: i64,
}

impl ZpoolGetForSledReservationResult {
    /// Bytes available for new allocations on this zpool: the last reported
    /// inventory size, minus the control plane storage buffer, minus the
    /// upper bound on existing usage. An allocation of `additional_size`
    /// bytes fits if and only if `additional_size < self.headroom()`,
    /// matching the strict comparison performed by
    /// `sled_insert_resource_query`.
    pub fn headroom(&self) -> i64 {
        let control_plane_storage_buffer: i64 =
            self.pool.control_plane_storage_buffer().into();

        self.last_inv_total_size
            - control_plane_storage_buffer
            - self.crucible_dataset_usage
            - self.local_storage_usage
    }

    /// Construct a result directly for tests; production code builds these
    /// only via `zpool_get_for_sled_reservation`.
    #[cfg(test)]
    pub(crate) fn new_for_test(
        pool: Zpool,
        last_inv_total_size: i64,
        rendezvous_local_storage_unencrypted_dataset_id: DatasetUuid,
        crucible_dataset_usage: i64,
        local_storage_usage: i64,
    ) -> Self {
        Self {
            pool,
            last_inv_total_size,
            rendezvous_local_storage_unencrypted_dataset_id,
            crucible_dataset_usage,
            local_storage_usage,
        }
    }
}

impl IdOrdItem for ZpoolGetForSledReservationResult {
    type Key<'a> = ZpoolUuid;

    fn key(&self) -> Self::Key<'_> {
        self.pool.id()
    }

    id_upcast!();
}

impl DataStore {
    pub async fn zpool_insert(
        &self,
        opctx: &OpContext,
        zpool: Zpool,
    ) -> CreateResult<Zpool> {
        let conn = &*self.pool_connection_authorized(&opctx).await?;
        let zpool = Self::zpool_insert_on_connection(&conn, opctx, zpool)
            .await
            .map_err(|err| err.into_public_ignore_retries())?;
        Ok(zpool)
    }

    /// Stores a new zpool in the database.
    pub async fn zpool_insert_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
        zpool: Zpool,
    ) -> Result<Zpool, TransactionError<Error>> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;

        use nexus_db_schema::schema::zpool::dsl;

        let sled_id = zpool.sled_id();
        let pool = Sled::insert_resource(
            sled_id.into(),
            diesel::insert_into(dsl::zpool)
                .values(zpool.clone())
                .on_conflict(dsl::id)
                .do_update()
                .set((
                    dsl::time_modified.eq(Utc::now()),
                    dsl::sled_id.eq(excluded(dsl::sled_id)),
                )),
        )
        .insert_and_get_result_async(conn)
        .await
        .map_err(|e| match e {
            AsyncInsertError::CollectionNotFound => Error::ObjectNotFound {
                type_name: ResourceType::Sled,
                lookup_type: LookupType::by_id(sled_id),
            },
            AsyncInsertError::DatabaseError(e) => public_error_from_diesel(
                e,
                ErrorHandler::Conflict(
                    ResourceType::Zpool,
                    &zpool.id().to_string(),
                ),
            ),
        })?;

        Ok(pool)
    }

    /// Fetches a page of the list of all zpools on U.2 disks in all sleds
    async fn zpool_list_all_external(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, DbTypedUuid<ZpoolKind>>,
    ) -> ListResultVec<(Zpool, PhysicalDisk)> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;

        use nexus_db_schema::schema::physical_disk::dsl as dsl_physical_disk;
        use nexus_db_schema::schema::zpool::dsl as dsl_zpool;
        paginated(dsl_zpool::zpool, dsl_zpool::id, pagparams)
            .filter(dsl_zpool::time_deleted.is_null())
            .inner_join(
                nexus_db_schema::schema::physical_disk::table.on(
                    dsl_zpool::physical_disk_id.eq(dsl_physical_disk::id).and(
                        dsl_physical_disk::variant.eq(PhysicalDiskKind::U2),
                    ),
                ),
            )
            .select((Zpool::as_select(), PhysicalDisk::as_select()))
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// List all zpools on U.2 disks in all sleds, making as many queries as
    /// needed to get them all
    ///
    /// This should generally not be used in API handlers or other
    /// latency-sensitive contexts, but it can make sense in saga actions or
    /// background tasks.
    pub async fn zpool_list_all_external_batched(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<(Zpool, PhysicalDisk)> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        opctx.check_complex_operations_allowed()?;
        let mut zpools = Vec::new();
        let mut paginator = Paginator::new(
            SQL_BATCH_SIZE,
            dropshot::PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let batch = self
                .zpool_list_all_external(opctx, &p.current_pagparams())
                .await?;
            paginator = p.found_batch(&batch, &|(z, _)| z.id().into());
            zpools.extend(batch);
        }

        Ok(zpools)
    }

    /// Fetches a page of the list of all zpools on U.2 disks in all sleds,
    /// joined to pool capacity as observed from inventory.
    async fn zpool_list_all_external_with_capacity(
        &self,
        opctx: &OpContext,
        disk_filter: DiskFilter,
        pagparams: &DataPageParams<'_, DbTypedUuid<ZpoolKind>>,
    ) -> ListResultVec<(Zpool, PhysicalDisk, Option<ByteCount>)> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;

        use nexus_db_schema::schema::inv_zpool;
        use nexus_db_schema::schema::physical_disk::dsl as dsl_physical_disk;
        use nexus_db_schema::schema::zpool::dsl as dsl_zpool;

        paginated(dsl_zpool::zpool, dsl_zpool::id, pagparams)
            .filter(dsl_zpool::time_deleted.is_null())
            .inner_join(
                nexus_db_schema::schema::physical_disk::table.on(
                    dsl_zpool::physical_disk_id.eq(dsl_physical_disk::id).and(
                        dsl_physical_disk::variant.eq(PhysicalDiskKind::U2),
                    ),
                ),
            )
            .physical_disk_filter(disk_filter)
            .select((
                Zpool::as_select(),
                PhysicalDisk::as_select(),
                inv_zpool::table
                    .select(inv_zpool::total_size)
                    .filter(inv_zpool::id.eq(dsl_zpool::id))
                    .order_by(inv_zpool::time_collected.desc())
                    .limit(1)
                    .single_value(),
            ))
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn zpool_list_all_external_with_capacity_batched(
        &self,
        opctx: &OpContext,
        disk_filter: DiskFilter,
    ) -> ListResultVec<(Zpool, PhysicalDisk, Option<ByteCount>)> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        opctx.check_complex_operations_allowed()?;
        let mut zpools = Vec::new();
        let mut paginator = Paginator::new(
            SQL_BATCH_SIZE,
            dropshot::PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let batch = self
                .zpool_list_all_external_with_capacity(
                    opctx,
                    disk_filter,
                    &p.current_pagparams(),
                )
                .await?;
            paginator = p.found_batch(&batch, &|(z, _, _)| z.id().into());
            zpools.extend(batch);
        }

        Ok(zpools)
    }

    /// Returns all (non-deleted) zpools on decommissioned (or deleted) disks
    pub async fn zpool_on_decommissioned_disk_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, DbTypedUuid<ZpoolKind>>,
    ) -> ListResultVec<Zpool> {
        opctx.authorize(authz::Action::Read, &authz::FLEET).await?;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        paginated(zpool_dsl::zpool, zpool_dsl::id, pagparams)
            .filter(zpool_dsl::time_deleted.is_null())
            // Note the LEFT JOIN here -- we want to see zpools where the
            // physical disk has been deleted too.
            .left_join(
                physical_disk_dsl::physical_disk
                    .on(physical_disk_dsl::id.eq(zpool_dsl::physical_disk_id)),
            )
            .filter(
                // The physical disk has been either explicitly decommissioned,
                // or has been deleted altogether.
                physical_disk_dsl::disk_state
                    .eq(PhysicalDiskState::Decommissioned)
                    .or(physical_disk_dsl::id.is_null())
                    .or(
                        // NOTE: We should probably get rid of this altogether
                        // (it's kinda implied by "Decommissioned", being a
                        // terminal state) but this is an extra cautious
                        // statement.
                        physical_disk_dsl::time_deleted.is_not_null(),
                    ),
            )
            .select(Zpool::as_select())
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Soft-deletes the Zpools and cleans up all associated DB resources.
    ///
    /// This should only be called for zpools on physical disks which
    /// have been decommissioned.
    ///
    /// In order:
    /// - Finds all datasets within the zpool
    /// - Ensures that no regions nor region snapshots are using these datasets
    /// - Soft-deletes the datasets within the zpool
    /// - Soft-deletes the zpool itself
    pub async fn zpool_delete_self_and_all_datasets(
        &self,
        opctx: &OpContext,
        zpool_id: ZpoolUuid,
    ) -> DeleteResult {
        let conn = &*self.pool_connection_authorized(&opctx).await?;
        Self::zpool_delete_self_and_all_datasets_on_connection(
            &conn, opctx, zpool_id,
        )
        .await
    }

    /// See: [Self::zpool_delete_self_and_all_datasets]
    pub(crate) async fn zpool_delete_self_and_all_datasets_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
        zpool_id: ZpoolUuid,
    ) -> DeleteResult {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        let now = Utc::now();
        use nexus_db_schema::schema::crucible_dataset::dsl as dataset_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        let zpool_id = *zpool_id.as_untyped_uuid();

        // Get the IDs of all datasets to-be-deleted
        let dataset_ids: Vec<Uuid> = dataset_dsl::crucible_dataset
            .filter(dataset_dsl::time_deleted.is_null())
            .filter(dataset_dsl::pool_id.eq(zpool_id))
            .select(dataset_dsl::id)
            .load_async(conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        // Verify that there are no regions nor region snapshots using this
        // dataset
        use nexus_db_schema::schema::region::dsl as region_dsl;
        let region_count = region_dsl::region
            .filter(region_dsl::dataset_id.eq_any(dataset_ids.clone()))
            .count()
            .first_async::<i64>(conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if region_count > 0 {
            return Err(Error::unavail(&format!(
                "Cannot delete this zpool; it has {region_count} regions"
            )));
        }

        use nexus_db_schema::schema::region_snapshot::dsl as region_snapshot_dsl;
        let region_snapshot_count = region_snapshot_dsl::region_snapshot
            .filter(region_snapshot_dsl::dataset_id.eq_any(dataset_ids))
            .count()
            .first_async::<i64>(conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if region_snapshot_count > 0 {
            return Err(Error::unavail(&format!(
                "Cannot delete this zpool; it has {region_snapshot_count} \
                region snapshots"
            )));
        }

        // Ensure the crucible datasets are deleted
        diesel::update(dataset_dsl::crucible_dataset)
            .filter(dataset_dsl::time_deleted.is_null())
            .filter(dataset_dsl::pool_id.eq(zpool_id))
            .set(dataset_dsl::time_deleted.eq(now))
            .execute_async(conn)
            .await
            .map(|_rows_modified| ())
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        // Ensure the zpool is deleted
        diesel::update(zpool_dsl::zpool)
            .filter(zpool_dsl::id.eq(zpool_id))
            .filter(zpool_dsl::time_deleted.is_null())
            .set(zpool_dsl::time_deleted.eq(now))
            .execute_async(conn)
            .await
            .map(|_rows_modified| ())
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    /// Returns true if a zpool exists and is in-service, false if not.
    pub async fn check_zpool_in_service(
        &self,
        opctx: &OpContext,
        id: ZpoolUuid,
    ) -> Result<bool, Error> {
        let conn = self.pool_connection_authorized(opctx).await?;

        Self::check_zpool_in_service_on_connection(&conn, id)
            .await
            .map_err(|e| e.into_public_ignore_retries())
    }

    /// Returns true if a zpool exists and is in-service, false if not.
    ///
    /// This function may be called from a transaction context.
    pub async fn check_zpool_in_service_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        id: ZpoolUuid,
    ) -> Result<bool, TransactionError<Error>> {
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        let zpool_exists_and_in_service =
            diesel::select(diesel::dsl::exists(
                zpool_dsl::zpool
                    .filter(zpool_dsl::id.eq(to_db_typed_uuid(id)))
                    .filter(zpool_dsl::time_deleted.is_null())
                    .inner_join(physical_disk_dsl::physical_disk.on(
                        zpool_dsl::physical_disk_id.eq(physical_disk_dsl::id),
                    ))
                    .filter(
                        physical_disk_dsl::disk_policy
                            .eq(PhysicalDiskPolicy::InService),
                    ),
            ))
            .get_result_async::<bool>(conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(zpool_exists_and_in_service)
    }

    pub async fn zpool_get_sled_if_in_service(
        &self,
        opctx: &OpContext,
        id: ZpoolUuid,
    ) -> LookupResult<SledUuid> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::zpool::dsl as zpool_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;
        let id = zpool_dsl::zpool
            .filter(zpool_dsl::id.eq(id.into_untyped_uuid()))
            .filter(zpool_dsl::time_deleted.is_null())
            .inner_join(
                physical_disk_dsl::physical_disk
                    .on(zpool_dsl::physical_disk_id.eq(physical_disk_dsl::id)),
            )
            .filter(
                physical_disk_dsl::disk_policy
                    .eq(PhysicalDiskPolicy::InService),
            )
            .select(zpool_dsl::sled_id)
            .first_async::<Uuid>(&*conn)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByLookup(
                        ResourceType::Zpool,
                        LookupType::by_id(id.into_untyped_uuid()),
                    ),
                )
            })?;

        Ok(SledUuid::from_untyped_uuid(id))
    }

    pub async fn zpool_set_control_plane_storage_buffer(
        &self,
        opctx: &OpContext,
        id: ZpoolUuid,
        control_plane_storage_buffer: i64,
    ) -> Result<(), Error> {
        use nexus_db_schema::schema::zpool::dsl;

        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        info!(
            opctx.log,
            "changing {id} control plane storage buffer to \
            {control_plane_storage_buffer}",
        );

        diesel::update(dsl::zpool)
            .filter(dsl::id.eq(to_db_typed_uuid(id)))
            .set(
                dsl::control_plane_storage_buffer
                    .eq(control_plane_storage_buffer),
            )
            .execute_async(&*conn)
            .await
            .map(|_| ())
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// For a given sled id, return all zpools for that sled plus:
    ///
    /// - the total upper bound on usage as reported by their crucible and local
    ///   storage datasets
    /// - their most recent total_size as reported by inventory.
    ///
    /// Delegates to `zpool_get_for_sled_reservation_on_conn`
    pub async fn zpool_get_for_sled_reservation(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
    ) -> LookupResult<IdOrdMap<ZpoolGetForSledReservationResult>> {
        let conn = self.pool_connection_authorized(opctx).await?;
        Self::zpool_get_for_sled_reservation_on_conn(&conn, opctx, sled_id)
            .await
    }

    /// For a given sled id, return all zpools for that sled plus:
    ///
    /// - the total upper bound on usage as reported by their crucible and local
    ///   storage datasets
    /// - their most recent total_size as reported by inventory.
    pub async fn zpool_get_for_sled_reservation_on_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
        sled_id: SledUuid,
    ) -> LookupResult<IdOrdMap<ZpoolGetForSledReservationResult>> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;

        use nexus_db_schema::schema::crucible_dataset;
        use nexus_db_schema::schema::inv_zpool;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::rendezvous_local_storage_unencrypted_dataset;
        use nexus_db_schema::schema::zpool::dsl;

        let tuples = dsl::zpool
            .filter(dsl::sled_id.eq(to_db_typed_uuid(sled_id)))
            .filter(dsl::time_deleted.is_null())
            .inner_join(
                physical_disk_dsl::physical_disk
                    .on(dsl::physical_disk_id.eq(physical_disk_dsl::id)),
            )
            .filter(
                physical_disk_dsl::disk_policy
                    .eq(PhysicalDiskPolicy::InService),
            )
            // Only U2 disks will be considered for local storage allocations.
            // This should be redundant when filtering on pools with local
            // storage datasets!
            .filter(physical_disk_dsl::variant.eq(PhysicalDiskKind::U2))
            .select((
                Zpool::as_select(),
                // This and the next result are the upper bound on existing
                // usages
                crucible_dataset::table
                    .select(diesel::dsl::sum(crucible_dataset::size_used))
                    .filter(crucible_dataset::time_deleted.is_null())
                    .filter(crucible_dataset::pool_id.eq(dsl::id))
                    .single_value(),
                rendezvous_local_storage_unencrypted_dataset::table
                    .select(diesel::dsl::sum(
                        rendezvous_local_storage_unencrypted_dataset::size_used,
                    ))
                    .filter(
                        rendezvous_local_storage_unencrypted_dataset::time_tombstoned
                            .is_null(),
                    )
                    .filter(
                        rendezvous_local_storage_unencrypted_dataset::no_provision
                            .eq(false),
                    )
                    .filter(
                        rendezvous_local_storage_unencrypted_dataset::pool_id.eq(dsl::id),
                    )
                    .single_value(),
                // Return the ID: this query must have the same filter
                // conditions as the previous one that returns size_used.
                rendezvous_local_storage_unencrypted_dataset::table
                    .select(rendezvous_local_storage_unencrypted_dataset::id)
                    .filter(
                        rendezvous_local_storage_unencrypted_dataset::time_tombstoned
                            .is_null(),
                    )
                    .filter(
                        rendezvous_local_storage_unencrypted_dataset::no_provision
                            .eq(false),
                    )
                    .filter(
                        rendezvous_local_storage_unencrypted_dataset::pool_id.eq(dsl::id),
                    )
                    .single_value(),
                // last reported total size of this pool from inventory
                inv_zpool::table
                    .select(inv_zpool::total_size)
                    .filter(inv_zpool::id.eq(dsl::id))
                    .order_by(inv_zpool::time_collected.desc())
                    .limit(1)
                    .single_value(),
            ))
            .load_async::<(
                Zpool,
                Option<diesel::pg::data_types::PgNumeric>,
                Option<diesel::pg::data_types::PgNumeric>,
                Option<Uuid>,
                Option<i64>,
            )>(conn)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByLookup(
                        ResourceType::Sled,
                        LookupType::by_id(sled_id),
                    ),
                )
            })?;

        let mut converted = IdOrdMap::with_capacity(tuples.len());

        for tuple in tuples {
            let (
                pool,
                crucible_dataset_usage,
                local_storage_usage,
                rendezvous_local_storage_unencrypted_dataset_id,
                last_inv_total_size,
            ) = tuple;

            // If this zpool doesn't have the local storage dataset yet, skip it
            let Some(rendezvous_local_storage_unencrypted_dataset_id) =
                rendezvous_local_storage_unencrypted_dataset_id
            else {
                continue;
            };

            // If the usage sum for either dataset type wasn't able to be
            // computed, then the associated rendezvous table entry doesn't
            // exist yet, so skip this zpool.
            let crucible_dataset_usage: ByteCount =
                if let Some(crucible_dataset_usage) = crucible_dataset_usage {
                    crucible_dataset_usage.try_into().map_err(
                        |e: anyhow::Error| {
                            Error::internal_error(&e.to_string())
                        },
                    )?
                } else {
                    continue;
                };

            let local_storage_usage: ByteCount =
                if let Some(local_storage_usage) = local_storage_usage {
                    local_storage_usage.try_into().map_err(
                        |e: anyhow::Error| {
                            Error::internal_error(&e.to_string())
                        },
                    )?
                } else {
                    continue;
                };

            // If there isn't an inventory collection for this zpool, skip it
            let Some(last_inv_total_size) = last_inv_total_size else {
                continue;
            };

            converted
                .insert_unique(ZpoolGetForSledReservationResult {
                    pool,
                    last_inv_total_size,
                    rendezvous_local_storage_unencrypted_dataset_id:
                        DatasetUuid::from_untyped_uuid(
                            rendezvous_local_storage_unencrypted_dataset_id,
                        ),
                    crucible_dataset_usage: crucible_dataset_usage.into(),
                    local_storage_usage: local_storage_usage.into(),
                })
                .map_err(|e| {
                    Error::internal_error(format!(
                        "multiple results for the same pool: {e}"
                    ))
                })?;
        }

        Ok(converted)
    }

    /// Return a list of zpools that could fit the argument local storage
    /// allocation. This does _not_ check against the zpool's existing usage,
    /// only the available non-control-plane-storage-buffer space, and should
    /// only be used (for example) as a sanity check during disk creation.
    pub async fn zpools_that_can_fit_local_storage_allocation(
        &self,
        opctx: &OpContext,
        size: i64,
    ) -> LookupResult<Vec<Zpool>> {
        use nexus_db_schema::schema::inv_zpool;
        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
        use nexus_db_schema::schema::zpool::dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        let results = dsl::zpool
            .filter(dsl::time_deleted.is_null())
            .inner_join(
                physical_disk_dsl::physical_disk
                    .on(dsl::physical_disk_id.eq(physical_disk_dsl::id)),
            )
            .filter(
                physical_disk_dsl::disk_policy
                    .eq(PhysicalDiskPolicy::InService),
            )
            // Only U2 disks will be considered for local storage allocations.
            .filter(physical_disk_dsl::variant.eq(PhysicalDiskKind::U2))
            .select((
                Zpool::as_select(),
                // last reported total size of this pool from inventory
                inv_zpool::table
                    .select(inv_zpool::total_size)
                    .filter(inv_zpool::id.eq(dsl::id))
                    .order_by(inv_zpool::time_collected.desc())
                    .limit(1)
                    .single_value(),
            ))
            .load_async::<(Zpool, Option<i64>)>(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(results
            .into_iter()
            .filter(|(zpool, maybe_total_size)| {
                // If there isn't an inventory collection for this zpool, filter
                // it out.
                let Some(last_inv_total_size) = maybe_total_size else {
                    return false;
                };

                // Compute the available size without considering other usage of
                // the pool.
                let buffer: i64 = zpool.control_plane_storage_buffer().into();

                let available_size: i64 = last_inv_total_size - buffer;

                size < available_size
            })
            .map(|(zpool, _)| zpool)
            .collect())
    }
}
