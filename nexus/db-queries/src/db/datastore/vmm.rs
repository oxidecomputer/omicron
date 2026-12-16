// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] helpers for working with VMM records.

use super::DataStore;
use crate::context::OpContext;
use crate::db::datastore::SQL_BATCH_SIZE;
use crate::db::model;
use crate::db::model::Vmm;
use crate::db::model::VmmState as DbVmmState;
use crate::db::pagination::paginated;
use crate::db::pagination::paginated_multicolumn;
use crate::db::update_and_check::UpdateAndCheck;
use crate::db::update_and_check::UpdateAndQueryResult;
use crate::db::update_and_check::UpdateStatus;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::DateTime;
use chrono::Utc;
use diesel::prelude::*;
use diesel::sql_query;
use diesel::sql_types;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_model::ApplySledFilterExt;
use nexus_db_model::InstanceShutdownPolicyColumns;
use nexus_db_schema::enums::SledBpAvailabilityEnum;
use nexus_db_schema::enums::VmmStateEnum;
use nexus_db_schema::schema::vmm;
use nexus_db_schema::schema::vmm::dsl;
use nexus_types::deployment::SledFilter;
use nexus_types::external_api::instance::InstanceShutdownPolicy;
use nexus_types::instance::Migrations;
use nexus_types::instance::VmmRuntimeState;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::Error;
use omicron_common::api::external::InternalContext;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::UpdateResult;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::PropolisUuid;
use sled_agent_types::instance::MigrationRuntimeState;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use uuid::Uuid;

/// The result of an [`DataStore::vmm_and_migration_update_runtime`] call,
/// indicating which records were updated.
#[derive(Clone, Debug)]
pub struct VmmStateUpdateResult {
    /// The VMM record that the update query found and possibly updated.
    ///
    /// If the VMM record was updated, this is its state *after* the update was
    /// applied.
    pub vmm: Vmm,

    /// `true` if the VMM record was updated, `false` otherwise.
    pub vmm_updated: bool,

    /// `true` if a migration record was updated for the migration in, false if
    /// no update was performed or no migration in was provided.
    pub migration_in_updated: bool,

    /// `true` if a migration record was updated for the migration out, false if
    /// no update was performed or no migration out was provided.
    pub migration_out_updated: bool,
}

/// The result of a [`DataStore::vmm_bulk_mark_stop_for_update`] call.
#[derive(Clone, Copy, Debug)]
pub struct VmmBulkMarkStopForUpdateResult {
    /// The number of VMMs marked as needing to be stopped for an update.
    pub vmms_marked: usize,
    /// The number of batches that marked at least one VMM.
    pub batches: usize,
    /// The maximum number of VMMs marked per batch.
    pub batch_size: NonZeroU32,
}

/// The combination of a VMM that should be stopped for its hosting sled to be
/// evacuated for an update, paired with its instance's shutdown policy.
///
/// This is returned by [`DataStore::vmm_list_stoppable_for_update_by_sled_id`].
#[derive(Debug, Clone)]
pub struct VmmStoppableForUpdate {
    /// The stoppable VMM.
    pub vmm: Vmm,

    /// The shutdown policy for this VMM's instance.
    pub shutdown_policy: InstanceShutdownPolicy,
}

/// Changeset for a VMM's runtime state.
#[derive(Clone, Debug, AsChangeset)]
#[diesel(table_name = vmm)]
struct RuntimeStateChangeset {
    /// The time at which this state was most recently updated.
    time_state_updated: DateTime<Utc>,

    /// The generation number protecting this VMM's state and update time.
    #[diesel(column_name = state_generation)]
    generation: model::Generation,

    /// The state of this VMM. If this VMM is the active VMM for a given
    /// instance, this state is the instance's logical state.
    state: DbVmmState,

    /// If this VMM is, or has ever been, in the `Failed` state, this field
    /// describes why it failed. This is `None` for VMMs that have never been in
    /// the `Failed` state.
    failure_reason: Option<model::VmmFailureReason>,
}

impl From<nexus_types::instance::VmmRuntimeState> for RuntimeStateChangeset {
    fn from(value: nexus_types::instance::VmmRuntimeState) -> Self {
        use nexus_types::instance as input;
        let input::VmmRuntimeState { state, time_updated, generation } = value;

        // The `nexus_types` version of this includes the failure reason as
        // a field of the `Failed` variant, to enforce the invariant that
        // failed VMMs have a failure reason, and non-failed VMMs do not.
        // The db model type cannot do that, so unpack it here.
        let (state, failure_reason) = match state {
            input::VmmState::Failed(reason) => {
                (DbVmmState::Failed, Some(reason.into()))
            }
            state => (state.into(), None),
        };
        Self {
            state,
            time_state_updated: time_updated,
            generation: generation.into(),
            failure_reason,
        }
    }
}

/// The result of a successful call to [`DataStore::vmm_mark_saga_unwinding`]
/// and [`DataStore::vmm_mark_saga_unwound`].
#[derive(Debug, PartialEq)]
pub enum MarkSagaUnwoundOutcome {
    /// The VMM record's state has changed to `new_state`
    StateChanged { new_state: DbVmmState },
    /// The VMM record was already in a state from which no state change was
    /// necessary.
    StateChangeNotNeeded { current_state: DbVmmState },
    /// The VMM record has been soft-deleted.
    VmmDeleted,
}

impl DataStore {
    pub async fn vmm_insert(
        &self,
        opctx: &OpContext,
        vmm: Vmm,
    ) -> CreateResult<Vmm> {
        let vmm = diesel::insert_into(dsl::vmm)
            .values(vmm)
            .on_conflict(dsl::id)
            .do_update()
            .set(dsl::time_state_updated.eq(dsl::time_state_updated))
            .returning(Vmm::as_returning())
            .get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(vmm)
    }

    pub async fn vmm_mark_deleted(
        &self,
        opctx: &OpContext,
        vmm_id: &PropolisUuid,
    ) -> UpdateResult<bool> {
        let updated = diesel::update(dsl::vmm)
            .filter(dsl::id.eq(vmm_id.into_untyped_uuid()))
            .filter(dsl::state.eq_any(DbVmmState::DESTROYABLE_STATES))
            .filter(dsl::time_deleted.is_null())
            .set(dsl::time_deleted.eq(Utc::now()))
            .check_if_exists::<Vmm>(vmm_id.into_untyped_uuid())
            .execute_and_check(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map(|r| match r.status {
                UpdateStatus::Updated => true,
                UpdateStatus::NotUpdatedButExists => false,
            })
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByLookup(
                        ResourceType::Vmm,
                        LookupType::ById(vmm_id.into_untyped_uuid()),
                    ),
                )
            })?;

        Ok(updated)
    }

    /// Marks VMMs sleds that are evacuating as needing to be stopped in order
    /// to update the sled.
    ///
    /// VMMs that are not in one of the `SHOULD_STOP_FOR_EVACUATION` states do
    /// not need to be stopped, so they are left untouched. VMMs that are
    /// already marked to be stopped by update are also excluded.
    ///
    /// The task to stop instances only needs to know whether a VMM should be
    /// stopped or not, so a boolean would be enough. But, we mark the VMMs
    /// with the sled's `update_disposition` generation for debugging purposes.
    pub async fn vmm_bulk_mark_stop_for_update(
        &self,
        opctx: &OpContext,
    ) -> UpdateResult<VmmBulkMarkStopForUpdateResult> {
        let conn = self.pool_connection_authorized(opctx).await?;
        let batch_size = SQL_BATCH_SIZE;

        // This loop executes a query that marks up to `SQL_BATCH_SIZE` rows
        // at a time until it indicates that no records were marked. Because
        // there is a filter that excludes VMMs that have already been marked,
        // subsequent batches will not include these VMMs.
        let mut marked_total = 0;
        let mut batches = 0;
        loop {
            // All attempts to represent this query in Diesel resulted in overly
            // complicated subqueries and unnecessary complexity. We give up and
            // use a raw query instead.
            let marked = sql_query(
                r"UPDATE vmm
                  SET stop_for_update_disposition_generation =
                      r.update_disposition_generation
                  FROM rendezvous_sled_bp_availability AS r
                  WHERE vmm.sled_id = r.sled_id
                    AND r.bp_availability = $1
                    AND vmm.stop_for_update_disposition_generation IS NULL
                    AND vmm.time_deleted IS NULL
                    AND vmm.state = ANY($2)
                  LIMIT $3",
            )
            .bind::<SledBpAvailabilityEnum, _>(
                model::DbSledBpAvailability::Unavailable,
            )
            .bind::<sql_types::Array<VmmStateEnum>, _>(
                DbVmmState::SHOULD_STOP_FOR_EVACUATION.to_vec(),
            )
            .bind::<sql_types::BigInt, _>(i64::from(batch_size.get()))
            .execute_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

            marked_total += marked;
            if marked == 0 {
                break;
            }
            batches += 1;
        }

        Ok(VmmBulkMarkStopForUpdateResult {
            vmms_marked: marked_total,
            batches,
            batch_size,
        })
    }

    pub async fn vmm_fetch(
        &self,
        opctx: &OpContext,
        vmm_id: &PropolisUuid,
    ) -> LookupResult<Vmm> {
        let conn = self.pool_connection_authorized(opctx).await?;
        self.vmm_fetch_on_conn(&conn, vmm_id).await.map_err(|e| {
            public_error_from_diesel(
                e,
                ErrorHandler::NotFoundByLookup(
                    ResourceType::Vmm,
                    LookupType::ById(vmm_id.into_untyped_uuid()),
                ),
            )
        })
    }

    async fn vmm_fetch_on_conn(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        vmm_id: &PropolisUuid,
    ) -> Result<Vmm, diesel::result::Error> {
        dsl::vmm
            .filter(dsl::id.eq(vmm_id.into_untyped_uuid()))
            .filter(dsl::time_deleted.is_null())
            .select(Vmm::as_select())
            .get_result_async(conn)
            .await
    }

    pub async fn vmm_update_runtime(
        &self,
        vmm_id: &PropolisUuid,
        new_runtime: &VmmRuntimeState,
    ) -> Result<bool, Error> {
        self.vmm_update_runtime_on_connection(
            &*self.pool_connection_unauthorized().await?,
            vmm_id,
            new_runtime.clone().into(),
        )
        .await
        .map(|r| match r.status {
            UpdateStatus::Updated => true,
            UpdateStatus::NotUpdatedButExists => false,
        })
        .map_err(|e| {
            public_error_from_diesel(
                e,
                ErrorHandler::NotFoundByLookup(
                    ResourceType::Vmm,
                    LookupType::ById(vmm_id.into_untyped_uuid()),
                ),
            )
        })
    }

    async fn vmm_update_runtime_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        vmm_id: &PropolisUuid,
        new_runtime: RuntimeStateChangeset,
    ) -> Result<UpdateAndQueryResult<Vmm>, diesel::result::Error> {
        diesel::update(dsl::vmm)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::id.eq(vmm_id.into_untyped_uuid()))
            .filter(dsl::state_generation.lt(new_runtime.generation))
            .set(new_runtime.clone())
            .check_if_exists::<Vmm>(vmm_id.into_untyped_uuid())
            .execute_and_check(conn)
            .await
    }

    /// Updates a VMM record and associated migration record(s) with a single
    /// database command.
    ///
    /// This is intended to be used to apply updates from sled agent that
    /// may change a VMM's runtime state (e.g. moving an instance from Running
    /// to Stopped) and the state of its current active mgiration in a single
    /// transaction. The caller is responsible for ensuring the VMM and
    /// migration states are consistent with each other before calling this
    /// routine.
    ///
    /// # Arguments
    ///
    /// - `vmm_id`: The ID of the VMM to update.
    /// - `new_runtime`: The new VMM runtime state to try to write.
    /// - `migrations`: The (optional) migration-in and migration-out states to
    ///   try to write.
    ///
    /// # Return value
    ///
    /// - `Ok(`[`VmmStateUpdateResult`]`)` if the query was issued
    ///   successfully. The returned [`VmmStateUpdateResult`] indicates which
    ///   database record(s) were updated. Note that an update can fail because
    ///   it was inapplicable (i.e. the database has state with a newer
    ///   generation already) or because the relevant record was not found.
    /// - `Err` if another error occurred while accessing the database.
    pub async fn vmm_and_migration_update_runtime(
        &self,
        opctx: &OpContext,
        vmm_id: PropolisUuid,
        new_runtime: &VmmRuntimeState,
        Migrations { migration_in, migration_out }: Migrations<'_>,
    ) -> Result<VmmStateUpdateResult, Error> {
        fn migration_id(m: Option<&MigrationRuntimeState>) -> Option<Uuid> {
            m.as_ref().map(|m| m.migration_id)
        }

        // If both a migration-in and migration-out update was provided for this
        // VMM, they can't be from the same migration, since migrating from a
        // VMM to itself wouldn't make sense...
        let migration_out_id = migration_id(migration_out);
        if migration_out_id.is_some()
            && migration_out_id == migration_id(migration_in)
        {
            return Err(Error::conflict(
                "migrating from a VMM to itself is nonsensical",
            ))
            .internal_context(format!("migration_in: {migration_in:?}; migration_out: {migration_out:?}"));
        }

        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;
        let new_runtime = RuntimeStateChangeset::from(new_runtime.clone());

        self.transaction_retry_wrapper("vmm_and_migration_update_runtime")
            .transaction(&conn, |conn| {
                let err = err.clone();
                let new_runtime = new_runtime.clone();
                async move {
                let vmm_update_result = self
                    .vmm_update_runtime_on_connection(
                        &conn,
                        &vmm_id,
                        new_runtime,
                    )
                    .await?;


                let found_vmm = vmm_update_result.found;
                let vmm_updated = match vmm_update_result.status {
                     UpdateStatus::Updated => true,
                     UpdateStatus::NotUpdatedButExists => false
                };

                let migration_out_updated = match migration_out {
                    Some(migration) => {
                        let r = self.migration_update_source_on_connection(
                            &conn, &vmm_id, migration,
                        )
                        .await?;
                        match r.status {
                            UpdateStatus::Updated => true,
                            UpdateStatus::NotUpdatedButExists => match r.found {
                                m if m.time_deleted.is_some() => return Err(err.bail(Error::Gone)),
                                m if m.source_propolis_id != vmm_id.into_untyped_uuid() => {
                                    return Err(err.bail(Error::invalid_value(
                                        "source propolis UUID",
                                        format!("{vmm_id} is not the source VMM of this migration"),
                                    )));
                                }
                                // Not updated, generation has advanced.
                                _ => false
                            },
                        }
                    },
                    None => false,
                };
                let migration_in_updated = match migration_in {
                    Some(migration) => {
                        let r = self.migration_update_target_on_connection(
                            &conn, &vmm_id, migration,
                        )
                        .await?;
                        match r.status {
                            UpdateStatus::Updated => true,
                            UpdateStatus::NotUpdatedButExists => match r.found {
                                m if m.time_deleted.is_some() => return Err(err.bail(Error::Gone)),
                                m if m.target_propolis_id != vmm_id.into_untyped_uuid() => {
                                    return Err(err.bail(Error::invalid_value(
                                        "target propolis UUID",
                                        format!("{vmm_id} is not the target VMM of this migration"),
                                    )));
                                }
                                // Not updated, generation has advanced.
                                _ => false
                            },
                        }
                    },
                    None => false,
                };

                let vmm = if vmm_updated {
                    // If the VMM record *was* updated, re-fetch it in order to
                    // return the post-update state, since `check_if_exists`
                    // will return the *pre-update* in its `found` value. It's
                    // fine to do this in a separate query since we are in a
                    // transaction.
                    self.vmm_fetch_on_conn(&conn, &vmm_id).await?
                } else {
                    // If we *didn't* update the VMM state, we can just return
                    // the value that `check_if_exists` gave us.
                    found_vmm
                };
                Ok(VmmStateUpdateResult {
                    vmm,
                    vmm_updated,
                    migration_in_updated,
                    migration_out_updated,
                })
            }})
            .await
            .map_err(|e| {
                err.take().unwrap_or_else(|| public_error_from_diesel(e, ErrorHandler::Server))
            })
    }

    /// Transitions a VMM to the `SagaUnwound` state.
    ///
    /// # Warning
    ///
    /// This may *only* be called by the saga that created a VMM record, as it
    /// unconditionally increments the generation number and advances the VMM to
    /// the `SagaUnwound` state.
    ///
    /// This is necessary as it is executed in compensating actions for
    /// unwinding saga nodes which cannot easily determine whether other
    /// actions, which advance the VMM's generation, have executed before the
    /// saga unwound.
    pub async fn vmm_mark_saga_unwound(
        &self,
        opctx: &OpContext,
        vmm_id: &PropolisUuid,
    ) -> Result<MarkSagaUnwoundOutcome, Error> {
        let result = diesel::update(dsl::vmm)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::id.eq(vmm_id.into_untyped_uuid()))
            // If the state is already SagaUnwound, we need not advance its
            // generation again.
            .filter(dsl::state.ne(DbVmmState::SagaUnwound))
            .set((
                dsl::state.eq(DbVmmState::SagaUnwound),
                // We deliberately do not alter or unset the failure reason here
                // to preserve historical failed information. In the future, if
                // we start tracking the reason a saga was unwound, we would
                // probably want to extend the schema to store that as a
                // separate column (or maybe some kind of history table?)
                dsl::time_state_updated.eq(chrono::Utc::now()),
                dsl::state_generation.eq(dsl::state_generation + 1),
            ))
            .check_if_exists::<Vmm>(vmm_id.into_untyped_uuid())
            .execute_and_check(&*self.pool_connection_authorized(opctx).await?)
            .await;

        match result {
            // If the record has been hard-deleted, we don't need to change its
            // state, as nothing else will ever see it, so we can just return
            // `Ok` here. Note that nothing ever actually hard-deletes VMM
            // records at present, but we treat soft-deleted records as an `Ok`
            // result, so we may as well handle this gracefully too.
            Err(diesel::result::Error::NotFound) => {
                Ok(MarkSagaUnwoundOutcome::VmmDeleted)
            }
            // Other errors should be treated as errors
            Err(e) => Err(public_error_from_diesel(e, ErrorHandler::Server)),
            // We changed the VMM record's state successfully.
            Ok(UpdateAndQueryResult {
                status: UpdateStatus::Updated, ..
            }) => Ok(MarkSagaUnwoundOutcome::StateChanged {
                new_state: DbVmmState::SagaUnwound,
            }),
            Ok(UpdateAndQueryResult {
                status: UpdateStatus::NotUpdatedButExists,
                found,
            }) => {
                if found.time_deleted.is_some() {
                    // If the record is soft-deleted, nothing else will ever
                    // try to interact with it, so we need not change its state.
                    Ok(MarkSagaUnwoundOutcome::VmmDeleted)
                } else {
                    // The record was already in a state where no state change
                    // was necessary.
                    Ok(MarkSagaUnwoundOutcome::StateChangeNotNeeded {
                        current_state: found.state,
                    })
                }
            }
        }
    }

    /// Transitions a VMM to the `Cancelling` state as part of an unwinding
    /// saga. This is necessary to perform in the undo action that attempts to
    /// ask the sled-agent to unregister the VMM, as it prevents any *other*
    /// actor that might otherwise attempt to talk to the sled-agent about that
    /// VMM (say, a stop request that comes in during the unwinding, the
    /// `instance-watcher` background task, et cetera) from trying to send
    /// requests for the VMM to the sled-agent and get 404ed.
    ///
    /// Executing this query transfers exclusive ownership of the VMM record's
    /// state to the unwinding saga, which it kinda already had, but now it's,
    /// like, REALLY exclusively owned by the unwinding saga.
    ///
    /// # Warning
    ///
    /// This may *only* be called by the saga that created a VMM record, as it
    /// more or less unconditionally increments the generation number and
    /// advances the VMM to the `Cancelling` state.
    ///
    /// This is necessary as it is executed in compensating actions for
    /// unwinding saga nodes which cannot easily determine whether other
    /// actions, which advance the VMM's generation, have executed before the
    /// saga unwound.
    pub async fn vmm_mark_saga_unwinding(
        &self,
        opctx: &OpContext,
        vmm_id: &PropolisUuid,
    ) -> Result<MarkSagaUnwoundOutcome, Error> {
        let result = diesel::update(dsl::vmm)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::id.eq(vmm_id.into_untyped_uuid()))
            // if the VMM record is already in a potentially non-existent state,
            // then we need not munge it now; the entire purpose of this thingy
            // is to make sure it is considered non-existent so that it won't be
            // health checked and subsequent requests to act on the instance
            // won't be sent to the sled.
            .filter(
                dsl::state.ne_all(DbVmmState::POTENTIALLY_NONEXISTENT_STATES),
            )
            .set((
                dsl::state.eq(DbVmmState::Cancelling),
                // We deliberately do not alter or unset the failure reason here
                // to preserve historical failed information. In the future, if
                // we start tracking the reason a saga was unwound, we would
                // probably want to extend the schema to store that as a
                // separate column (or maybe some kind of history table?)
                dsl::time_state_updated.eq(chrono::Utc::now()),
                dsl::state_generation.eq(dsl::state_generation + 1),
            ))
            .check_if_exists::<Vmm>(vmm_id.into_untyped_uuid())
            .execute_and_check(&*self.pool_connection_authorized(opctx).await?)
            .await;

        match result {
            // If the record has been hard-deleted, we don't need to change its
            // state, as nothing else will ever see it, so we can just return
            // `Ok` here. Note that nothing ever actually hard-deletes VMM
            // records at present, but we treat soft-deleted records as an `Ok`
            // result, so we may as well handle this gracefully too.
            Err(diesel::result::Error::NotFound) => {
                Ok(MarkSagaUnwoundOutcome::VmmDeleted)
            }
            // Other errors should be treated as errors
            Err(e) => Err(public_error_from_diesel(e, ErrorHandler::Server)),
            // We changed the VMM record's state successfully.
            Ok(UpdateAndQueryResult {
                status: UpdateStatus::Updated, ..
            }) => Ok(MarkSagaUnwoundOutcome::StateChanged {
                new_state: DbVmmState::Cancelling,
            }),
            Ok(UpdateAndQueryResult {
                status: UpdateStatus::NotUpdatedButExists,
                found,
            }) => {
                if found.time_deleted.is_some() {
                    // If the record is soft-deleted, nothing else will ever
                    // try to interact with it, so we need not change its state.
                    Ok(MarkSagaUnwoundOutcome::VmmDeleted)
                } else {
                    // The record was already in a state where no state change
                    // was necessary.
                    Ok(MarkSagaUnwoundOutcome::StateChangeNotNeeded {
                        current_state: found.state,
                    })
                }
            }
        }
    }

    /// Forcibly overwrites the Propolis IP/Port in the supplied VMM's record with
    /// the supplied Propolis IP.
    ///
    /// This is used in tests to overwrite the IP for a VMM that is backed by a
    /// mock Propolis server that serves on localhost but has its Propolis IP
    /// allocated by the instance start procedure. (Unfortunately, this can't be
    /// marked #[cfg(test)] because the integration tests require this
    /// functionality.)
    pub async fn vmm_overwrite_addr_for_test(
        &self,
        opctx: &OpContext,
        vmm_id: &PropolisUuid,
        new_addr: SocketAddr,
    ) -> UpdateResult<Vmm> {
        let new_ip = ipnetwork::IpNetwork::from(new_addr.ip());
        let new_port = new_addr.port();
        let vmm = diesel::update(dsl::vmm)
            .filter(dsl::id.eq(vmm_id.into_untyped_uuid()))
            .set((
                dsl::propolis_ip.eq(new_ip),
                dsl::propolis_port.eq(i32::from(new_port)),
            ))
            .returning(Vmm::as_returning())
            .get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(vmm)
    }

    /// Lists VMMs which have been abandoned by their instances after a
    /// migration and are in need of cleanup.
    ///
    /// A VMM is considered "abandoned" if (and only if):
    ///
    /// - It is in the `Destroyed`, `Failed`, or `SagaUnwound` state.
    /// - It is not currently running an instance, and it is also not the
    ///   migration target of an instance (i.e. it is not pointed to by its
    ///   owning instance's `active_propolis_id` or `target_propolis_id`
    ///   fields).
    /// - It has not been deleted yet.
    pub async fn vmm_list_abandoned(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<Vmm> {
        use nexus_db_schema::schema::instance::dsl as instance_dsl;

        paginated(dsl::vmm, dsl::id, pagparams)
            // In order to be considered "abandoned", a VMM must be:
            // - in the `Destroyed`, `Failed`, or `SagaUnwound` states
            .filter(dsl::state.eq_any(DbVmmState::DESTROYABLE_STATES))
            // - not deleted yet
            .filter(dsl::time_deleted.is_null())
            // - not pointed to by its owning instance's `active_propolis_id`
            //   or `target_propolis_id`.
            .left_join(
                // Left join with the `instance` table on the VMM's instance ID, so
                // that we can check if the instance pointed to by this VMM (if
                // any exists) has this VMM pointed to by its
                // `active_propolis_id` or `target_propolis_id` fields.
                instance_dsl::instance
                    .on(instance_dsl::id.eq(dsl::instance_id)),
            )
            .filter(
                dsl::id
                    .nullable()
                    .ne(instance_dsl::active_propolis_id)
                    // In SQL, *all* comparisons with NULL are `false`, even `!=
                    // NULL`, so we have to explicitly check for nulls here, or
                    // else VMMs whose instances have no `active_propolis_id`
                    // will not be considered abandoned (incorrectly).
                    .or(instance_dsl::active_propolis_id.is_null()),
            )
            .filter(
                dsl::id
                    .nullable()
                    .ne(instance_dsl::target_propolis_id)
                    // As above, we must add this clause because SQL nulls have
                    // the most irritating behavior possible.
                    .or(instance_dsl::target_propolis_id.is_null()),
            )
            .select(Vmm::as_select())
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Lists VMMs that have been marked as needing to be stopped for a sled
    /// update, and that *can* be stopped. Returns each such VMM with its
    /// instance's shutdown policy.
    ///
    /// The query performed by this function is paginated by the sled and
    /// VMM UUIDs, in that order.
    pub async fn vmm_list_stoppable_for_update_by_sled_id(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, (Uuid, Uuid)>,
    ) -> ListResultVec<VmmStoppableForUpdate> {
        use nexus_db_schema::schema::instance::dsl as instance_dsl;
        use nexus_db_schema::schema::sled::dsl as sled_dsl;

        let vmms_and_instances =
            paginated_multicolumn(dsl::vmm, (dsl::sled_id, dsl::id), pagparams)
                .inner_join(sled_dsl::sled.on(sled_dsl::id.eq(dsl::sled_id)))
                .inner_join(
                    instance_dsl::instance
                        .on(instance_dsl::id.eq(dsl::instance_id)),
                )
                .filter(dsl::time_deleted.is_null())
                .filter(
                    dsl::stop_for_update_disposition_generation.is_not_null(),
                )
                .filter(
                    dsl::state.eq_any(DbVmmState::SHOULD_STOP_FOR_EVACUATION),
                )
                .sled_filter(SledFilter::InService)
                .select((
                    Vmm::as_select(),
                    InstanceShutdownPolicyColumns::as_select(),
                ))
                .load_async(&*self.pool_connection_authorized(opctx).await?)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

        vmms_and_instances
            .into_iter()
            .map(|(vmm, instance)| {
                let shutdown_policy = instance.shutdown_policy()?;
                Ok(VmmStoppableForUpdate { vmm, shutdown_policy })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authz;
    use crate::db;
    use crate::db::model::Generation;
    use crate::db::model::Migration;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::SledUpdateBuilder;
    use crate::db::pub_test_utils::helpers::create_vmm_for_instance;
    use crate::db::pub_test_utils::helpers::sled_upsert_expect_written;
    use iddqd::IdOrdMap;
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::ActiveSledBpAvailability;
    use nexus_db_model::Instance;
    use nexus_db_model::Project;
    use nexus_db_model::SledBlueprintAvailabilityInput;
    use nexus_db_model::SledBpAvailabilityState;
    use nexus_db_model::VmmCpuPlatform;
    use nexus_db_model::VmmVirtualPlatform;
    use nexus_types::external_api::instance::InstanceCreate;
    use nexus_types::external_api::instance::InstanceNetworkInterfaceAttachment;
    use nexus_types::external_api::instance::InstanceVirtualPlatform;
    use nexus_types::external_api::project::ProjectCreate;
    use nexus_types::instance::VmmFailureReason;
    use nexus_types::instance::VmmState;
    use nexus_types::silo::DEFAULT_SILO_ID;
    use omicron_common::api::external::ByteCount;
    use omicron_common::api::external::IdentityMetadataCreateParams;
    use omicron_generation_kinds::UpdateDispositionGeneration;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::BlueprintUuid;
    use omicron_uuid_kinds::InstanceUuid;
    use omicron_uuid_kinds::ProjectUuid;
    use omicron_uuid_kinds::SledUuid;
    use sled_agent_types::instance::MigrationState;
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::collections::HashMap;
    use std::iter;

    #[tokio::test]
    async fn test_vmm_and_migration_update_runtime() {
        // Setup
        let logctx =
            dev::test_setup_log("test_vmm_and_migration_update_runtime");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let instance_id = InstanceUuid::from_untyped_uuid(Uuid::new_v4());
        let vmm1 = datastore
            .vmm_insert(
                &opctx,
                Vmm {
                    id: Uuid::new_v4(),
                    time_created: Utc::now(),
                    time_deleted: None,
                    instance_id: instance_id.into_untyped_uuid(),
                    sled_id: SledUuid::new_v4().into(),
                    propolis_ip: "10.1.9.32".parse().unwrap(),
                    propolis_port: 420.into(),
                    cpu_platform: VmmCpuPlatform::SledDefault,
                    virtual_platform: VmmVirtualPlatform::GenericV0P0,
                    time_state_updated: Utc::now(),
                    generation: Generation::new(),
                    state: db::model::VmmState::Running,
                    failure_reason: None,
                    stop_for_update_disposition_generation: None,
                },
            )
            .await
            .expect("VMM 1 should be inserted successfully!");

        let vmm2 = datastore
            .vmm_insert(
                &opctx,
                Vmm {
                    id: Uuid::new_v4(),
                    time_created: Utc::now(),
                    time_deleted: None,
                    instance_id: instance_id.into_untyped_uuid(),
                    sled_id: SledUuid::new_v4().into(),
                    propolis_ip: "10.1.9.42".parse().unwrap(),
                    propolis_port: 420.into(),
                    cpu_platform: VmmCpuPlatform::SledDefault,
                    virtual_platform: VmmVirtualPlatform::GenericV0P0,
                    time_state_updated: Utc::now(),
                    generation: Generation::new(),
                    state: db::model::VmmState::Running,
                    failure_reason: None,
                    stop_for_update_disposition_generation: None,
                },
            )
            .await
            .expect("VMM 2 should be inserted successfully!");
        let mut vmm2_state = vmm2.runtime();

        let migration1 = datastore
            .migration_insert(
                &opctx,
                Migration::new(Uuid::new_v4(), instance_id, vmm1.id, vmm2.id),
            )
            .await
            .expect("migration should be inserted successfully!");

        info!(
            &logctx.log,
            "pretending to migrate from vmm1 to vmm2";
            "vmm1" => ?vmm1,
            "vmm2" => ?vmm2,
            "migration" => ?migration1,
        );

        let vmm1_migration_out = MigrationRuntimeState {
            migration_id: migration1.id,
            state: MigrationState::Completed,
            generation: Generation::new().0.next(),
            time_updated: Utc::now(),
        };
        datastore
            .vmm_and_migration_update_runtime(
                &opctx,
                PropolisUuid::from_untyped_uuid(vmm1.id),
                &vmm1.runtime().transition(VmmState::Stopping),
                Migrations {
                    migration_in: None,
                    migration_out: Some(&vmm1_migration_out),
                },
            )
            .await
            .expect("vmm1 state should update");
        let vmm2_migration_in = MigrationRuntimeState {
            migration_id: migration1.id,
            state: MigrationState::Completed,
            generation: Generation::new().0.next(),
            time_updated: Utc::now(),
        };
        vmm2_state = vmm2_state.transition(VmmState::Running);
        datastore
            .vmm_and_migration_update_runtime(
                &opctx,
                PropolisUuid::from_untyped_uuid(vmm2.id),
                &vmm2_state,
                Migrations {
                    migration_in: Some(&vmm2_migration_in),
                    migration_out: None,
                },
            )
            .await
            .expect("vmm2 state should update");

        let all_migrations = datastore
            .instance_list_migrations(
                &opctx,
                instance_id,
                &DataPageParams::max_page(),
            )
            .await
            .expect("must list migrations");
        assert_eq!(all_migrations.len(), 1);
        let db_migration1 = &all_migrations[0];
        assert_eq!(
            db_migration1.source_state,
            db::model::MigrationState::COMPLETED
        );
        assert_eq!(
            db_migration1.target_state,
            db::model::MigrationState::COMPLETED
        );
        assert_eq!(
            db_migration1.source_gen,
            Generation(Generation::new().0.next()),
        );
        assert_eq!(
            db_migration1.target_gen,
            Generation(Generation::new().0.next()),
        );

        // now, let's simulate a second migration, out of vmm2.
        let vmm3 = datastore
            .vmm_insert(
                &opctx,
                Vmm {
                    id: Uuid::new_v4(),
                    time_created: Utc::now(),
                    time_deleted: None,
                    instance_id: instance_id.into_untyped_uuid(),
                    sled_id: SledUuid::new_v4().into(),
                    propolis_ip: "10.1.9.69".parse().unwrap(),
                    propolis_port: 420.into(),
                    cpu_platform: VmmCpuPlatform::SledDefault,
                    virtual_platform: VmmVirtualPlatform::GenericV0P0,
                    time_state_updated: Utc::now(),
                    generation: Generation::new(),
                    state: db::model::VmmState::Running,
                    failure_reason: None,
                    stop_for_update_disposition_generation: None,
                },
            )
            .await
            .expect("VMM 2 should be inserted successfully!");

        let migration2 = datastore
            .migration_insert(
                &opctx,
                Migration::new(Uuid::new_v4(), instance_id, vmm2.id, vmm3.id),
            )
            .await
            .expect("migration 2 should be inserted successfully!");
        info!(
            &logctx.log,
            "pretending to migrate from vmm2 to vmm3";
            "vmm2" => ?vmm2,
            "vmm3" => ?vmm3,
            "migration" => ?migration2,
        );

        let vmm2_migration_out = MigrationRuntimeState {
            migration_id: migration2.id,
            state: MigrationState::Completed,
            generation: Generation::new().0.next(),
            time_updated: Utc::now(),
        };
        vmm2_state = vmm2_state.transition(VmmState::Destroyed);
        datastore
            .vmm_and_migration_update_runtime(
                &opctx,
                PropolisUuid::from_untyped_uuid(vmm2.id),
                &vmm2_state,
                Migrations {
                    migration_in: Some(&vmm2_migration_in),
                    migration_out: Some(&vmm2_migration_out),
                },
            )
            .await
            .expect("vmm2 state should update");

        let vmm3_migration_in = MigrationRuntimeState {
            migration_id: migration2.id,
            // Let's make this fail, just for fun...
            state: MigrationState::Failed,
            generation: Generation::new().0.next(),
            time_updated: Utc::now(),
        };
        datastore
            .vmm_and_migration_update_runtime(
                &opctx,
                PropolisUuid::from_untyped_uuid(vmm3.id),
                &vmm3.runtime().transition(VmmState::Running),
                Migrations {
                    migration_in: Some(&vmm3_migration_in),
                    migration_out: None,
                },
            )
            .await
            .expect("vmm3 state should update");

        let all_migrations = datastore
            .instance_list_migrations(
                &opctx,
                instance_id,
                &DataPageParams::max_page(),
            )
            .await
            .expect("must list migrations");
        assert_eq!(all_migrations.len(), 2);

        // the previous migration should not have closed.
        let new_db_migration1 = all_migrations
            .iter()
            .find(|m| m.id == migration1.id)
            .expect("query must include migration1");
        assert_eq!(new_db_migration1.source_state, db_migration1.source_state);
        assert_eq!(new_db_migration1.source_gen, db_migration1.source_gen);
        assert_eq!(
            db_migration1.time_source_updated,
            new_db_migration1.time_source_updated
        );
        assert_eq!(new_db_migration1.target_state, db_migration1.target_state);
        assert_eq!(new_db_migration1.target_gen, db_migration1.target_gen,);
        assert_eq!(
            new_db_migration1.time_target_updated,
            db_migration1.time_target_updated,
        );

        let db_migration2 = all_migrations
            .iter()
            .find(|m| m.id == migration2.id)
            .expect("query must include migration2");
        assert_eq!(
            db_migration2.source_state,
            db::model::MigrationState::COMPLETED
        );
        assert_eq!(
            db_migration2.target_state,
            db::model::MigrationState::FAILED
        );
        assert_eq!(
            db_migration2.source_gen,
            Generation(Generation::new().0.next()),
        );
        assert_eq!(
            db_migration2.target_gen,
            Generation(Generation::new().0.next()),
        );

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_vmm_bulk_mark_stop_for_update() {
        // Setup
        let logctx = dev::test_setup_log("test_vmm_bulk_mark_stop_for_update");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // The states from which a VMM can still be stopped for an update. Only
        // VMMs in these states should be marked by
        // `vmm_bulk_mark_stop_for_update`.
        let is_stoppable = |state: DbVmmState| {
            matches!(
                state,
                DbVmmState::Starting
                    | DbVmmState::Running
                    | DbVmmState::Rebooting
            )
        };

        // Insert a VMM in every possible state onto each of three sleds. All of
        // them start out unmarked (i.e. `stop_for_update_disposition_generation`
        // is NULL).
        let sled_a = SledUuid::new_v4();
        let sled_b = SledUuid::new_v4();
        let sled_c = SledUuid::new_v4();
        let mut vmms = Vec::new();
        for sled_id in [sled_a, sled_b, sled_c] {
            for &state in DbVmmState::ALL_STATES {
                // The `failure_reason_iff_failed` constraint requires that a
                // `Failed` VMM has a failure reason and that no other VMM does.
                let failure_reason = (state == DbVmmState::Failed)
                    .then_some(db::model::VmmFailureReason::FromSledAgent);
                let vmm = datastore
                    .vmm_insert(
                        &opctx,
                        Vmm {
                            id: Uuid::new_v4(),
                            time_created: Utc::now(),
                            time_deleted: None,
                            instance_id: Uuid::new_v4(),
                            sled_id: sled_id.into(),
                            propolis_ip: "10.1.9.32".parse().unwrap(),
                            propolis_port: 420.into(),
                            cpu_platform: VmmCpuPlatform::SledDefault,
                            virtual_platform: VmmVirtualPlatform::GenericV0P0,
                            time_state_updated: Utc::now(),
                            generation: Generation::new(),
                            state,
                            failure_reason,
                            stop_for_update_disposition_generation: None,
                        },
                    )
                    .await
                    .expect("VMM should be inserted successfully");
                vmms.push(vmm);
            }

            // A stoppable VMM that has been deleted. In practice, a VMM that is
            // deleted, wouldn't be in a `running` state. But we're forcing that
            // state here to ensure that even if it were `running`, it wouldn't
            // be marked by this method because `time_deleted` is not null.
            let deleted = datastore
                .vmm_insert(
                    &opctx,
                    Vmm {
                        id: Uuid::new_v4(),
                        time_created: Utc::now(),
                        time_deleted: Some(Utc::now()),
                        instance_id: Uuid::new_v4(),
                        sled_id: sled_id.into(),
                        propolis_ip: "10.1.9.32".parse().unwrap(),
                        propolis_port: 420.into(),
                        cpu_platform: VmmCpuPlatform::SledDefault,
                        virtual_platform: VmmVirtualPlatform::GenericV0P0,
                        time_state_updated: Utc::now(),
                        generation: Generation::new(),
                        state: DbVmmState::Running,
                        failure_reason: None,
                        stop_for_update_disposition_generation: None,
                    },
                )
                .await
                .expect("deleted VMM should be inserted successfully");
            vmms.push(deleted);
        }
        let stoppable_per_sled = vmms
            .iter()
            .filter(|v| v.time_deleted.is_none() && is_stoppable(v.state))
            .count()
            / 3;
        assert_eq!(stoppable_per_sled, 3);

        // Fetches every VMM row, including deleted VMMs (unlike `vmm_fetch`,
        // which skips them).
        async fn fetch_all(datastore: &DataStore) -> HashMap<Uuid, Vmm> {
            dsl::vmm
                // A filter is required to avoid the full-table-scan guard
                // enabled in tests.
                .filter(dsl::id.ne(Uuid::nil()))
                .select(Vmm::as_select())
                .load_async(
                    &*datastore.pool_connection_for_tests().await.unwrap(),
                )
                .await
                .expect("VMMs should be listed")
                .into_iter()
                .map(|vmm| (vmm.id, vmm))
                .collect()
        }

        // Asserts that every fetched VMM row matches the expected row.
        fn assert_rows(
            actual: &HashMap<Uuid, Vmm>,
            expected: &HashMap<Uuid, Vmm>,
        ) {
            assert_eq!(actual.len(), expected.len());
            for (id, want) in expected {
                assert_eq!(
                    actual[id],
                    *want,
                    "VMM {} on sled {} in state {:?} changed unexpectedly",
                    id,
                    want.sled_id(),
                    want.state,
                );
            }
        }

        // Initially every VMM is unmarked, so the expected rows are exactly the
        // rows we inserted.
        let gen1 = UpdateDispositionGeneration::from(1);
        let gen2 = UpdateDispositionGeneration::from(2);
        let blueprint_id = BlueprintUuid::new_v4();
        let mut expected: HashMap<Uuid, Vmm> =
            vmms.iter().map(|vmm| (vmm.id, vmm.clone())).collect();

        let actual = fetch_all(datastore).await;
        assert_rows(&actual, &expected);

        datastore
            .rendezvous_sled_bp_availability_write(
                opctx,
                blueprint_id,
                IdOrdMap::from_iter_unique([
                    SledBlueprintAvailabilityInput {
                        sled_id: sled_a,
                        state: SledBpAvailabilityState::Active {
                            availability: ActiveSledBpAvailability::Unavailable,
                            update_disposition_generation: gen1,
                        },
                    },
                    SledBlueprintAvailabilityInput {
                        sled_id: sled_b,
                        state: SledBpAvailabilityState::Active {
                            availability: ActiveSledBpAvailability::Unavailable,
                            update_disposition_generation: gen2,
                        },
                    },
                    SledBlueprintAvailabilityInput {
                        sled_id: sled_c,
                        state: SledBpAvailabilityState::Active {
                            availability: ActiveSledBpAvailability::Available,
                            update_disposition_generation: gen1,
                        },
                    },
                ])
                .expect("sled inputs are unique"),
            )
            .await
            .expect("sled availability should be written");

        // Sleds A and B are both evacuating (`unavailable`), at different
        // generations, and sled C is available. In a single pass the stoppable
        // VMMs on both sled A and sled B should be marked, each at their own
        // sled's generation, regardless of which generation that is.
        let marked = datastore
            .vmm_bulk_mark_stop_for_update(&opctx)
            .await
            .expect("bulk mark should succeed");
        assert_eq!(
            marked.vmms_marked, 6,
            "the 3 stoppable VMMs on each of sleds A and B should be marked"
        );
        assert_eq!(marked.batches, 1);
        assert_eq!(marked.batch_size, SQL_BATCH_SIZE);
        for vmm in expected.values_mut() {
            if vmm.time_deleted.is_none()
                && vmm.sled_id() == sled_a
                && is_stoppable(vmm.state)
            {
                vmm.stop_for_update_disposition_generation = Some(gen1.into());
            }
            if vmm.time_deleted.is_none()
                && vmm.sled_id() == sled_b
                && is_stoppable(vmm.state)
            {
                vmm.stop_for_update_disposition_generation = Some(gen2.into());
            }
        }

        // There should be 30 unmarked rows. 8 unstoppable VMMs on each of
        // sleds A and B, all 11 on sled C, plus the 3 deleted VMMs.
        //
        // Note: adding a new VMM state which should not be marked to stop for
        // sled evacuation should increment this value by 3 (1 state * 3 sleds).
        const N_UNMARKED_VMMS: usize = 30;
        let actual = fetch_all(datastore).await;
        assert_rows(&actual, &expected);
        assert_eq!(
            actual
                .values()
                .filter(|v| v.stop_for_update_disposition_generation.is_none())
                .count(),
            N_UNMARKED_VMMS,
            "all rows other than sleds A and B's stoppable VMMs remain unmarked"
        );

        // Nothing has changed so running again should make no changes
        let marked_again = datastore
            .vmm_bulk_mark_stop_for_update(&opctx)
            .await
            .expect("re-running the bulk mark should succeed");
        assert_eq!(marked_again.vmms_marked, 0);
        assert_eq!(marked_again.batches, 0);
        assert_eq!(marked_again.batch_size, SQL_BATCH_SIZE);
        let actual = fetch_all(datastore).await;
        assert_rows(&actual, &expected);
        assert_eq!(
            actual
                .values()
                .filter(|v| v.stop_for_update_disposition_generation.is_none())
                .count(),
            N_UNMARKED_VMMS,
        );

        // Now sled C evacuates too, moving from generation 1 to generation 2.
        datastore
            .rendezvous_sled_bp_availability_write(
                opctx,
                blueprint_id,
                IdOrdMap::from_iter_unique([SledBlueprintAvailabilityInput {
                    sled_id: sled_c,
                    state: SledBpAvailabilityState::Active {
                        availability: ActiveSledBpAvailability::Unavailable,
                        update_disposition_generation: gen2,
                    },
                }])
                .expect("sled inputs are unique"),
            )
            .await
            .expect("sled availability should be written");

        // Run again. Only sled C's stoppable VMMs should change.
        let marked_c = datastore
            .vmm_bulk_mark_stop_for_update(&opctx)
            .await
            .expect("bulk mark for sled C should succeed");
        assert_eq!(
            marked_c.vmms_marked, 3,
            "only the 4 stoppable VMMs on sled C should be marked"
        );
        assert_eq!(marked_c.batches, 1);
        assert_eq!(marked_c.batch_size, SQL_BATCH_SIZE);
        for vmm in expected.values_mut() {
            if vmm.time_deleted.is_none()
                && vmm.sled_id() == sled_c
                && is_stoppable(vmm.state)
            {
                vmm.stop_for_update_disposition_generation = Some(gen2.into());
            }
        }

        let actual = fetch_all(datastore).await;
        assert_rows(&actual, &expected);
        let gen1_count = actual
            .values()
            .filter(|v| {
                v.stop_for_update_disposition_generation == Some(gen1.into())
            })
            .count();
        let gen2_count = actual
            .values()
            .filter(|v| {
                v.stop_for_update_disposition_generation == Some(gen2.into())
            })
            .count();
        let null_count = actual
            .values()
            .filter(|v| v.stop_for_update_disposition_generation.is_none())
            .count();
        assert_eq!(gen1_count, 3, "sled A's marked VMMs are unchanged");
        assert_eq!(
            gen2_count, 6,
            "sled B's marked VMMs are unchanged and sled C's are newly marked"
        );
        assert_eq!(
            null_count, 27,
            "the unstoppable and deleted VMMs remain unmarked"
        );

        // Sled A finishes evacuating and becomes available again. Sled A's
        // original VMMs should stay marked at their original generation.
        datastore
            .rendezvous_sled_bp_availability_write(
                opctx,
                blueprint_id,
                IdOrdMap::from_iter_unique([SledBlueprintAvailabilityInput {
                    sled_id: sled_a,
                    state: SledBpAvailabilityState::Active {
                        availability: ActiveSledBpAvailability::Available,
                        update_disposition_generation:
                            UpdateDispositionGeneration::from(3),
                    },
                }])
                .expect("sled inputs are unique"),
            )
            .await
            .expect("sled availability should be written");

        let marked = datastore
            .vmm_bulk_mark_stop_for_update(&opctx)
            .await
            .expect("bulk mark should succeed");
        assert_eq!(
            marked.vmms_marked, 0,
            "no VMMs should be marked while sled A is available"
        );
        assert_eq!(marked.batches, 0);
        assert_eq!(marked.batch_size, SQL_BATCH_SIZE);
        let actual = fetch_all(datastore).await;
        assert_rows(&actual, &expected);

        // Sled A evacuates again at a higher generation. It has no new VMMs.
        // Its already-marked VMMs are skipped, so they keep their original
        // generation rather than the new one the sled has.
        datastore
            .rendezvous_sled_bp_availability_write(
                opctx,
                blueprint_id,
                IdOrdMap::from_iter_unique([SledBlueprintAvailabilityInput {
                    sled_id: sled_a,
                    state: SledBpAvailabilityState::Active {
                        availability: ActiveSledBpAvailability::Unavailable,
                        update_disposition_generation:
                            UpdateDispositionGeneration::from(4),
                    },
                }])
                .expect("sled inputs are unique"),
            )
            .await
            .expect("sled availability should be written");

        let marked = datastore
            .vmm_bulk_mark_stop_for_update(&opctx)
            .await
            .expect("bulk mark should succeed");
        assert_eq!(
            marked.vmms_marked, 0,
            "sled A's VMMs are already marked, nothing new should be marked"
        );
        assert_eq!(marked.batches, 0);
        assert_eq!(marked.batch_size, SQL_BATCH_SIZE);
        let actual = fetch_all(datastore).await;
        assert_rows(&actual, &expected);

        let sled_a_marked: Vec<_> = actual
            .values()
            .filter(|v| {
                v.sled_id() == sled_a
                    && v.time_deleted.is_none()
                    && is_stoppable(v.state)
            })
            .collect();

        // We have the same marked VMMs, nothing has changed
        assert_eq!(sled_a_marked.len(), 3);
        for vmm in sled_a_marked {
            assert_eq!(
                vmm.stop_for_update_disposition_generation,
                Some(gen1.into()),
                "sled A VMM {} in state {:?} should keep its original generation",
                vmm.id,
                vmm.state,
            );
        }

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_vmm_bulk_mark_stop_for_update_drains_multiple_batches() {
        let logctx = dev::test_setup_log(
            "test_vmm_bulk_mark_stop_for_update_drains_multiple_batches",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let sled_id = SledUuid::new_v4();

        // Seed more than one batch of eligible VMMs so the method must loop over
        // multiple batches.
        let vmm_count = usize::try_from(SQL_BATCH_SIZE.get()).unwrap() + 1;
        let vmms: Vec<Vmm> = (0..vmm_count)
            .map(|_| Vmm {
                id: Uuid::new_v4(),
                time_created: Utc::now(),
                time_deleted: None,
                instance_id: Uuid::new_v4(),
                sled_id: sled_id.into(),
                propolis_ip: "10.1.9.32".parse().unwrap(),
                propolis_port: 420.into(),
                cpu_platform: VmmCpuPlatform::SledDefault,
                virtual_platform: VmmVirtualPlatform::GenericV0P0,
                time_state_updated: Utc::now(),
                generation: Generation::new(),
                state: DbVmmState::Running,
                failure_reason: None,
                stop_for_update_disposition_generation: None,
            })
            .collect();
        diesel::insert_into(dsl::vmm)
            .values(vmms)
            .execute_async(
                &*datastore.pool_connection_for_tests().await.unwrap(),
            )
            .await
            .expect("bulk insert VMMs");

        datastore
            .rendezvous_sled_bp_availability_write(
                opctx,
                BlueprintUuid::new_v4(),
                IdOrdMap::from_iter_unique([SledBlueprintAvailabilityInput {
                    sled_id,
                    state: SledBpAvailabilityState::Active {
                        availability: ActiveSledBpAvailability::Unavailable,
                        update_disposition_generation:
                            UpdateDispositionGeneration::from(1),
                    },
                }])
                .expect("sled inputs are unique"),
            )
            .await
            .expect("sled availability should be written");

        // The number of marked VMMs is the same as the initial amount of VMMs that
        // were inserted
        let marked = datastore
            .vmm_bulk_mark_stop_for_update(opctx)
            .await
            .expect("bulk mark should succeed");
        assert_eq!(marked.vmms_marked, vmm_count);
        assert_eq!(marked.batches, 2);
        assert_eq!(marked.batch_size, SQL_BATCH_SIZE);

        // If we run again no rows should be marked
        let marked = datastore
            .vmm_bulk_mark_stop_for_update(opctx)
            .await
            .expect("bulk mark should succeed");
        assert_eq!(marked.vmms_marked, 0);
        assert_eq!(marked.batches, 0);
        assert_eq!(marked.batch_size, SQL_BATCH_SIZE);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_vmm_list_stoppable_for_update_by_sled_id() {
        // Setup
        let logctx = dev::test_setup_log(
            "test_vmm_list_stoppable_for_update_by_sled_id",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Create a test project to host all our fake instances.
        let (authz_project, _) = datastore
            .project_create(
                &opctx,
                Project::new_with_id(
                    ProjectUuid::new_v4(),
                    DEFAULT_SILO_ID,
                    ProjectCreate {
                        identity: IdentityMetadataCreateParams {
                            name: "test-project".parse().unwrap(),
                            description: "".into(),
                        },
                        defaults: None,
                    },
                ),
            )
            .await
            .expect("created project");

        // For each stoppable VMM we insert, pick a different shutdown policy
        // and record the choice to check below.
        let mut shutdown_policy_iter = iter::once(
            InstanceShutdownPolicy::HardOff,
        )
        .chain((100_u64..).step_by(100).map(|n| {
            let timeout_secs = n.try_into().expect("these are valid timeouts");
            InstanceShutdownPolicy::PowerButton { timeout_secs }
        }));
        let mut expected_shutdown_policies =
            BTreeMap::<Uuid, InstanceShutdownPolicy>::new();

        // Insert 2 VMMs (one marked to stop, one not) in each state per sled
        // (2 in-service and 1 expunged). Each VMM also gets an associated
        // instance, required by `vmm_list_stoppable_for_update_by_sled_id`'s
        // join against the instance table to look up the shutdown policy.
        let generation = UpdateDispositionGeneration::from(1);
        let sled_a = SledUuid::new_v4();
        let sled_b = SledUuid::new_v4();
        let sled_expunged = SledUuid::new_v4();
        let mut vmms = Vec::new();

        // Do we expect a given VMM to be stoppable (i.e., listed by
        // `vmm_list_stoppable_for_update_by_sled_id()`)? That requires:
        //
        // 1. It has been marked to be stopped
        // 2. It's not on the sled we're marking expunged
        // 3. Its state is stoppable
        let is_stoppable = |vmm: &Vmm| {
            vmm.stop_for_update_disposition_generation.is_some()
                && vmm.sled_id() != sled_expunged
                && matches!(
                    vmm.state,
                    DbVmmState::Starting
                        | DbVmmState::Running
                        | DbVmmState::Rebooting
                )
        };

        for sled_id in [sled_a, sled_b, sled_expunged] {
            // The query only returns VMMs on in-service sleds. We store the
            // three sleds in the db.
            sled_upsert_expect_written(
                datastore,
                SledUpdateBuilder::new().sled_id(sled_id).build(),
            )
            .await;

            // New sleds are in-service by default. We expunge one of them to
            // test that no VMMs from that sled are returned.
            if sled_id == sled_expunged {
                let (.., authz_sled) = LookupPath::new(&opctx, datastore)
                    .sled_id(sled_id)
                    .lookup_for(authz::Action::Modify)
                    .await
                    .expect("sled should exist");
                datastore
                    .sled_set_policy_to_expunged(&opctx, &authz_sled)
                    .await
                    .expect("sled should be expunged");
            }

            for &state in DbVmmState::ALL_STATES {
                for marker in [Some(generation), None] {
                    let instance_id = InstanceUuid::new_v4();
                    let failure_reason = (state == DbVmmState::Failed)
                        .then_some(db::model::VmmFailureReason::FromSledAgent);
                    let vmm = Vmm {
                        id: Uuid::new_v4(),
                        time_created: Utc::now(),
                        time_deleted: None,
                        instance_id: instance_id.into_untyped_uuid(),
                        sled_id: sled_id.into(),
                        propolis_ip: "10.1.9.32".parse().unwrap(),
                        propolis_port: 420.into(),
                        cpu_platform: VmmCpuPlatform::SledDefault,
                        virtual_platform: VmmVirtualPlatform::GenericV0P0,
                        time_state_updated: Utc::now(),
                        generation: Generation::new(),
                        state,
                        failure_reason,
                        stop_for_update_disposition_generation: marker
                            .map(Into::into),
                    };

                    // If this VMM is stoppable, pick a unique shutdown policy
                    // from our iterator and record the choice for our assertion
                    // later. Otherwise, pick an arbitrary policy.
                    let shutdown_policy = if is_stoppable(&vmm) {
                        let policy = shutdown_policy_iter
                            .next()
                            .expect("iter is effectively infinite");
                        expected_shutdown_policies.insert(vmm.id, policy);
                        policy
                    } else {
                        InstanceShutdownPolicy::HardOff
                    };

                    datastore.project_create_instance(
                        &opctx,
                        &authz_project,
                        Instance::new(
                            instance_id,
                            authz_project.id(),
                            &InstanceCreate {
                                identity: IdentityMetadataCreateParams {
                                    name: format!("instance-{}", vmm.id)
                                        .parse()
                                        .unwrap(),
                                    description: "".into(),
                                },
                                ncpus: 2i64.try_into().unwrap(),
                                memory: ByteCount::from_gibibytes_u32(16),
                                hostname: "myhostname".try_into().unwrap(),
                                user_data: Vec::new(),
                                network_interfaces:
                                    InstanceNetworkInterfaceAttachment::None,
                                external_ips: Vec::new(),
                                disks: Vec::new(),
                                boot_disk: None,
                                cpu_platform: None,
                                virtual_platform: InstanceVirtualPlatform::GenericV0Latest,
                                ssh_public_keys: None,
                                start: false,
                                auto_restart_policy: Default::default(),
                                anti_affinity_groups: Vec::new(),
                                multicast_groups: Vec::new(),
                                enable_jumbo_frames: false,
                                stop_timeout_seconds: shutdown_policy.into(),
                            },
                        ),
                    )
                    .await
                    .expect("instance created successfully");

                    let vmm = datastore
                        .vmm_insert(&opctx, vmm)
                        .await
                        .expect("VMM should be inserted successfully");
                    vmms.push(vmm);
                }
            }
        }

        // There should be 66 VMM rows. 2 VMMs (one marked, one not) per state
        // per sled
        //
        // Note: this assertion will fail if you add a new VMM state.
        let row_count: i64 = dsl::vmm
            // Add a filter to ensure there is no full table scan
            .filter(dsl::id.ne(Uuid::nil()))
            .count()
            .get_result_async(&*conn)
            .await
            .expect("VMMs should be counted");
        assert_eq!(row_count, 66);

        // Check there are 6 stoppable VMMs (3 per in-service sled).
        let expected_ids: BTreeSet<Uuid> =
            expected_shutdown_policies.keys().copied().collect();
        assert_eq!(expected_ids.len(), 6);

        // Check the retrieved ids for stoppable VMMs are the same as the
        // expected ones
        let listed = datastore
            .vmm_list_stoppable_for_update_by_sled_id(
                &opctx,
                &DataPageParams::max_page(),
            )
            .await
            .expect("marked VMMs should be listed");
        assert_eq!(listed.len(), expected_ids.len());
        let listed_ids: BTreeSet<Uuid> =
            listed.iter().map(|stoppable_vmm| stoppable_vmm.vmm.id).collect();
        assert_eq!(listed_ids, expected_ids);
        let listed_shutdown_policies: BTreeMap<Uuid, InstanceShutdownPolicy> =
            listed
                .iter()
                .map(|stoppable_vmm| {
                    (stoppable_vmm.vmm.id, stoppable_vmm.shutdown_policy)
                })
                .collect();
        assert_eq!(listed_shutdown_policies, expected_shutdown_policies);

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    async fn mark_failed_no_such_instance(
        opctx: &OpContext,
        datastore: &DataStore,
        vmm_id: PropolisUuid,
    ) -> Vmm {
        let vmm =
            datastore.vmm_fetch(opctx, &vmm_id).await.expect("fetched VMM");
        let failed_runtime = vmm
            .runtime()
            .transition(VmmState::Failed(VmmFailureReason::NoSuchInstance));
        let updated = datastore
            .vmm_update_runtime(&vmm_id, &failed_runtime)
            .await
            .expect("VMM should be marked failed");
        assert!(updated, "VMM should have been updated to Failed");
        let failed_vmm =
            datastore.vmm_fetch(opctx, &vmm_id).await.expect("fetched VMM");
        assert_eq!(failed_vmm.state, db::model::VmmState::Failed);
        assert_eq!(
            failed_vmm.failure_reason,
            Some(db::model::VmmFailureReason::NoSuchInstance)
        );
        failed_vmm
    }

    async fn assert_vmm_transitioned(
        opctx: &OpContext,
        datastore: &DataStore,
        prev: &Vmm,
        expected_state: db::model::VmmState,
        expected_failure_reason: Option<db::model::VmmFailureReason>,
    ) -> Vmm {
        let vmm_id = PropolisUuid::from_untyped_uuid(prev.id);
        let vmm =
            datastore.vmm_fetch(opctx, &vmm_id).await.expect("fetched VMM");
        assert_eq!(vmm.state, expected_state);
        assert_eq!(vmm.failure_reason, expected_failure_reason);
        assert_eq!(vmm.generation, Generation(prev.generation.0.next()));
        vmm
    }

    #[tokio::test]
    async fn test_vmm_mark_saga_unwound_after_failure() {
        let logctx =
            dev::test_setup_log("test_vmm_mark_saga_unwound_after_failure");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let vmm_id = create_vmm_for_instance(
            &opctx,
            &datastore,
            InstanceUuid::new_v4(),
            SledUuid::new_v4(),
        )
        .await;

        // Reproduce a race where Sled Agent reports NoSuchInstance for a VMM
        // that a start saga is unwinding.
        let failed_vmm =
            mark_failed_no_such_instance(&opctx, &datastore, vmm_id).await;

        let updated = datastore
            .vmm_mark_saga_unwound(&opctx, &vmm_id)
            .await
            .expect("failed VMM should be marked saga-unwound");
        assert_eq!(
            updated,
            MarkSagaUnwoundOutcome::StateChanged {
                new_state: DbVmmState::SagaUnwound
            },
            "VMM should have been updated to SagaUnwound"
        );
        let unwound_vmm = assert_vmm_transitioned(
            &opctx,
            &datastore,
            &failed_vmm,
            db::model::VmmState::SagaUnwound,
            Some(db::model::VmmFailureReason::NoSuchInstance),
        )
        .await;

        // Steno may replay the undo action on recovery, so a second call must
        // idempotently succeed.
        let updated = datastore
            .vmm_mark_saga_unwound(&opctx, &vmm_id)
            .await
            .expect("saga-unwound VMM should be marked saga-unwound again");
        assert_eq!(
            updated,
            MarkSagaUnwoundOutcome::StateChangeNotNeeded {
                current_state: DbVmmState::SagaUnwound
            },
            "VMM should already be SagaUnwound",
        );
        let current = datastore
            .vmm_fetch(&opctx, &vmm_id)
            .await
            .expect("vmm must still be fetchable");
        assert_eq!(
            current.state,
            DbVmmState::SagaUnwound,
            "vmm state should still be SagaUnwound"
        );
        assert_eq!(
            current.generation, unwound_vmm.generation,
            "generation does not need to be advanced if the state did not change"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_vmm_update_runtime_from_failed() {
        let logctx = dev::test_setup_log("test_vmm_update_runtime_from_failed");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        async fn insert_failed_vmm(
            opctx: &OpContext,
            datastore: &DataStore,
        ) -> Vmm {
            let vmm_id = create_vmm_for_instance(
                opctx,
                datastore,
                InstanceUuid::new_v4(),
                SledUuid::new_v4(),
            )
            .await;
            mark_failed_no_such_instance(opctx, datastore, vmm_id).await
        }

        // A Sled Agent report with a newer generation can move a Failed VMM to
        // a non-Failed state. Both vmm_update_runtime and
        // vmm_and_migration_update_runtime should succeed and retain the
        // failure reason.
        let failed_vmm = insert_failed_vmm(&opctx, &datastore).await;
        let updated = datastore
            .vmm_update_runtime(
                &PropolisUuid::from_untyped_uuid(failed_vmm.id),
                &failed_vmm.runtime().transition(VmmState::Destroyed),
            )
            .await
            .expect("failed VMM should be updated to Destroyed");
        assert!(updated, "VMM should have been updated to Destroyed");
        assert_vmm_transitioned(
            &opctx,
            &datastore,
            &failed_vmm,
            db::model::VmmState::Destroyed,
            Some(db::model::VmmFailureReason::NoSuchInstance),
        )
        .await;

        let failed_vmm = insert_failed_vmm(&opctx, &datastore).await;
        let result = datastore
            .vmm_and_migration_update_runtime(
                &opctx,
                PropolisUuid::from_untyped_uuid(failed_vmm.id),
                &failed_vmm.runtime().transition(VmmState::Destroyed),
                Migrations { migration_in: None, migration_out: None },
            )
            .await
            .expect("failed VMM should be updated to Destroyed");
        assert_eq!(result.vmm.state, db::model::VmmState::Destroyed);
        assert!(
            result.vmm_updated,
            "VMM should have been updated to Destroyed"
        );
        assert!(!result.migration_in_updated);
        assert!(!result.migration_out_updated);
        assert_vmm_transitioned(
            &opctx,
            &datastore,
            &failed_vmm,
            db::model::VmmState::Destroyed,
            Some(db::model::VmmFailureReason::NoSuchInstance),
        )
        .await;

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
