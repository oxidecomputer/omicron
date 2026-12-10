// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::DataStore;
use super::SQL_BATCH_SIZE;
use super::ValidateTransition;
use super::sled::TransitionError;
use crate::authz;
use crate::authz::ApiResource;
use crate::context::OpContext;
use crate::db::datastore::RunnableQuery;
use crate::db::model::Sled;
use crate::db::model::to_db_typed_uuid;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use crate::db::pagination::paginated_multicolumn;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::DateTime;
use chrono::Utc;
use diesel::dsl::And;
use diesel::dsl::NotEq;
use diesel::prelude::*;
use diesel::result::Error as DieselError;
use iddqd::IdOrdMap;
use iddqd::id_ord_map;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_lookup::LookupPath;
use nexus_db_model::DbSledExpungeRequestState;
use nexus_db_model::DbTypedGeneration;
use nexus_db_model::HwBaseboardId;
use nexus_db_model::SledExpungeRequest as DbSledExpungeRequest;
use nexus_db_model::SledExpungeRequestChanges;
use nexus_db_schema::schema::hw_baseboard_id;
use nexus_db_schema::schema::sled_expunge_request::dsl;
use nexus_types::external_api::sled::DEFAULT_MAX_CRUCIBLE_RESOURCES;
use nexus_types::external_api::sled::SledExpungeLimitOverrides;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::identity::Asset;
use nexus_types::sled_expunge::FinishedSledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeAbortKind;
use nexus_types::sled_expunge::SledExpungeCreationPresence;
use nexus_types::sled_expunge::SledExpungePowerOffOutcome;
use nexus_types::sled_expunge::SledExpungeRecordedCubby;
use nexus_types::sled_expunge::SledExpungeRefusal;
use nexus_types::sled_expunge::SledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeRequestCreateError;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use nexus_types::sled_expunge::SledExpungeRequestTransition;
use nexus_types::sled_expunge::check_sled_expunge_serial_acknowledged;
use nexus_types::sled_expunge::is_sled_expungeable;
use nexus_types::trust_quorum::ProposedTrustQuorumConfig;
use nexus_types::trust_quorum::RemoveSledError;
use nexus_types::trust_quorum::SledTqRemovalStatus;
use nexus_types::trust_quorum::TrustQuorumConfig;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::now_db_precision;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeSet;
use std::num::NonZeroU32;
use trust_quorum_types::membership::TrustQuorumMembersError;
use uuid::Uuid;

/// The result of [`DataStore::sled_expunge_request_create`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum SledExpungeRequestCreateOutcome {
    /// The request was successfully created.
    Created {
        /// The request that was created.
        request: SledExpungeRequest,
        /// The removal configuration to send to the TQ coordinator.
        removal_config: Box<TrustQuorumConfig>,
    },
    /// The sled already had an unfinished request, which is returned
    /// unchanged.
    Existing {
        /// The existing request.
        request: SledExpungeRequest,
    },
}

/// The result of [`DataStore::sled_expunge_request_to_powering_off`],
/// [`DataStore::sled_expunge_request_to_expunging`],
/// [`DataStore::sled_expunge_request_record_sp_slot`],
/// [`DataStore::sled_expunge_request_set_last_error`],
/// [`DataStore::sled_expunge_request_abort`], or
/// [`DataStore::sled_expunge_request_record_invariant_violation`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum SledExpungeRequestUpdateOutcome {
    /// The request was successfully updated.
    Updated { request: SledExpungeRequest },
    /// The data was stale -- likely updated by a different Nexus.
    Stale { current: SledExpungeRequest },
}

/// The result of [`DataStore::sled_expunge_request_tq_removal_status`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum SledTqRemovalStatusOutcome {
    /// The TQ removal is in progress or has completed.
    Status(SledTqRemovalStatus),
    /// The TQ removal configuration is missing. This is an invariant violation.
    RemovalConfigMissing,
}

/// The result of creation checks that don't need to know the location of the
/// sled.
#[derive(Clone, Debug)]
pub enum SledExpungeValidation {
    /// The sled already has an unfinished request.
    Existing(SledExpungeRequest),
    /// The sled passed all validation checks, and its location can now be
    /// determined.
    Proceed { sled: Sled },
}

/// The result of [`DataStore::sled_expunge_request_complete`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum SledExpungeRequestCompleteOutcome {
    /// The request was completed.
    Completed,
    /// The sled was expunged by some other path, such as `omdb nexus sled
    /// expunge`, while the request was in progress. This is an invariant
    /// violation.
    SledAlreadyExpunged,
    /// The request was stale, so nothing was written.
    Stale { current: Box<SledExpungeRequest> },
}

/// Why [`DataStore::sled_expunge_request_complete`] stopped.
#[derive(Debug)]
enum CompleteRollbackReason {
    Stale,
    SledAlreadyExpunged,
    Error(Error),
}

impl DataStore {
    /// Retrieves a single sled expunge request by its UUID.
    pub async fn sled_expunge_request_get(
        &self,
        opctx: &OpContext,
        id: SledExpungeRequestUuid,
    ) -> LookupResult<SledExpungeRequest> {
        let (.., request) = LookupPath::new(opctx, self)
            .sled_expunge_request(id)
            .fetch()
            .await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let baseboards =
            load_baseboards_conn(&conn, std::slice::from_ref(&request))
                .await
                .map_err(|error| {
                public_error_from_diesel(error, ErrorHandler::Server)
            })?;
        request.into_sled_expunge_request(&baseboards)
    }

    /// Lists a page of sled expunge requests.
    ///
    /// Used by the external API.
    pub async fn sled_expunge_request_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, (DateTime<Utc>, Uuid)>,
    ) -> ListResultVec<SledExpungeRequest> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let rows = paginated_multicolumn(
            dsl::sled_expunge_request,
            (dsl::time_created, dsl::id),
            pagparams,
        )
        .select(DbSledExpungeRequest::as_select())
        .load_async(&*conn)
        .await
        .map_err(|error| {
            public_error_from_diesel(error, ErrorHandler::Server)
        })?;
        let baseboards =
            load_baseboards_conn(&conn, &rows).await.map_err(|error| {
                public_error_from_diesel(error, ErrorHandler::Server)
            })?;
        rows.into_iter()
            .map(|row| row.into_sled_expunge_request(&baseboards))
            .collect()
    }

    /// Lists all sled expunge requests.
    ///
    /// Requests are returned in order of creation.
    ///
    /// The read is paginated and not inside a transaction so it isn't
    /// necessarily a consistent snapshot. This is fine because every write to a
    /// request is a compare-and-swap on the generation number.
    pub async fn sled_expunge_request_list_batched(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<SledExpungeRequest> {
        self.sled_expunge_request_list_with_batch_size(opctx, SQL_BATCH_SIZE)
            .await
    }

    async fn sled_expunge_request_list_with_batch_size(
        &self,
        opctx: &OpContext,
        batch_size: NonZeroU32,
    ) -> ListResultVec<SledExpungeRequest> {
        opctx.check_complex_operations_allowed()?;
        let mut requests = Vec::new();
        let mut paginator =
            Paginator::new(batch_size, dropshot::PaginationOrder::Ascending);
        while let Some(p) = paginator.next() {
            let batch = self
                .sled_expunge_request_list(opctx, &p.current_pagparams())
                .await?;
            paginator =
                p.found_batch(&batch, &|request: &SledExpungeRequest| {
                    (request.time_created, request.id.into_untyped_uuid())
                });
            requests.extend(batch);
        }
        Ok(requests)
    }

    /// Lists every unfinished sled expunge request for the `sled_expunge`
    /// background task.
    ///
    /// Requests are returned in order of creation.
    ///
    /// The read is paginated and not inside a transaction so it isn't
    /// necessarily a consistent snapshot. This is fine because every write
    /// to a request is a compare-and-swap on the generation number.
    pub async fn sled_expunge_request_list_unfinished_batched(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<SledExpungeRequest> {
        self.sled_expunge_request_list_unfinished_with_batch_size(
            opctx,
            SQL_BATCH_SIZE,
        )
        .await
    }

    async fn sled_expunge_request_list_unfinished_with_batch_size(
        &self,
        opctx: &OpContext,
        batch_size: NonZeroU32,
    ) -> ListResultVec<SledExpungeRequest> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        opctx.check_complex_operations_allowed()?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let mut requests = Vec::new();
        let mut seen = BTreeSet::new();
        let mut paginator =
            Paginator::new(batch_size, dropshot::PaginationOrder::Ascending);
        while let Some(p) = paginator.next() {
            let batch = Self::sled_expunge_request_list_unfinished_query(
                &p.current_pagparams(),
            )
            .load_async(&*conn)
            .await
            .map_err(|error| {
                public_error_from_diesel(error, ErrorHandler::Server)
            })?;
            paginator =
                p.found_batch(&batch, &|request: &DbSledExpungeRequest| {
                    request.sled_id.into_untyped_uuid()
                });
            let baseboards =
                load_baseboards_conn(&conn, &batch).await.map_err(|error| {
                    public_error_from_diesel(error, ErrorHandler::Server)
                })?;
            for row in batch {
                let request = row.into_sled_expunge_request(&baseboards)?;
                if !seen.insert(request.id) {
                    return Err(Error::internal_error(format!(
                        "listing unfinished sled expunge requests returned \
                         request {} more than once (UNIQUE constraint violated?!)",
                        request.id,
                    )));
                }
                requests.push(request);
            }
        }
        // We've paginated by sled ID but returning requests in order of
        // creation is more helpful (particular for omdb).
        requests.sort_by_key(|request| (request.time_created, request.id));
        Ok(requests)
    }

    fn sled_expunge_request_list_unfinished_query(
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> impl RunnableQuery<DbSledExpungeRequest> + use<> {
        paginated(
            dsl::sled_expunge_request,
            // There's a unique index on sled IDs contingent on unfinished
            // requests.
            dsl::sled_id,
            pagparams,
        )
        .filter(unfinished_state())
        .select(DbSledExpungeRequest::as_select())
    }

    /// Runs the creation checks that don't need to know where the sled is.
    ///
    /// The caller runs these before it reads inventory.
    /// `sled_expunge_request_create` runs them again, other than the checks
    /// performed by [`Self::sled_expunge_check_limits`].
    pub async fn sled_expunge_request_validate(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
        authz_tq: &authz::TrustQuorumConfig,
        acknowledged_serial: &str,
        override_limits: &SledExpungeLimitOverrides,
    ) -> Result<SledExpungeValidation, SledExpungeRequestCreateError> {
        // TODO: This structure is a holdover from when the plan was to
        // synchronously do a live MGS scan. We only do an inventory check now
        // so we may be able to simplify this. See
        // https://github.com/oxidecomputer/omicron/issues/12065.
        opctx
            .authorize(authz::Action::Modify, authz_sled)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        opctx
            .authorize(authz::Action::Modify, authz_tq)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        let conn = self
            .pool_connection_authorized(opctx)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;

        let err = OptionalError::new();
        let validation = Self::sled_expunge_request_validate_conn(
            &conn,
            authz_sled,
            acknowledged_serial,
            &err,
        )
        .await
        .map_err(|error| match err.take() {
            Some(error) => error,
            None => SledExpungeRequestCreateError::Other(
                public_error_from_diesel(error, ErrorHandler::Server),
            ),
        })?;

        match &validation {
            SledExpungeValidation::Existing(_) => {}
            SledExpungeValidation::Proceed { sled: _ } => {
                // The Crucible limit is checked only here (and not again inside
                // sled_expunge_request_create's transaction) because the limit
                // is a coarse margin, and counting regions in that transaction
                // would contend with region allocation.
                self.sled_expunge_check_limits(
                    opctx,
                    authz_sled.id(),
                    override_limits,
                )
                .await?;
            }
        }

        Ok(validation)
    }

    /// Creates a sled expunge request (RFD 747), or returns the
    /// sled's unfinished request if it already has one.
    ///
    /// This performs a series of checks to ensure the request is valid. In
    /// order:
    ///
    /// 1. Check that the sled exists.
    /// 2. Check that the sled's serial number was acknowledged by the
    ///    operator.
    /// 3. Check for an unfinished request for this sled ID. (If there is
    ///    one, then return it.)
    /// 4. Check that the sled is in service (whether provisionable or not)
    ///    and active.
    /// 5. Check for an unfinished request for this baseboard ID.
    /// 6. Check that there isn't an in-progress TQ reconfiguration (either
    ///    still preparing or without enough commit acks).
    /// 7. Check that the rack has a committed trust quorum configuration.
    ///    (Racks on LRTQ are not supported.)
    /// 8. Check that the sled is a member of the trust quorum.
    /// 9. Check that removing the sled from trust quorum leaves enough
    ///    members in it.
    ///
    /// Does the order matter? For the most part, no, but:
    ///
    /// * Check 2 comes before check 3, so that an incorrect serial number is
    ///   refused even when the sled has a request.
    /// * Check 3 comes before checks 4 and 8, so if a request is retried,
    ///   the existing request is returned even after the sled has been
    ///   expunged or removed from the trust quorum.
    ///
    /// These order-dependent checks are validated in
    /// `test_sled_expunge_request_create_refusals`.
    ///
    /// On success, it:
    ///
    /// * Adds the sled to the list of unfinished expunge requests.
    /// * Starts preparing a trust quorum reconfiguration.
    pub async fn sled_expunge_request_create(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
        authz_tq: &authz::TrustQuorumConfig,
        acknowledged_serial: &str,
        presence: SledExpungeCreationPresence,
    ) -> Result<SledExpungeRequestCreateOutcome, SledExpungeRequestCreateError>
    {
        opctx
            .authorize(authz::Action::Modify, authz_sled)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        opctx
            .authorize(authz::Action::Modify, authz_tq)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        let conn = self
            .pool_connection_authorized(opctx)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;

        let err = OptionalError::new();
        let result = self
            .transaction_retry_wrapper("sled_expunge_request_create")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    Self::sled_expunge_request_create_conn(
                        &conn,
                        authz_sled,
                        authz_tq,
                        acknowledged_serial,
                        presence,
                        &err,
                    )
                    .await
                }
            })
            .await;
        let error = match result {
            Ok(outcome) => return Ok(outcome),
            Err(error) => error,
        };
        if let Some(error) = err.take() {
            return Err(error);
        }

        // A unique violation here is a programming error because we already
        // ensure uniqueness in application logic in the same transaction. If
        // there truly is a concurrent change, CockroachDB returns a retryable
        // serialization error.
        Err(SledExpungeRequestCreateError::Other(public_error_from_diesel(
            error,
            ErrorHandler::Server,
        )))
    }

    /// Runs the sled expunge request creation checks that don't need to know
    /// the location of the sled.
    ///
    /// From the doc comment for [`Self::sled_expunge_request_create`], this
    /// performs checks 1-4.
    ///
    /// Separating these checks out allows the caller to do these checks before
    /// potentially probing MGS for the location. After the location is
    /// determined, checks are performed again inside a transaction.
    async fn sled_expunge_request_validate_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        authz_sled: &authz::Sled,
        acknowledged_serial: &str,
        err: &OptionalError<SledExpungeRequestCreateError>,
    ) -> Result<SledExpungeValidation, DieselError> {
        let sled_id = authz_sled.id();

        // 1. Check that the sled exists.
        let sled = Self::sled_get_live_conn(conn, sled_id).await?;
        let Some(sled) = sled else {
            return Err(err.bail(SledExpungeRequestCreateError::Other(
                authz_sled.not_found(),
            )));
        };

        // 2. Check that the sled's serial number was acknowledged.
        check_sled_expunge_serial_acknowledged(
            sled_id,
            sled.serial_number(),
            acknowledged_serial,
        )
        .map_err(|refusal| {
            err.bail(SledExpungeRequestCreateError::Refused(refusal))
        })?;

        // 3. Check for an unfinished request for this sled ID.
        if let Some(row) =
            Self::sled_expunge_request_unfinished_for_sled_conn(conn, sled_id)
                .await?
        {
            let request =
                load_and_decode_conn(conn, row).await?.map_err(|error| {
                    err.bail(SledExpungeRequestCreateError::Other(error))
                })?;
            return Ok(SledExpungeValidation::Existing(request));
        }

        // 4. Check that the sled is in service and active.
        let policy = sled.policy();
        let state = sled.state().into();
        if !is_sled_expungeable(policy, state) {
            let latest_finished =
                Self::sled_expunge_request_latest_finished_for_sled_conn(
                    conn, sled_id,
                )
                .await?
                .and_then(|request| {
                    let state =
                        SledExpungeRequestStateKind::from(request.state)
                            .as_finished()?;
                    Some(FinishedSledExpungeRequest { id: request.id(), state })
                });
            return Err(err.bail(SledExpungeRequestCreateError::Refused(
                SledExpungeRefusal::NotExpungeable {
                    sled_id,
                    policy,
                    state,
                    latest_finished_request: latest_finished,
                },
            )));
        }

        Ok(SledExpungeValidation::Proceed { sled })
    }

    /// Checks that expunging the given sled would not start more Crucible
    /// repairs than allowed
    ///
    /// Expunging disks hosting too many Crucible regions and region snapshots
    /// at once can result in overload that can bring the control plane down
    /// (see oxidecomputer/omicron#8520).  This check refuses requests where the
    /// sled's in-service disks hold more of these resources than
    /// `override_limits.max_crucible_resources`, which defaults to
    /// [`DEFAULT_MAX_CRUCIBLE_RESOURCES`].
    ///
    /// Note that this check doesn't take into account repairs that are already
    /// ongoing.  Operators are expected to use the `expunge_precheck` API to
    /// check for this first.
    ///
    /// If a user runs into this, support will be required to expunge individual
    /// disks one-at-a-time using `omdb`.
    async fn sled_expunge_check_limits(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        override_limits: &SledExpungeLimitOverrides,
    ) -> Result<(), SledExpungeRequestCreateError> {
        let SledExpungeLimitOverrides { max_crucible_resources } =
            *override_limits;
        let num_resources = self
            .crucible_resources_on_sled_disks(opctx, sled_id)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?
            .total();
        if num_resources > u64::from(max_crucible_resources) {
            return Err(SledExpungeRequestCreateError::Refused(
                SledExpungeRefusal::TooManyCrucibleResources {
                    sled_id,
                    num_resources,
                    limit: max_crucible_resources,
                },
            ));
        }

        if num_resources > u64::from(DEFAULT_MAX_CRUCIBLE_RESOURCES) {
            warn!(
                opctx.log,
                "sled exceeds the default limit on Crucible resources for \
                 expungement, but proceeding because the operator raised the \
                 limit";
                "sled_id" => %sled_id,
                "num_resources" => num_resources,
                "default_limit" => DEFAULT_MAX_CRUCIBLE_RESOURCES,
                "limit" => max_crucible_resources,
            );
        }

        Ok(())
    }

    /// The main logic for creating a sled expunge request.
    ///
    /// From the doc comment for [`Self::sled_expunge_request_create`], this
    /// performs checks 1-4 (again), then the remaining checks (5-9).
    async fn sled_expunge_request_create_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        authz_sled: &authz::Sled,
        authz_tq: &authz::TrustQuorumConfig,
        acknowledged_serial: &str,
        presence: SledExpungeCreationPresence,
        err: &OptionalError<SledExpungeRequestCreateError>,
    ) -> Result<SledExpungeRequestCreateOutcome, DieselError> {
        let sled_id = authz_sled.id();
        let rack_id = authz_tq.rack().id();

        // Rerun the validation checks (1-4), since their results might have
        // changed after the initial determination.
        let sled = match Self::sled_expunge_request_validate_conn(
            conn,
            authz_sled,
            acknowledged_serial,
            err,
        )
        .await?
        {
            SledExpungeValidation::Existing(request) => {
                return Ok(SledExpungeRequestCreateOutcome::Existing {
                    request,
                });
            }
            SledExpungeValidation::Proceed { sled } => sled,
        };
        let baseboard_id = sled.baseboard_id();

        // 5. Check for an unfinished request for this baseboard ID.
        let hw_baseboard = hw_baseboard_id::table
            .filter(
                hw_baseboard_id::part_number
                    .eq(baseboard_id.part_number.clone()),
            )
            .filter(
                hw_baseboard_id::serial_number
                    .eq(baseboard_id.serial_number.clone()),
            )
            .select(HwBaseboardId::as_select())
            .get_result_async(conn)
            .await
            .optional()?;
        if let Some(hw_baseboard) = &hw_baseboard
            && let Some(blocking) =
                Self::sled_expunge_request_unfinished_for_baseboard_conn(
                    conn,
                    hw_baseboard.id(),
                )
                .await?
        {
            return Err(err.bail(SledExpungeRequestCreateError::Refused(
                SledExpungeRefusal::BaseboardHasUnfinishedRequest {
                    sled_id,
                    baseboard_id: baseboard_id.clone(),
                    request_id: blocking.id(),
                    request_sled_id: blocking.sled_id.into(),
                    request_state: SledExpungeRequestStateKind::from(
                        blocking.state,
                    ),
                },
            )));
        }

        // The initial checks are done. Start preparing for TQ reconfiguration.
        //
        // This does:
        //
        // 6. Check that there isn't an in-progress TQ reconfiguration (either
        //    still preparing or without enough commit acks).
        let base = Self::tq_load_reconfiguration_base_conn(conn, rack_id)
            .await
            .map_err(|error| match error {
                TransactionError::Database(error) => error,
                TransactionError::CustomError(error) => {
                    err.bail(SledExpungeRequestCreateError::Other(error))
                }
            })?;

        // 7. Check that the rack has a committed trust quorum configuration.
        //    (Done by `base_for_next_config`.)
        let (last_committed_config, latest_epoch) =
            base.base_for_next_config().map_err(|error| {
                err.bail(SledExpungeRequestCreateError::Other(error))
            })?;

        // Prepare a new TQ config with the sled removed.
        let proposed = ProposedTrustQuorumConfig::remove_sled(
            last_committed_config,
            latest_epoch.next(),
            &baseboard_id,
        )
        .map_err(|error| {
            err.bail(match error {
                // 8. Check that the sled is a member of the trust quorum.
                RemoveSledError::NotMember { sled } => {
                    SledExpungeRequestCreateError::Refused(
                        SledExpungeRefusal::NotTrustQuorumMember {
                            sled_id,
                            baseboard_id: sled,
                            rack_id: last_committed_config.rack_id,
                            epoch: last_committed_config.epoch,
                        },
                    )
                }
                // 9. Check that removing the sled from trust quorum leaves
                //    enough members in it.
                RemoveSledError::InvalidMembership {
                    rack_id,
                    sled: _,
                    error: TrustQuorumMembersError::TooFew { num_members },
                } => SledExpungeRequestCreateError::Refused(
                    SledExpungeRefusal::TooFewTrustQuorumMembers {
                        sled_id,
                        rack_id,
                        // `num_members` is what would remain after removing
                        // this sled.
                        num_members: num_members + 1,
                    },
                ),
                // Nothing can write a config this large, so this is a bug.
                RemoveSledError::InvalidMembership {
                    rack_id: _,
                    sled: _,
                    error: error @ TrustQuorumMembersError::TooMany { .. },
                } => SledExpungeRequestCreateError::Other(
                    Error::internal_error(format!(
                        "creating an expunge request for sled {sled_id}: {}",
                        InlineErrorChain::new(&error),
                    )),
                ),
            })
        })?;
        let Some(hw_baseboard) = hw_baseboard else {
            return Err(err.bail(SledExpungeRequestCreateError::Other(
                Error::internal_error(format!(
                    "creating an expunge request for sled {sled_id}: its \
                     baseboard {baseboard_id} is a member of the last \
                     committed trust quorum config (epoch {}), but has no \
                     hw_baseboard_id row",
                    last_committed_config.epoch,
                )),
            )));
        };
        let hw_baseboard_id = hw_baseboard.id();
        // Insert the new TQ config into the database. (We're in the middle of a
        // DB transaction right now!)
        let removal_config =
            Self::tq_insert_config_on_base_conn(conn, authz_tq, base, proposed)
                .await
                .map_err(|error| match error {
                    TransactionError::Database(error) => error,
                    TransactionError::CustomError(error) => {
                        err.bail(SledExpungeRequestCreateError::Other(error))
                    }
                })?;

        // Prepare the new expunge request in the db.
        let new_request = DbSledExpungeRequest::new(
            rack_id,
            sled_id,
            hw_baseboard_id,
            presence.recorded_cubby(),
            removal_config.epoch,
        )
        .map_err(|error| {
            err.bail(SledExpungeRequestCreateError::Other(
                Error::internal_error(format!(
                    "creating an expunge request for sled {sled_id}: \
                     {error:#}"
                )),
            ))
        })?;
        let request = diesel::insert_into(dsl::sled_expunge_request)
            .values(new_request)
            .returning(DbSledExpungeRequest::as_returning())
            .get_result_async(conn)
            .await?;
        let request = request
            .into_sled_expunge_request(&id_ord_map! { hw_baseboard })
            .map_err(|error| {
                // This can only happen if the row we just inserted is rejected
                // during conversion to the domain type.
                err.bail(SledExpungeRequestCreateError::Other(error))
            })?;

        Ok(SledExpungeRequestCreateOutcome::Created {
            request,
            removal_config: Box::new(removal_config),
        })
    }

    async fn sled_expunge_request_unfinished_for_sled_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        sled_id: SledUuid,
    ) -> Result<Option<DbSledExpungeRequest>, DieselError> {
        dsl::sled_expunge_request
            .filter(dsl::sled_id.eq(to_db_typed_uuid(sled_id)))
            .filter(unfinished_state())
            .select(DbSledExpungeRequest::as_select())
            .get_result_async(conn)
            .await
            .optional()
    }

    async fn sled_expunge_request_unfinished_for_baseboard_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        hw_baseboard_id: DbBaseboardUuid,
    ) -> Result<Option<DbSledExpungeRequest>, DieselError> {
        dsl::sled_expunge_request
            .filter(dsl::hw_baseboard_id.eq(to_db_typed_uuid(hw_baseboard_id)))
            .filter(unfinished_state())
            .select(DbSledExpungeRequest::as_select())
            .get_result_async(conn)
            .await
            .optional()
    }

    /// Returns the unfinished sled expunge requests for the provided baseboard
    /// IDs.
    ///
    /// The result is ordered by request ID.
    pub(super) async fn sled_expunge_request_unfinished_for_baseboards_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        hw_baseboard_ids: Vec<DbBaseboardUuid>,
    ) -> Result<Vec<SledExpungeRequest>, TransactionError<Error>> {
        let hw_baseboard_ids: Vec<_> =
            hw_baseboard_ids.into_iter().map(to_db_typed_uuid).collect();
        if hw_baseboard_ids.is_empty() {
            // No baseboards means no matching requests -- we can avoid a query
            // in this case.
            return Ok(Vec::new());
        }

        // There is deliberately no `rack_id` filter here. An unfinished request
        // for a baseboard blocks adding that baseboard to the trust quorum of
        // any rack, not just the rack the request was created with respect to.
        let rows: Vec<DbSledExpungeRequest> = dsl::sled_expunge_request
            .filter(dsl::hw_baseboard_id.eq_any(hw_baseboard_ids))
            .filter(unfinished_state())
            .order_by(dsl::id)
            .select(DbSledExpungeRequest::as_select())
            .load_async(conn)
            .await
            .map_err(TransactionError::Database)?;
        let baseboards = load_baseboards_conn(conn, &rows)
            .await
            .map_err(TransactionError::Database)?;
        rows.into_iter()
            .map(|row| {
                row.into_sled_expunge_request(&baseboards)
                    .map_err(TransactionError::CustomError)
            })
            .collect()
    }

    async fn sled_expunge_request_latest_finished_for_sled_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        sled_id: SledUuid,
    ) -> Result<Option<DbSledExpungeRequest>, DieselError> {
        dsl::sled_expunge_request
            .filter(dsl::sled_id.eq(to_db_typed_uuid(sled_id)))
            .filter(dsl::state.eq_any(DbSledExpungeRequestState::FINISHED))
            .order_by((dsl::time_created.desc(), dsl::id.desc()))
            .select(DbSledExpungeRequest::as_select())
            .first_async(conn)
            .await
            .optional()
    }

    /// Moves a sled expunge request from `waiting_for_trust_quorum` to
    /// `powering_off`.
    pub async fn sled_expunge_request_to_powering_off(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        self.sled_expunge_request_transition(
            opctx,
            request,
            SledExpungeRequestTransition::ToPoweringOff,
        )
        .await
    }

    /// Moves a sled expunge request from `powering_off` to `expunging`,
    /// recording how the power-off step was settled.
    pub async fn sled_expunge_request_to_expunging(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        outcome: SledExpungePowerOffOutcome,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        self.sled_expunge_request_transition(
            opctx,
            request,
            SledExpungeRequestTransition::ToExpunging { outcome },
        )
        .await
    }

    /// Moves a sled expunge request from `waiting_for_trust_quorum` to
    /// `aborted`.
    ///
    /// The caller does this when the trust quorum configuration that removes
    /// the sled was aborted, so Nexus never did anything to the sled.
    pub async fn sled_expunge_request_abort(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        kind: SledExpungeAbortKind,
        reason: String,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        self.sled_expunge_request_transition(
            opctx,
            request,
            SledExpungeRequestTransition::Abort { kind, reason },
        )
        .await
    }

    /// Moves an unfinished sled expunge request to `invariant_violation`.
    pub async fn sled_expunge_request_record_invariant_violation(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        reason: String,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        self.sled_expunge_request_transition(
            opctx,
            request,
            SledExpungeRequestTransition::InvariantViolation { reason },
        )
        .await
    }

    /// Core logic for in-progress sled expunge request state transitions.
    ///
    /// This is never called with [`SledExpungeRequestTransition::Done`].
    async fn sled_expunge_request_transition(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        transition: SledExpungeRequestTransition,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        let authz_request = authz::SledExpungeRequest::new(
            authz::FLEET,
            request.id,
            LookupType::by_id(request.id),
        );
        opctx.authorize(authz::Action::Modify, &authz_request).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        if !transition.applies_to(&request.state) {
            return Err(Error::internal_error(format!(
                "{}: the caller's copy is {}, which cannot transition to {}",
                sled_expunge_request_context(request),
                request.state.kind(),
                transition.target_kind(),
            )));
        }
        let updated = Self::sled_expunge_request_transition_conn(
            &conn,
            request,
            transition,
            now_db_precision(),
        )
        .await;
        Self::sled_expunge_request_update_outcome(
            &conn,
            &authz_request,
            request,
            updated,
        )
        .await
    }

    /// Writes `transition` to the row if the row is still at the generation of
    /// `request`.
    ///
    /// Returns the updated row, or `None` if another writer got there first or
    /// the transition isn't legal from the copy's state.
    async fn sled_expunge_request_transition_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        request: &SledExpungeRequest,
        transition: SledExpungeRequestTransition,
        now: DateTime<Utc>,
    ) -> Result<Option<DbSledExpungeRequest>, DieselError> {
        if !transition.applies_to(&request.state) {
            return Ok(None);
        }
        let changes =
            SledExpungeRequestChanges::for_transition(transition, now);
        update_at_generation_read(conn, request, now, changes).await
    }

    /// For a sled expunge request, records `cubby` as the cubby at which the
    /// sled was found.
    ///
    /// Returns an error if:
    ///
    /// * The request is not in the `powering_off` state.
    /// * The new cubby is the same as the previous one.
    pub async fn sled_expunge_request_record_sp_slot(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        cubby: SledExpungeRecordedCubby,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        let authz_request = authz::SledExpungeRequest::new(
            authz::FLEET,
            request.id,
            LookupType::by_id(request.id),
        );
        opctx.authorize(authz::Action::Modify, &authz_request).await?;
        let found = cubby.slot;
        match request.state.kind() {
            SledExpungeRequestStateKind::PoweringOff => {
                let previous =
                    request.state.recorded_cubby().map(|cubby| cubby.slot);
                if previous == Some(found) {
                    return Err(Error::internal_error(format!(
                        "cannot record new cubby {found} for {}: it is the \
                         same cubby that was previously recorded",
                        sled_expunge_request_context(request),
                    )));
                }
            }
            kind @ (SledExpungeRequestStateKind::WaitingForTrustQuorum
            | SledExpungeRequestStateKind::Expunging
            | SledExpungeRequestStateKind::Done
            | SledExpungeRequestStateKind::Aborted
            | SledExpungeRequestStateKind::InvariantViolation) => {
                return Err(Error::internal_error(format!(
                    "recording cubby {found} for {}: the caller's copy is \
                     {kind}, not powering_off",
                    sled_expunge_request_context(request),
                )));
            }
        }
        let conn = self.pool_connection_authorized(opctx).await?;
        let updated = update_at_generation_read(
            &conn,
            request,
            now_db_precision(),
            SledExpungeRequestChanges::for_recorded_cubby(cubby),
        )
        .await;
        Self::sled_expunge_request_update_outcome(
            &conn,
            &authz_request,
            request,
            updated,
        )
        .await
    }

    /// Checks whether the trust quorum config that removes a request's sled has
    /// taken effect.
    pub async fn sled_expunge_request_tq_removal_status(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
    ) -> Result<SledTqRemovalStatusOutcome, Error> {
        let authz_request = authz::SledExpungeRequest::new(
            authz::FLEET,
            request.id,
            LookupType::by_id(request.id),
        );
        opctx.authorize(authz::Action::Read, &authz_request).await?;
        let removal_config = self
            .tq_get_config(
                opctx,
                authz::TrustQuorumConfig::for_rack_id(request.rack_id),
                request.tq_epoch,
            )
            .await?;
        Ok(match removal_config {
            Some(config) => SledTqRemovalStatusOutcome::Status(
                SledTqRemovalStatus::from_removal_config(&config)?,
            ),
            None => SledTqRemovalStatusOutcome::RemovalConfigMissing,
        })
    }

    /// Expunges the request's sled and moves the request to `Done`.
    pub async fn sled_expunge_request_complete(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
    ) -> Result<SledExpungeRequestCompleteOutcome, Error> {
        let authz_request = authz::SledExpungeRequest::new(
            authz::FLEET,
            request.id,
            LookupType::by_id(request.id),
        );
        opctx.authorize(authz::Action::Modify, &authz_request).await?;
        let authz_sled = authz::Sled::new(
            authz::FLEET,
            request.sled_id,
            LookupType::by_id(request.sled_id),
        );
        opctx.authorize(authz::Action::Modify, &authz_sled).await?;
        let context = sled_expunge_request_context(request);
        if !SledExpungeRequestTransition::Done.applies_to(&request.state) {
            return Err(Error::internal_error(format!(
                "{context}: the caller's copy is {}, which cannot \
                 transition to {}",
                request.state.kind(),
                SledExpungeRequestStateKind::Done,
            )));
        }
        let conn = self.pool_connection_authorized(opctx).await?;

        let err = OptionalError::new();
        let result = self
            .transaction_retry_wrapper("sled_expunge_request_complete")
            .transaction(&conn, |conn| {
                let err = err.clone();
                let context = context.clone();
                async move {
                    Self::sled_expunge_request_complete_conn(
                        &conn, &err, &context, request,
                    )
                    .await
                }
            })
            .await;
        let error = match result {
            Ok(outcome) => return Ok(outcome),
            Err(error) => error,
        };
        match err.take() {
            Some(CompleteRollbackReason::Stale) => {
                let current =
                    self.sled_expunge_request_get(opctx, request.id).await?;
                Ok(SledExpungeRequestCompleteOutcome::Stale {
                    current: Box::new(current),
                })
            }
            Some(CompleteRollbackReason::SledAlreadyExpunged) => {
                Ok(SledExpungeRequestCompleteOutcome::SledAlreadyExpunged)
            }
            Some(CompleteRollbackReason::Error(error)) => Err(error),
            None => Err(public_error_from_diesel(
                error,
                ErrorHandler::NotFoundByResource(&authz_request),
            )),
        }
    }

    async fn sled_expunge_request_complete_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        err: &OptionalError<CompleteRollbackReason>,
        context: &str,
        request: &SledExpungeRequest,
    ) -> Result<SledExpungeRequestCompleteOutcome, DieselError> {
        // Even though both operations occur in the same transaction, we make it
        // a point to call sled_expunge_request_transition_conn before
        // sled_set_policy_conn. If we did things the the way round, a duelling
        // Nexus could think there was an invariant violation, and log it, but
        // then the CAS would fail and we'd bail with Stale anyway. So the only
        // difference in order is with the extra log message, but why incur that
        // cost when this order doesn't have that issue?
        let updated = Self::sled_expunge_request_transition_conn(
            conn,
            request,
            SledExpungeRequestTransition::Done,
            now_db_precision(),
        )
        .await?;
        if updated.is_none() {
            return Err(err.bail(CompleteRollbackReason::Stale));
        }

        let sled_id = request.sled_id;
        let policy_err = OptionalError::new();
        let previous_policy = Self::sled_set_policy_conn(
            conn,
            sled_id,
            SledPolicy::Expunged,
            ValidateTransition::Yes,
            &policy_err,
        )
        .await
        .map_err(|error| match policy_err.take() {
            None => error,
            Some(TransitionError::External(error)) => {
                err.bail(CompleteRollbackReason::Error(error))
            }
            Some(TransitionError::InvalidTransition {
                current,
                transition: _,
            }) if current.policy() == SledPolicy::Expunged => {
                err.bail(CompleteRollbackReason::SledAlreadyExpunged)
            }
            Some(error @ TransitionError::InvalidTransition { .. }) => err
                .bail(CompleteRollbackReason::Error(
                    Error::internal_error(
                        &InlineErrorChain::new(&error).to_string(),
                    )
                    .internal_context(context.to_string()),
                )),
        })?;
        match previous_policy {
            SledPolicy::InService { .. } => {
                Ok(SledExpungeRequestCompleteOutcome::Completed)
            }
            SledPolicy::Expunged => {
                Err(err.bail(CompleteRollbackReason::SledAlreadyExpunged))
            }
        }
    }

    /// For an unfinished sled expunge request, sets the last error.
    pub async fn sled_expunge_request_set_last_error(
        &self,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        last_error: String,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        let authz_request = authz::SledExpungeRequest::new(
            authz::FLEET,
            request.id,
            LookupType::by_id(request.id),
        );
        opctx.authorize(authz::Action::Modify, &authz_request).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let kind = request.state.kind();
        if kind.is_finished() {
            return Err(Error::internal_error(format!(
                "setting last_error for {}: the caller's copy is {kind}, which \
                 is finished",
                sled_expunge_request_context(request),
            )));
        }
        let updated = update_at_generation_read(
            &conn,
            request,
            now_db_precision(),
            SledExpungeRequestChanges::for_last_error(last_error),
        )
        .await;
        Self::sled_expunge_request_update_outcome(
            &conn,
            &authz_request,
            request,
            updated,
        )
        .await
    }

    /// Turns the result of a conditional update into a
    /// [`SledExpungeRequestUpdateOutcome`].
    ///
    /// If `updated` is `Ok(None)`, the row is re-read and returned as
    /// [`SledExpungeRequestUpdateOutcome::Stale`].
    async fn sled_expunge_request_update_outcome(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        authz_request: &authz::SledExpungeRequest,
        request: &SledExpungeRequest,
        updated: Result<Option<DbSledExpungeRequest>, DieselError>,
    ) -> Result<SledExpungeRequestUpdateOutcome, Error> {
        let to_public = |error| {
            public_error_from_diesel(
                error,
                ErrorHandler::NotFoundByResource(authz_request),
            )
        };
        match updated.map_err(to_public)? {
            Some(updated) => Ok(SledExpungeRequestUpdateOutcome::Updated {
                request: updated.into_sled_expunge_request(
                    &id_ord_map! { HwBaseboardId {
                        id: request.hw_baseboard_id.into(),
                        part_number: request.baseboard_id.part_number.clone(),
                        serial_number: request
                            .baseboard_id
                            .serial_number
                            .clone(),
                    } },
                )?,
            }),
            None => {
                let current =
                    Self::sled_expunge_request_get_conn(conn, authz_request)
                        .await
                        .map_err(to_public)?;
                Ok(SledExpungeRequestUpdateOutcome::Stale {
                    current: load_and_decode_conn(conn, current)
                        .await
                        .map_err(to_public)??,
                })
            }
        }
    }

    async fn sled_expunge_request_get_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        authz_request: &authz::SledExpungeRequest,
    ) -> Result<DbSledExpungeRequest, diesel::result::Error> {
        dsl::sled_expunge_request
            .filter(dsl::id.eq(to_db_typed_uuid(authz_request.id())))
            .select(DbSledExpungeRequest::as_select())
            .get_result_async(conn)
            .await
    }
}

type StateNe = NotEq<dsl::state, DbSledExpungeRequestState>;

/// Returns a filter that matches unfinished requests.
fn unfinished_state() -> And<And<StateNe, StateNe>, StateNe> {
    // We use `!=` instead of `NOT IN` because CockroachDB 22.1 can't use a
    // partial index for a `NOT IN` filter with bound parameters. (But it can
    // with !=. Strange.)
    let [a, b, c] = DbSledExpungeRequestState::FINISHED;
    dsl::state.ne(a).and(dsl::state.ne(b)).and(dsl::state.ne(c))
}

async fn load_baseboards_conn(
    conn: &async_bb8_diesel::Connection<DbConnection>,
    rows: &[DbSledExpungeRequest],
) -> Result<IdOrdMap<HwBaseboardId>, DieselError> {
    let ids: BTreeSet<DbBaseboardUuid> =
        rows.iter().map(|row| row.hw_baseboard_id.into()).collect();
    if ids.is_empty() {
        return Ok(IdOrdMap::new());
    }
    let baseboards =
        hw_baseboard_id::table
            .filter(hw_baseboard_id::id.eq_any(
                ids.into_iter().map(DbBaseboardUuid::into_untyped_uuid),
            ))
            .select(HwBaseboardId::as_select())
            .load_async(conn)
            .await?;
    Ok(baseboards.into_iter().collect())
}

/// Writes `changes` and `time_modified` to a request row as a CAS on the
/// generation number.
///
/// Returns the updated row, or `None` if the row didn't match.
///
/// Why use generation numbers at all? Most of the sled expunge state machine is
/// linear so it doesn't need a generation number. But there are a few cases
/// where duelling Nexuses can trample over each other. For example:
///
/// 1. Nexus 1 reads the request with cubby (A, relocated). The sled has actually
///    moved to cubby B, so Nexus 1 finds cubby A empty and decides on
///    `not_present` for A.
/// 2. Meanwhile, Nexus 2 records (B, relocated). Then the sled moves back to
///    cubby A, and Nexus 2 records (A, relocated).
/// 3. Nexus 1 advances the request to `expunging` with `not_present` for A. The
///    row has the slot and source that Nexus 1 read, so the write is accepted,
///    even though the sled is back in cubby A and hasn't been powered off.
///
/// We could either dismiss these cases (they are largely theoretical) or always
/// use a generation number. We choose the latter for ease of reasoning.
pub(crate) async fn update_at_generation_read(
    conn: &async_bb8_diesel::Connection<DbConnection>,
    request: &SledExpungeRequest,
    time_modified: DateTime<Utc>,
    changes: SledExpungeRequestChanges,
) -> Result<Option<DbSledExpungeRequest>, DieselError> {
    let matches_generation_read = dsl::id
        .eq(to_db_typed_uuid(request.id))
        .and(dsl::generation.eq(DbTypedGeneration::from(request.generation)));
    let bookkeeping = (
        dsl::time_modified.eq(time_modified),
        dsl::generation.eq(DbTypedGeneration::from(request.generation.next())),
    );
    diesel::update(dsl::sled_expunge_request)
        .filter(matches_generation_read)
        .set((changes, bookkeeping))
        .returning(DbSledExpungeRequest::as_returning())
        .get_result_async(conn)
        .await
        .optional()
}

fn sled_expunge_request_context(request: &SledExpungeRequest) -> String {
    format!(
        "sled expunge request {} for {} (rack {}, removal epoch {})",
        request.id, request.baseboard_id, request.rack_id, request.tq_epoch,
    )
}

async fn load_and_decode_conn(
    conn: &async_bb8_diesel::Connection<DbConnection>,
    row: DbSledExpungeRequest,
) -> Result<Result<SledExpungeRequest, Error>, DieselError> {
    let baseboards =
        load_baseboards_conn(conn, std::slice::from_ref(&row)).await?;
    Ok(row.into_sled_expunge_request(&baseboards))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authn;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::create_hw_baseboard_ids;
    use crate::db::pub_test_utils::helpers::ensure_hw_baseboard_id;
    use crate::db::pub_test_utils::helpers::expect_constraint_violation;
    use crate::db::pub_test_utils::helpers::insert_sled_for_baseboard;
    use crate::db::pub_test_utils::sled_expunge_request::TEST_ABORT_KIND;
    use crate::db::pub_test_utils::sled_expunge_request::TEST_ABORT_REASON;
    use crate::db::pub_test_utils::sled_expunge_request::TEST_INVARIANT_VIOLATION_REASON;
    use crate::db::pub_test_utils::sled_expunge_request::TEST_SP_SLOT;
    use crate::db::pub_test_utils::sled_expunge_request::TestSledExpungeRequest;
    use crate::db::pub_test_utils::sled_expunge_request::backdate_sled_expunge_request;
    use crate::db::pub_test_utils::sled_expunge_request::decode;
    use crate::db::pub_test_utils::sled_expunge_request::decode_with_baseboard_of;
    use crate::db::pub_test_utils::trust_quorum::TrustQuorumConfigDriver;
    use crate::db::pub_test_utils::trust_quorum::make_authz_tq;
    use diesel::result::DatabaseErrorKind;
    use itertools::iproduct;
    use nexus_db_model::DbSledExpungePowerOffOutcome;
    use nexus_db_model::DbSledExpungeSpSlotSource;
    use nexus_db_model::DbTrustQuorumAbortKind;
    use nexus_db_model::SledExpungeRequestIdentity;
    use nexus_db_model::SpMgsSlot;
    use nexus_types::external_api::sled::SledProvisionPolicy;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungePowerOff;
    use nexus_types::sled_expunge::SledExpungePowerOffProgress;
    use nexus_types::sled_expunge::SledExpungeRequestFinishedState;
    use nexus_types::sled_expunge::SledExpungeRequestState;
    use nexus_types::sled_expunge::SledExpungeSpSlotSource;
    use nexus_types::trust_quorum::SledTqRemovalPreparing;
    use nexus_types::trust_quorum::TrustQuorumAbortKind;
    use nexus_types::trust_quorum::TrustQuorumConfigState;
    use omicron_common::api::external::LookupType;
    use omicron_common::api::external::ResourceType;
    use omicron_generation_kinds::SledExpungeRequestGeneration;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::RackUuid;
    use sled_hardware_types::BaseboardId;
    use std::sync::Arc;
    use strum::VariantArray;
    use trust_quorum_types::membership::TRUST_QUORUM_MIN_MEMBERS;
    use trust_quorum_types::membership::TrustQuorumMembers;
    use trust_quorum_types::types::Epoch;

    // --- Helpers shared by the tests below ---

    fn unique_baseboard() -> BaseboardId {
        BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: format!("serial-{}", Uuid::new_v4()),
        }
    }

    fn opctx_as(db: &TestDatabase, authn: authn::Context) -> OpContext {
        let log = db.opctx().log.clone();
        OpContext::for_background(
            log.clone(),
            Arc::new(authz::Authz::new(&log)),
            authn,
            Arc::clone(db.datastore()) as Arc<dyn nexus_auth::storage::Storage>,
        )
    }

    /// Returns an [`authz::Sled`] for the given sled ID.
    ///
    /// This is built directly instead of through a lookup so that tests can
    /// pass in the ID of a sled that doesn't exist.
    fn authz_sled(sled_id: SledUuid) -> authz::Sled {
        authz::Sled::new(authz::FLEET, sled_id, LookupType::by_id(sled_id))
    }

    async fn fetch_row(
        datastore: &DataStore,
        request: &SledExpungeRequest,
    ) -> DbSledExpungeRequest {
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        dsl::sled_expunge_request
            .filter(dsl::id.eq(to_db_typed_uuid(request.id)))
            .select(DbSledExpungeRequest::as_select())
            .get_result_async(&*conn)
            .await
            .expect("read the request's row")
    }

    async fn set_last_error(
        db: &TestDatabase,
        opctx: &OpContext,
        request: &SledExpungeRequest,
        message: &str,
    ) -> SledExpungeRequest {
        let outcome = db
            .datastore()
            .sled_expunge_request_set_last_error(
                opctx,
                request,
                message.to_string(),
            )
            .await
            .expect("set last_error");
        let SledExpungeRequestUpdateOutcome::Updated { request } = outcome
        else {
            panic!("set last_error on a current copy: {outcome:?}");
        };
        request
    }

    // --- The table's CHECK constraints and unique indexes ---

    // The names of the CHECK constraints on the `sled_expunge_request` table.
    const SP_SLOT_SOURCE_IFF_SP_SLOT: &str = "sp_slot_source_iff_sp_slot";
    const SP_SLOT_IS_SLED_CUBBY: &str = "sp_slot_is_sled_cubby";
    const TQ_EPOCH_IS_POSITIVE: &str = "tq_epoch_is_positive";
    const POWER_OFF_OUTCOME_MATCHES_SP_SLOT: &str =
        "power_off_outcome_matches_sp_slot";
    const STOP_REASON_IFF_ABORTED_OR_INVARIANT_VIOLATION: &str =
        "stop_reason_iff_aborted_or_invariant_violation";
    const ABORT_KIND_IFF_ABORTED: &str = "abort_kind_iff_aborted";
    const ABORT_KIND_IS_KNOWN: &str = "abort_kind_is_known";
    const POWER_OFF_OUTCOME_MATCHES_STATE: &str =
        "power_off_outcome_matches_state";
    const LAST_ERROR_ONLY_IF_UNFINISHED: &str = "last_error_only_if_unfinished";
    type Conn = async_bb8_diesel::Connection<nexus_db_lookup::DbConnection>;

    fn request_in_valid_state(
        sled_id: SledUuid,
        hw_baseboard_id: DbBaseboardUuid,
        state: SledExpungeRequestStateKind,
    ) -> DbSledExpungeRequest {
        TestSledExpungeRequest {
            sled_id,
            ..TestSledExpungeRequest::new(Epoch(2), state)
        }
        .build(hw_baseboard_id)
    }

    async fn insert(
        conn: &Conn,
        request: &DbSledExpungeRequest,
    ) -> Result<usize, DieselError> {
        diesel::insert_into(dsl::sled_expunge_request)
            .values(request.clone())
            .execute_async(conn)
            .await
    }

    // TODO: Move this to a more central location? Seems generally useful.
    #[tokio::test]
    async fn test_sled_expunge_request_check_constraints() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_check_constraints");
        let db = TestDatabase::new_with_raw_datastore(&logctx.log).await;
        let conn = db.datastore().pool_connection_for_tests().await.unwrap();
        let valid = |state| {
            request_in_valid_state(
                SledUuid::new_v4(),
                DbBaseboardUuid::new_v4(),
                state,
            )
        };

        // Each row here breaks exactly one CHECK, so that the constraint the
        // database reports can only be that one.
        let cases = [
            (
                STOP_REASON_IFF_ABORTED_OR_INVARIANT_VIOLATION,
                DbSledExpungeRequest {
                    stop_reason: Some(
                        TEST_INVARIANT_VIOLATION_REASON.to_string(),
                    ),
                    ..valid(SledExpungeRequestStateKind::WaitingForTrustQuorum)
                },
            ),
            (
                STOP_REASON_IFF_ABORTED_OR_INVARIANT_VIOLATION,
                DbSledExpungeRequest {
                    stop_reason: None,
                    ..valid(SledExpungeRequestStateKind::Aborted)
                },
            ),
            (
                ABORT_KIND_IFF_ABORTED,
                DbSledExpungeRequest {
                    abort_kind: None,
                    ..valid(SledExpungeRequestStateKind::Aborted)
                },
            ),
            (
                ABORT_KIND_IFF_ABORTED,
                DbSledExpungeRequest {
                    abort_kind: Some(DbTrustQuorumAbortKind::Operator),
                    ..valid(SledExpungeRequestStateKind::InvariantViolation)
                },
            ),
            (
                ABORT_KIND_IS_KNOWN,
                DbSledExpungeRequest {
                    abort_kind: Some(DbTrustQuorumAbortKind::Prehistoric),
                    ..valid(SledExpungeRequestStateKind::Aborted)
                },
            ),
            (
                POWER_OFF_OUTCOME_MATCHES_STATE,
                DbSledExpungeRequest {
                    power_off_outcome: Some(
                        DbSledExpungePowerOffOutcome::PoweredOff,
                    ),
                    ..valid(SledExpungeRequestStateKind::PoweringOff)
                },
            ),
            (
                LAST_ERROR_ONLY_IF_UNFINISHED,
                DbSledExpungeRequest {
                    last_error: Some("test last error".to_string()),
                    ..valid(SledExpungeRequestStateKind::Done)
                },
            ),
            (
                SP_SLOT_SOURCE_IFF_SP_SLOT,
                DbSledExpungeRequest {
                    sp_slot_source: None,
                    ..valid(SledExpungeRequestStateKind::WaitingForTrustQuorum)
                },
            ),
            (
                SP_SLOT_SOURCE_IFF_SP_SLOT,
                DbSledExpungeRequest {
                    sp_slot: None,
                    ..valid(SledExpungeRequestStateKind::WaitingForTrustQuorum)
                },
            ),
            (
                SP_SLOT_IS_SLED_CUBBY,
                DbSledExpungeRequest {
                    sp_slot: Some(SpMgsSlot::from(32)),
                    ..valid(SledExpungeRequestStateKind::WaitingForTrustQuorum)
                },
            ),
            (
                TQ_EPOCH_IS_POSITIVE,
                DbSledExpungeRequest {
                    tq_epoch: 0,
                    ..valid(SledExpungeRequestStateKind::WaitingForTrustQuorum)
                },
            ),
            (
                POWER_OFF_OUTCOME_MATCHES_SP_SLOT,
                DbSledExpungeRequest {
                    sp_slot: None,
                    sp_slot_source: None,
                    power_off_outcome: Some(
                        DbSledExpungePowerOffOutcome::PoweredOff,
                    ),
                    ..valid(SledExpungeRequestStateKind::Expunging)
                },
            ),
            (
                POWER_OFF_OUTCOME_MATCHES_SP_SLOT,
                DbSledExpungeRequest {
                    sp_slot: None,
                    sp_slot_source: None,
                    power_off_outcome: Some(
                        DbSledExpungePowerOffOutcome::AlreadyOff,
                    ),
                    ..valid(SledExpungeRequestStateKind::Done)
                },
            ),
        ];
        for (expected_constraint, request) in cases {
            let result = insert(&conn, &request).await;
            let constraint = expect_constraint_violation(
                &result,
                DatabaseErrorKind::CheckViolation,
                expected_constraint,
            );
            assert_eq!(constraint, expected_constraint);
        }

        insert(
            &conn,
            &DbSledExpungeRequest {
                sp_slot: None,
                sp_slot_source: None,
                ..valid(SledExpungeRequestStateKind::WaitingForTrustQuorum)
            },
        )
        .await
        .expect("inserted a request with neither sp_slot nor sp_slot_source");

        // These rows show that the same CHECKs don't reject valid states
        let allowed = [
            DbSledExpungeRequest {
                sp_slot: Some(SpMgsSlot::from(31)),
                ..valid(SledExpungeRequestStateKind::Expunging)
            },
            DbSledExpungeRequest {
                sp_slot: None,
                sp_slot_source: None,
                power_off_outcome: Some(DbSledExpungePowerOffOutcome::NotFound),
                ..valid(SledExpungeRequestStateKind::Done)
            },
            DbSledExpungeRequest {
                power_off_outcome: Some(DbSledExpungePowerOffOutcome::NotFound),
                ..valid(SledExpungeRequestStateKind::InvariantViolation)
            },
        ];
        for request in &allowed {
            insert(&conn, request).await.unwrap_or_else(|error| {
                panic!("inserted {request:?}: {error:#?}")
            });
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Exhaustively ensure that Rust columns enforce the correct set of CHECK
    /// constraints, using the database as an oracle.
    #[tokio::test]
    async fn test_sled_expunge_request_decode_matches_database() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_request_decode_matches_database",
        );
        let db = TestDatabase::new_with_raw_datastore(&logctx.log).await;
        let conn = db.datastore().pool_connection_for_tests().await.unwrap();

        // Only in-range slots are tried, because `decode` doesn't check
        // `sp_slot_is_sled_cubby` (we don't have a range-checked cubby newtype
        // yet).
        let slot = SpMgsSlot::from(3);
        let source = DbSledExpungeSpSlotSource::Inventory;
        let cubby_columns = [
            (None, None),
            (Some(slot), Some(source)),
            (Some(slot), None),
            (None, Some(source)),
        ];
        let outcomes: Vec<_> = std::iter::once(None)
            .chain(
                DbSledExpungePowerOffOutcome::VARIANTS
                    .iter()
                    .copied()
                    .map(Some),
            )
            .collect();
        let abort_kinds: Vec<_> = std::iter::once(None)
            .chain(DbTrustQuorumAbortKind::VARIANTS.iter().copied().map(Some))
            .collect();

        let mut combination_count = 0;
        let mut decoded_states: Vec<SledExpungeRequestState> = Vec::new();
        for (
            &state,
            &(sp_slot, sp_slot_source),
            &power_off_outcome,
            last_error,
            stop_reason,
            &abort_kind,
        ) in iproduct!(
            DbSledExpungeRequestState::VARIANTS,
            &cubby_columns,
            &outcomes,
            [None, Some("test last error".to_string())],
            [None, Some(TEST_INVARIANT_VIOLATION_REASON.to_string())],
            &abort_kinds
        ) {
            combination_count += 1;
            // Each row gets its own ID, sled and baseboard so that the unique
            // indexes don't get in the way.
            let baseboard = HwBaseboardId::from(unique_baseboard());
            let hw_baseboard_id = baseboard.id();
            let baseboards = id_ord_map! { baseboard };
            let row = DbSledExpungeRequest {
                state,
                sp_slot,
                sp_slot_source,
                power_off_outcome,
                last_error,
                stop_reason,
                abort_kind,
                ..DbSledExpungeRequest::new(
                    RackUuid::new_v4(),
                    SledUuid::new_v4(),
                    hw_baseboard_id,
                    None,
                    Epoch(2),
                )
                .expect("epoch 2 fits in the database")
            };
            let result = diesel::insert_into(dsl::sled_expunge_request)
                .values(row.clone())
                .returning(DbSledExpungeRequest::as_returning())
                .get_result_async(&*conn)
                .await;
            match &result {
                Ok(read_back) => {
                    let decoded = read_back
                        .clone()
                        .into_sled_expunge_request(&baseboards)
                        .unwrap_or_else(|error| {
                            panic!(
                                "a row the database accepted decodes: \
                                 {row:?}: {error:#}"
                            )
                        });
                    decoded_states.push(decoded.state);
                }
                Err(_) => {
                    expect_constraint_violation(
                        &result,
                        DatabaseErrorKind::CheckViolation,
                        &format!("{row:?}"),
                    );
                    let error = row
                        .clone()
                        .into_sled_expunge_request(&baseboards)
                        .expect_err(&format!(
                            "a row the database rejected fails to decode: \
                             {row:?}"
                        ));
                    let expected_prefix = format!(
                        "illegal database state (CHECK constraint broken?!): \
                         sled expunge request {} has ",
                        row.id(),
                    );
                    let Error::InternalError { internal_message } = &error
                    else {
                        panic!(
                            "decoding {row:?} fails with an internal error, \
                             got: {error:#}"
                        );
                    };
                    assert!(
                        internal_message.starts_with(&expected_prefix),
                        "decoding {row:?} fails with the illegal database \
                         state error, got: {internal_message}",
                    );
                }
            }
        }
        assert_eq!(combination_count, 1536);

        for (index, state) in decoded_states.iter().enumerate() {
            for other in &decoded_states[index + 1..] {
                assert_ne!(
                    state, other,
                    "different accepted rows decode to different states",
                );
            }
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    const UNFINISHED_BY_SLED_INDEX: &str =
        "lookup_unfinished_sled_expunge_request_by_sled";
    const UNFINISHED_BY_BASEBOARD_INDEX: &str =
        "lookup_unfinished_sled_expunge_request_by_baseboard";

    /// Ensure that the `sled_expunge_request` unique indexes reject duplicate
    /// rows.
    #[tokio::test]
    async fn test_sled_expunge_request_unique_indexes() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_unique_indexes");
        let db = TestDatabase::new_with_raw_datastore(&logctx.log).await;
        let conn = db.datastore().pool_connection_for_tests().await.unwrap();

        for (&existing_state, &new_state) in iproduct!(
            SledExpungeRequestStateKind::ALL,
            SledExpungeRequestStateKind::ALL
        ) {
            let context = format!("{existing_state:?} then {new_state:?}");
            let both_unfinished =
                !existing_state.is_finished() && !new_state.is_finished();

            let sled_id = SledUuid::new_v4();
            insert(
                &conn,
                &request_in_valid_state(
                    sled_id,
                    DbBaseboardUuid::new_v4(),
                    existing_state,
                ),
            )
            .await
            .expect("inserted the first request for a sled");
            let result = insert(
                &conn,
                &request_in_valid_state(
                    sled_id,
                    DbBaseboardUuid::new_v4(),
                    new_state,
                ),
            )
            .await;
            if both_unfinished {
                let constraint = expect_constraint_violation(
                    &result,
                    DatabaseErrorKind::UniqueViolation,
                    &format!("same sled, {context}"),
                );
                assert_eq!(constraint, UNFINISHED_BY_SLED_INDEX);
            } else {
                result.unwrap_or_else(|error| {
                    panic!("same sled, {context}: {error:#?}")
                });
            }

            let hw_baseboard_id = DbBaseboardUuid::new_v4();
            insert(
                &conn,
                &request_in_valid_state(
                    SledUuid::new_v4(),
                    hw_baseboard_id,
                    existing_state,
                ),
            )
            .await
            .expect("inserted the first request for a baseboard");
            let result = insert(
                &conn,
                &request_in_valid_state(
                    SledUuid::new_v4(),
                    hw_baseboard_id,
                    new_state,
                ),
            )
            .await;
            if both_unfinished {
                let constraint = expect_constraint_violation(
                    &result,
                    DatabaseErrorKind::UniqueViolation,
                    &format!("same baseboard, {context}"),
                );
                assert_eq!(constraint, UNFINISHED_BY_BASEBOARD_INDEX);
            } else {
                result.unwrap_or_else(|error| {
                    panic!("same baseboard, {context}: {error:#?}")
                });
            }
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that pagination on `sled_expunge_request` works correctly.
    #[tokio::test]
    async fn test_sled_expunge_request_list_unfinished() {
        use SledExpungeRequestStateKind::*;

        let logctx =
            dev::test_setup_log("test_sled_expunge_request_list_unfinished");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // The sleds are listed in `sled_id` order. At batch sizes 1, 2 and 3,
        // some page boundaries end up just before runs of finished rows, and
        // some sleds have finished requests alongside their one unfinished
        // request. The 5 unfinished rows also make the last page short at sizes
        // 2 and 3.
        let states_by_sled: [&[SledExpungeRequestStateKind]; 11] = [
            &[Done],
            &[WaitingForTrustQuorum],
            &[InvariantViolation],
            &[PoweringOff, Done, Aborted, InvariantViolation],
            &[Done],
            &[Aborted],
            &[Expunging, Done],
            &[WaitingForTrustQuorum],
            &[InvariantViolation, Done],
            &[PoweringOff],
            &[Done],
        ];
        let sled_states: Vec<_> = (0..)
            .zip(states_by_sled)
            .flat_map(|(index, states)| {
                let sled_id = SledUuid::from_u128(
                    0x5ed00000_0000_4000_8000_000000000000 + index,
                );
                states.iter().map(move |&state| (sled_id, state))
            })
            .collect();
        let mut baseboards = IdOrdMap::new();
        let mut rows = Vec::new();
        for (sled_id, state) in sled_states {
            let baseboard =
                ensure_hw_baseboard_id(datastore, unique_baseboard()).await;
            rows.push(request_in_valid_state(sled_id, baseboard.id(), state));
            baseboards
                .insert_unique(baseboard)
                .expect("each test baseboard is unique");
        }
        let mut expected: Vec<_> = rows
            .iter()
            .filter(|request| {
                !SledExpungeRequestStateKind::from(request.state).is_finished()
            })
            .map(|request| {
                request
                    .clone()
                    .into_sled_expunge_request(&baseboards)
                    .expect("decoded a test request")
            })
            .collect();
        assert_eq!(expected.len(), 5);
        expected.sort_by_key(|request| (request.time_created, request.id));
        let mut expected_all: Vec<_> = rows
            .iter()
            .map(|request| {
                request
                    .clone()
                    .into_sled_expunge_request(&baseboards)
                    .expect("decoded a test request")
            })
            .collect();
        expected_all.sort_by_key(|request| (request.time_created, request.id));

        let conn = datastore.pool_connection_for_tests().await.unwrap();
        diesel::insert_into(dsl::sled_expunge_request)
            .values(rows)
            .execute_async(&*conn)
            .await
            .expect("bulk-inserted the test requests");

        for batch_size in [1, 2, 3] {
            let batch_size =
                NonZeroU32::new(batch_size).expect("batch size is nonzero");
            let listed = datastore
                .sled_expunge_request_list_unfinished_with_batch_size(
                    opctx, batch_size,
                )
                .await
                .expect("listed unfinished requests");
            assert_eq!(listed, expected, "batch size {batch_size}");
            let listed = datastore
                .sled_expunge_request_list_with_batch_size(opctx, batch_size)
                .await
                .expect("listed all requests");
            assert_eq!(listed, expected_all, "batch size {batch_size}");
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_sled_expunge_request_viewer_can_read() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_viewer_can_read");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let opctx = opctx_as(&db, authn::Context::internal_read());

        let rack_id = RackUuid::new_v4();
        let baseboard_id = unique_baseboard();
        let done = TestSledExpungeRequest {
            rack_id,
            ..TestSledExpungeRequest::new(
                Epoch(1),
                SledExpungeRequestStateKind::Done,
            )
        }
        .insert(datastore, &baseboard_id)
        .await;
        let request = TestSledExpungeRequest {
            rack_id,
            ..TestSledExpungeRequest::new(
                Epoch(1),
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
        }
        .insert(datastore, &baseboard_id)
        .await;
        assert_eq!(done.baseboard_id, baseboard_id);
        assert_eq!(request.baseboard_id, baseboard_id);
        assert_eq!(request.hw_baseboard_id, done.hw_baseboard_id);

        for expected in [&done, &request] {
            assert_eq!(
                &datastore
                    .sled_expunge_request_get(&opctx, expected.id)
                    .await
                    .expect("a fleet viewer can get a request"),
                expected,
            );
        }
        let mut expected_list = vec![done, request.clone()];
        expected_list.sort_by_key(|request| (request.time_created, request.id));
        assert_eq!(
            datastore
                .sled_expunge_request_list(&opctx, &DataPageParams::max_page())
                .await
                .expect("a fleet viewer can list requests"),
            expected_list,
        );
        assert_eq!(
            datastore
                .sled_expunge_request_list_batched(&opctx)
                .await
                .expect("a fleet viewer can list all requests"),
            expected_list,
        );
        assert_eq!(
            datastore
                .sled_expunge_request_list_unfinished_batched(&opctx)
                .await
                .expect("a fleet viewer can list unfinished requests"),
            vec![request.clone()],
        );
        let denied = [
            datastore
                .sled_expunge_request_to_powering_off(&opctx, &request)
                .await,
            datastore
                .sled_expunge_request_abort(
                    &opctx,
                    &request,
                    TEST_ABORT_KIND,
                    TEST_ABORT_REASON.to_string(),
                )
                .await,
            datastore
                .sled_expunge_request_record_invariant_violation(
                    &opctx,
                    &request,
                    TEST_INVARIANT_VIOLATION_REASON.to_string(),
                )
                .await,
            datastore
                .sled_expunge_request_set_last_error(
                    &opctx,
                    &request,
                    NEW_LAST_ERROR.to_string(),
                )
                .await,
        ];
        for result in denied {
            assert_eq!(
                result.expect_err("a fleet viewer is denied writes"),
                Error::Forbidden,
            );
        }
        assert_eq!(
            datastore
                .sled_expunge_request_record_sp_slot(
                    &opctx,
                    &request,
                    SledExpungeRecordedCubby {
                        slot: OTHER_SP_SLOT,
                        source: SledExpungeSpSlotSource::Relocated,
                    },
                )
                .await
                .expect_err("a fleet viewer is denied record_sp_slot"),
            Error::Forbidden,
        );
        assert_eq!(
            datastore
                .sled_expunge_request_complete(&opctx, &request)
                .await
                .expect_err("a fleet viewer is denied complete"),
            Error::Forbidden,
        );
        assert_eq!(
            datastore
                .sled_expunge_request_tq_removal_status(&opctx, &request)
                .await
                .expect("a fleet viewer can check a sled's removal status"),
            SledTqRemovalStatusOutcome::RemovalConfigMissing,
        );
        assert_eq!(
            datastore
                .sled_expunge_request_get(&opctx, request.id)
                .await
                .expect("got the request"),
            request,
        );
        assert_eq!(
            create(
                &db,
                &CreateInput {
                    opctx: &opctx,
                    sled_id: SledUuid::new_v4(),
                    rack_id: RackUuid::new_v4(),
                    serial: "serial".to_string(),
                    presence: test_presence(
                        SledExpungeCreationSpSlotSource::Inventory
                    ),
                },
            )
            .await
            .expect_err("a fleet viewer is denied create"),
            SledExpungeRequestCreateError::Other(Error::Forbidden),
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Request creation ---

    #[derive(Clone, Copy, Debug)]
    enum FixtureTrustQuorum {
        Rss,
        Lrtq,
    }

    struct RackFixture {
        rack_id: RackUuid,
        hw_ids: Vec<HwBaseboardId>,
        members: BTreeSet<BaseboardId>,
        target: BaseboardId,
        sled_id: SledUuid,
    }

    impl RackFixture {
        /// Builds a rack whose epoch 1 trust quorum has 10 members.
        ///
        /// * The first baseboard is the coordinator.
        /// * The last baseboard is the expunge target.
        async fn new(db: &TestDatabase) -> Self {
            Self::with_members(db, 10, FixtureTrustQuorum::Rss).await
        }

        async fn with_members(
            db: &TestDatabase,
            members: usize,
            trust_quorum: FixtureTrustQuorum,
        ) -> Self {
            let (opctx, datastore) = (db.opctx(), db.datastore());
            let hw_ids = create_hw_baseboard_ids(db, members).await;
            let rack_id = RackUuid::new_v4();
            let target_hw = hw_ids.last().expect("at least one baseboard");
            let sled_id =
                insert_sled_for_baseboard(datastore, rack_id, target_hw).await;
            insert_sled_for_baseboard(datastore, rack_id, &hw_ids[0]).await;

            let members: BTreeSet<BaseboardId> =
                hw_ids.iter().cloned().map(BaseboardId::from).collect();
            match trust_quorum {
                FixtureTrustQuorum::Rss => {
                    let conn =
                        datastore.pool_connection_for_tests().await.unwrap();
                    DataStore::tq_insert_rss_config_after_handoff(
                        opctx,
                        &conn,
                        make_authz_tq(rack_id),
                        TrustQuorumMembers::new(members.clone()).expect(
                            "test membership is within the size bounds",
                        ),
                        members.first().expect("at least one member").clone(),
                    )
                    .await
                    .expect("inserted the epoch 1 trust quorum config");
                }
                FixtureTrustQuorum::Lrtq => {}
            }

            Self {
                rack_id,
                target: BaseboardId::from(target_hw.clone()),
                hw_ids,
                members,
                sled_id,
            }
        }

        fn target_hw(&self) -> &HwBaseboardId {
            self.hw_ids.last().expect("at least one baseboard")
        }

        fn members_without(
            &self,
            removed: &[&BaseboardId],
        ) -> BTreeSet<BaseboardId> {
            self.members
                .iter()
                .filter(|member| !removed.contains(member))
                .cloned()
                .collect()
        }

        fn tq<'a>(&self, db: &'a TestDatabase) -> TrustQuorumConfigDriver<'a> {
            TrustQuorumConfigDriver {
                opctx: db.opctx(),
                datastore: db.datastore(),
                rack_id: self.rack_id,
            }
        }

        async fn propose_removal(&self, db: &TestDatabase) {
            self.tq(db)
                .propose(2, 1, &self.members_without(&[&self.target]))
                .await;
        }

        async fn insert_request(
            &self,
            db: &TestDatabase,
            tq_epoch: u64,
            state: SledExpungeRequestStateKind,
        ) -> SledExpungeRequest {
            self.insert_request_for_sled(db, self.sled_id, tq_epoch, state)
                .await
        }

        async fn insert_request_for_sled(
            &self,
            db: &TestDatabase,
            sled_id: SledUuid,
            tq_epoch: u64,
            state: SledExpungeRequestStateKind,
        ) -> SledExpungeRequest {
            TestSledExpungeRequest {
                sled_id,
                rack_id: self.rack_id,
                ..TestSledExpungeRequest::new(Epoch(tq_epoch), state)
            }
            .insert(db.datastore(), &self.target)
            .await
        }

        fn create_input<'a>(&self, opctx: &'a OpContext) -> CreateInput<'a> {
            self.create_input_for(opctx, self.sled_id, &self.target)
        }

        fn create_input_for<'a>(
            &self,
            opctx: &'a OpContext,
            sled_id: SledUuid,
            baseboard_id: &BaseboardId,
        ) -> CreateInput<'a> {
            CreateInput {
                opctx,
                sled_id,
                rack_id: self.rack_id,
                serial: baseboard_id.serial_number.clone(),
                presence: test_presence(
                    SledExpungeCreationSpSlotSource::Inventory,
                ),
            }
        }

        async fn create_as_admin(
            &self,
            db: &TestDatabase,
        ) -> Result<
            SledExpungeRequestCreateOutcome,
            SledExpungeRequestCreateError,
        > {
            create(db, &self.create_input(db.opctx())).await
        }

        async fn create_writes(&self, db: &TestDatabase) -> CreateWrites {
            let sled_id = self.sled_id;
            let (opctx, datastore) = (db.opctx(), db.datastore());
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let rows = dsl::sled_expunge_request
                .filter(dsl::sled_id.eq(to_db_typed_uuid(sled_id)))
                .order_by(dsl::id)
                .select(DbSledExpungeRequest::as_select())
                .load_async(&*conn)
                .await
                .expect("listed the sled's requests");
            let baseboards = load_baseboards_conn(&conn, &rows)
                .await
                .expect("loaded the requests' baseboards");
            let requests = rows
                .into_iter()
                .map(|row| {
                    row.into_sled_expunge_request(&baseboards)
                        .expect("decoded a request row")
                })
                .collect();
            let configs = datastore
                .tq_list_config(
                    opctx,
                    make_authz_tq(self.rack_id),
                    &DataPageParams::max_page(),
                )
                .await
                .expect("listed the trust quorum configs")
                .into_iter()
                .map(|config| {
                    (config.epoch, TrustQuorumConfigState::from(config.state))
                })
                .collect();
            CreateWrites { requests, configs }
        }

        async fn expunge_sled(&self, db: &TestDatabase) {
            db.datastore()
                .sled_set_policy_to_expunged(
                    db.opctx(),
                    &authz_sled(self.sled_id),
                )
                .await
                .expect("expunged the sled");
        }

        async fn assert_created(
            &self,
            db: &TestDatabase,
            outcome: SledExpungeRequestCreateOutcome,
            presence: SledExpungeCreationPresence,
            before: CreateWrites,
        ) -> SledExpungeRequest {
            let (request, removal_config) = expect_created(outcome);
            let cubby = match presence {
                SledExpungeCreationPresence::Present { sp_slot, source } => {
                    Some(SledExpungeRecordedCubby {
                        slot: sp_slot,
                        source: SledExpungeSpSlotSource::AtCreation(source),
                    })
                }
                SledExpungeCreationPresence::Absent => None,
            };
            assert_eq!(
                request,
                SledExpungeRequest {
                    id: request.id,
                    time_created: request.time_created,
                    time_modified: request.time_created,
                    time_state_updated: request.time_created,
                    rack_id: self.rack_id,
                    sled_id: self.sled_id,
                    hw_baseboard_id: self.target_hw().id(),
                    baseboard_id: self.target.clone(),
                    tq_epoch: Epoch(2),
                    state: SledExpungeRequestState::WaitingForTrustQuorum {
                        cubby,
                        last_error: None,
                    },
                    generation: SledExpungeRequestGeneration::new(),
                },
            );
            assert_eq!(
                db.datastore()
                    .sled_expunge_request_get(db.opctx(), request.id)
                    .await
                    .expect("got the request"),
                request,
            );

            assert_eq!(removal_config.rack_id, self.rack_id);
            assert_eq!(removal_config.epoch, Epoch(2));
            assert_eq!(removal_config.last_committed_epoch, Some(Epoch(1)));
            assert_eq!(removal_config.state, TrustQuorumConfigState::Preparing);
            assert_eq!(
                removal_config.members.keys().cloned().collect::<BTreeSet<_>>(),
                self.members_without(&[&self.target]),
            );
            let mut stored = self.tq(db).config(2).await;
            stored.time_created = removal_config.time_created;
            assert_eq!(stored, removal_config);

            let CreateWrites { mut requests, mut configs } = before;
            requests.push(request.clone());
            requests.sort_by_key(|request| request.id);
            configs.push((2, TrustQuorumConfigState::Preparing));
            assert_eq!(
                self.create_writes(db).await,
                CreateWrites { requests, configs },
            );
            request
        }
    }

    #[derive(Clone)]
    struct CreateInput<'a> {
        opctx: &'a OpContext,
        sled_id: SledUuid,
        rack_id: RackUuid,
        serial: String,
        presence: SledExpungeCreationPresence,
    }

    fn test_presence(
        source: SledExpungeCreationSpSlotSource,
    ) -> SledExpungeCreationPresence {
        SledExpungeCreationPresence::Present { sp_slot: TEST_SP_SLOT, source }
    }

    async fn create(
        db: &TestDatabase,
        input: &CreateInput<'_>,
    ) -> Result<SledExpungeRequestCreateOutcome, SledExpungeRequestCreateError>
    {
        db.datastore()
            .sled_expunge_request_create(
                input.opctx,
                &authz_sled(input.sled_id),
                &make_authz_tq(input.rack_id),
                &input.serial,
                input.presence,
            )
            .await
    }

    #[derive(Debug, PartialEq, Eq)]
    struct CreateWrites {
        requests: Vec<SledExpungeRequest>,
        configs: Vec<(i64, TrustQuorumConfigState)>,
    }

    #[track_caller]
    fn expect_created(
        outcome: SledExpungeRequestCreateOutcome,
    ) -> (SledExpungeRequest, TrustQuorumConfig) {
        match outcome {
            SledExpungeRequestCreateOutcome::Created {
                request,
                removal_config,
            } => (request, *removal_config),
            SledExpungeRequestCreateOutcome::Existing { request } => {
                panic!(
                    "created a new request, not an existing one: {request:?}"
                )
            }
        }
    }

    #[tokio::test]
    async fn test_sled_expunge_request_create() {
        let logctx = dev::test_setup_log("test_sled_expunge_request_create");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // If the same request is sent again, we don't write anything even if
        // the probe indicates something is different.
        {
            let fixture = RackFixture::new(&db).await;
            let presence =
                test_presence(SledExpungeCreationSpSlotSource::Inventory);
            let input = CreateInput { presence, ..fixture.create_input(opctx) };
            let before = fixture.create_writes(&db).await;
            let request = fixture
                .assert_created(
                    &db,
                    create(&db, &input).await.expect("created a request"),
                    presence,
                    before,
                )
                .await;

            let retry_input = CreateInput {
                presence: SledExpungeCreationPresence::Absent,
                ..fixture.create_input(opctx)
            };
            let writes = fixture.create_writes(&db).await;
            assert_eq!(
                create(&db, &retry_input).await.expect("retry succeeds"),
                SledExpungeRequestCreateOutcome::Existing {
                    request: request.clone(),
                },
            );
            assert_eq!(fixture.create_writes(&db).await, writes);

            fixture.tq(&db).commit(2).await;
            let writes = fixture.create_writes(&db).await;
            assert_eq!(
                create(&db, &input)
                    .await
                    .expect("retry succeeds once the sled is not a member"),
                SledExpungeRequestCreateOutcome::Existing { request },
            );
            assert_eq!(fixture.create_writes(&db).await, writes);
        }

        // An earlier aborted request or removal don't block new requests from
        // occurring.
        let fixture = RackFixture::new(&db).await;
        fixture.propose_removal(&db).await;
        datastore
            .tq_abort_config(
                opctx,
                make_authz_tq(fixture.rack_id),
                Epoch(2),
                TrustQuorumAbortKind::Operator,
                "test abort".to_string(),
            )
            .await
            .expect("aborted epoch 2");
        let aborted = fixture
            .insert_request(&db, 2, SledExpungeRequestStateKind::Aborted)
            .await;
        let (request, removal_config) = expect_created(
            fixture
                .create_as_admin(&db)
                .await
                .expect("created after an aborted request and removal"),
        );
        assert_ne!(request.id, aborted.id);
        assert_eq!(request.tq_epoch, Epoch(3));
        assert_eq!(removal_config.epoch, Epoch(3));
        assert_eq!(removal_config.last_committed_epoch, Some(Epoch(1)));
        let writes = fixture.create_writes(&db).await;
        assert_eq!(
            writes.requests.len(),
            2,
            "the aborted request and the new one",
        );
        assert_eq!(
            writes.configs,
            vec![
                (1, TrustQuorumConfigState::Committed),
                (2, TrustQuorumConfigState::Aborted),
                (3, TrustQuorumConfigState::Preparing),
            ],
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// The name of a unique index that
    /// `test_sled_expunge_request_create_commits_base_partially` adds to the
    /// request table, to make expunge request creation's insert of the request
    /// row fail.
    ///
    /// In production, once creation's checks have passed, that insert can only
    /// fail for very unlikely TOCTOU reasons.
    const TEST_REJECT_INDEX: &str = "test_reject_sled_expunge_request_epoch";

    #[tokio::test]
    async fn test_sled_expunge_request_create_commits_base_partially() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_request_create_commits_base_partially",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let fixture = RackFixture::new(&db).await;
        let other = BaseboardId::from(fixture.hw_ids[1].clone());
        fixture
            .tq(&db)
            .propose(2, 1, &fixture.members_without(&[&other]))
            .await;
        fixture.tq(&db).ack_all_prepares(2).await;
        let committing = fixture.tq(&db).config(2).await;
        let min_acks = usize::from(committing.threshold.0)
            + usize::from(committing.commit_crash_tolerance);
        assert!(min_acks < committing.members.len());
        assert_eq!(
            datastore
                .tq_update_commit_status(
                    opctx,
                    make_authz_tq(fixture.rack_id),
                    Epoch(2),
                    committing.members.keys().take(min_acks).cloned().collect(),
                )
                .await
                .expect("acked K+Z commits"),
            TrustQuorumConfigState::Committing,
        );

        // Make the insert of the request row fail, and ensure that all of this
        // work is occurring in a transaction, i.e. that the following are
        // rolled back:
        //
        // * The move of TQ epoch 2 to `CommittedPartially`.
        // * The new TQ config.
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        diesel::sql_query(format!(
            "CREATE UNIQUE INDEX {TEST_REJECT_INDEX} \
             ON omicron.public.sled_expunge_request (rack_id, tq_epoch)"
        ))
        .execute_async(&*conn)
        .await
        .expect("created the test-only unique index");
        let at_epoch = TestSledExpungeRequest {
            rack_id: fixture.rack_id,
            ..TestSledExpungeRequest::new(
                Epoch(3),
                SledExpungeRequestStateKind::Done,
            )
        }
        .insert(datastore, &unique_baseboard())
        .await;
        let before = fixture.create_writes(&db).await;
        let error = create(&db, &fixture.create_input(opctx))
            .await
            .expect_err("the test-only index rejects the request row");
        let SledExpungeRequestCreateError::Other(Error::InternalError {
            internal_message,
        }) = &error
        else {
            panic!("a unique violation is an internal error: {error:?}");
        };
        assert!(
            internal_message.contains(TEST_REJECT_INDEX),
            "the internal error names {TEST_REJECT_INDEX}: {internal_message}",
        );
        let after = fixture.create_writes(&db).await;
        assert_eq!(after, before);
        assert_eq!(
            after.configs,
            vec![
                (1, TrustQuorumConfigState::Committed),
                (2, TrustQuorumConfigState::Committing),
            ],
        );
        diesel::delete(dsl::sled_expunge_request)
            .filter(dsl::id.eq(to_db_typed_uuid(at_epoch.id)))
            .execute_async(&*conn)
            .await
            .expect("deleted the request at the removal epoch");

        let (request, removal_config) = expect_created(
            fixture.create_as_admin(&db).await.expect("created a request"),
        );
        assert_eq!(request.tq_epoch, Epoch(3));
        assert_eq!(removal_config.last_committed_epoch, Some(Epoch(2)));
        assert_eq!(
            fixture.create_writes(&db).await.configs,
            vec![
                (1, TrustQuorumConfigState::Committed),
                (2, TrustQuorumConfigState::CommittedPartially),
                (3, TrustQuorumConfigState::Preparing),
            ],
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    const WRONG_SERIAL: &str = "not-the-serial";

    /// A way in which a test scenario differs from the default
    /// fixture.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, VariantArray)]
    enum Condition {
        /// The sled is marked non-provisionable. (This has no impact.)
        NonProvisionable,
        /// The sled is missing from the database.
        MissingSled,
        /// The sled has the wrong serial.
        WrongSerial,
        /// The sled already has an unfinished request.
        Unfinished,
        /// The sled is expunged. (This also inserts a finished request.)
        Expunged,
        /// There's an unfinished request for the baseboard.
        BaseboardHasUnfinishedRequest,
        /// The rack is still on LRTQ.
        Lrtq,
        /// The TQ configuration is still Preparing.
        StillPreparing,
        /// There are too few TQ commit acks for us to move forward.
        TooFewCommitAcks,
        /// The sled is not a member of the TQ.
        NotMember,
        /// Expunging this sled would drop TQ below the minimum size.
        MinimumMembers,
    }

    #[derive(Clone, Copy, Debug)]
    enum Expect {
        Created,
        OutcomeOf(Condition),
    }

    struct CaseSetup {
        fixture: RackFixture,
        missing_sled_id: SledUuid,
        unfinished: Option<SledExpungeRequest>,
        done: Option<SledExpungeRequest>,
        blocking: Option<SledExpungeRequest>,
        in_flight: Option<TrustQuorumConfig>,
    }

    impl CaseSetup {
        async fn new(db: &TestDatabase, conditions: &[Condition]) -> Self {
            let (opctx, datastore) = (db.opctx(), db.datastore());

            let fixture = if conditions.contains(&Condition::Lrtq) {
                RackFixture::with_members(db, 10, FixtureTrustQuorum::Lrtq)
                    .await
            } else if conditions.contains(&Condition::MinimumMembers) {
                RackFixture::with_members(
                    db,
                    TRUST_QUORUM_MIN_MEMBERS,
                    FixtureTrustQuorum::Rss,
                )
                .await
            } else {
                RackFixture::new(db).await
            };

            let (base_epoch, base_members) =
                if conditions.contains(&Condition::NotMember) {
                    let without = fixture.members_without(&[&fixture.target]);
                    fixture.tq(db).propose(2, 1, &without).await;
                    fixture.tq(db).commit(2).await;
                    (2, without)
                } else {
                    (1, fixture.members.clone())
                };
            let in_flight_epoch = base_epoch + 1;
            let in_flight = if conditions.contains(&Condition::StillPreparing)
                || conditions.contains(&Condition::TooFewCommitAcks)
            {
                fixture
                    .tq(db)
                    .propose(in_flight_epoch, base_epoch, &base_members)
                    .await;
                if conditions.contains(&Condition::TooFewCommitAcks) {
                    fixture.tq(db).ack_all_prepares(in_flight_epoch).await;
                }
                Some(fixture.tq(db).config(in_flight_epoch).await)
            } else {
                None
            };

            if conditions.contains(&Condition::NonProvisionable) {
                datastore
                    .sled_set_provision_policy(
                        opctx,
                        &authz_sled(fixture.sled_id),
                        SledProvisionPolicy::NonProvisionable,
                    )
                    .await
                    .expect("made the sled non-provisionable");
            }
            let done = if conditions.contains(&Condition::Expunged) {
                let done = fixture
                    .insert_request(db, 98, SledExpungeRequestStateKind::Done)
                    .await;
                fixture.expunge_sled(db).await;
                Some(done)
            } else {
                None
            };
            let unfinished = if conditions.contains(&Condition::Unfinished) {
                Some(
                    fixture
                        .insert_request(
                            db,
                            99,
                            SledExpungeRequestStateKind::WaitingForTrustQuorum,
                        )
                        .await,
                )
            } else {
                None
            };
            let blocking = if conditions
                .contains(&Condition::BaseboardHasUnfinishedRequest)
            {
                Some(
                    TestSledExpungeRequest::new(
                        Epoch(99),
                        SledExpungeRequestStateKind::PoweringOff,
                    )
                    .insert(datastore, &fixture.target)
                    .await,
                )
            } else {
                None
            };

            Self {
                fixture,
                missing_sled_id: SledUuid::new_v4(),
                unfinished,
                done,
                blocking,
                in_flight,
            }
        }

        fn input<'a>(
            &self,
            opctx: &'a OpContext,
            conditions: &[Condition],
        ) -> CreateInput<'a> {
            let fixture = &self.fixture;

            CreateInput {
                opctx,
                sled_id: if conditions.contains(&Condition::MissingSled) {
                    self.missing_sled_id
                } else {
                    fixture.sled_id
                },
                rack_id: fixture.rack_id,
                serial: if conditions.contains(&Condition::WrongSerial) {
                    WRONG_SERIAL.to_string()
                } else {
                    fixture.target.serial_number.clone()
                },
                presence: test_presence(
                    SledExpungeCreationSpSlotSource::Inventory,
                ),
            }
        }

        /// Returns the outcome that `condition` produces when it's the first
        /// check that fails.
        fn outcome_of(
            &self,
            condition: Condition,
        ) -> Result<
            SledExpungeRequestCreateOutcome,
            SledExpungeRequestCreateError,
        > {
            let fixture = &self.fixture;
            let sled_id = fixture.sled_id;
            let refused =
                |refusal| Err(SledExpungeRequestCreateError::Refused(refusal));
            let other =
                |error| Err(SledExpungeRequestCreateError::Other(error));
            match condition {
                Condition::NonProvisionable => {
                    panic!("a non-provisionable sled is accepted")
                }
                Condition::MissingSled => other(Error::ObjectNotFound {
                    type_name: ResourceType::Sled,
                    lookup_type: LookupType::ById(
                        self.missing_sled_id.into_untyped_uuid(),
                    ),
                }),
                Condition::WrongSerial => {
                    refused(SledExpungeRefusal::SerialMismatch {
                        sled_id,
                        acknowledged_serial: WRONG_SERIAL.to_string(),
                    })
                }
                Condition::Unfinished => {
                    Ok(SledExpungeRequestCreateOutcome::Existing {
                        request: self
                            .unfinished
                            .clone()
                            .expect("an unfinished request was set up"),
                    })
                }
                Condition::Expunged => {
                    let done =
                        self.done.as_ref().expect("a done request was set up");
                    refused(SledExpungeRefusal::NotExpungeable {
                        sled_id,
                        policy: SledPolicy::Expunged,
                        state:
                            nexus_types::external_api::sled::SledState::Active,
                        latest_finished_request: Some(
                            FinishedSledExpungeRequest {
                                id: done.id,
                                state: SledExpungeRequestFinishedState::Done,
                            },
                        ),
                    })
                }
                Condition::BaseboardHasUnfinishedRequest => {
                    let blocking = self
                        .blocking
                        .as_ref()
                        .expect("a blocking request was set up");
                    refused(SledExpungeRefusal::BaseboardHasUnfinishedRequest {
                        sled_id,
                        baseboard_id: blocking.baseboard_id.clone(),
                        request_id: blocking.id,
                        request_sled_id: blocking.sled_id,
                        request_state: blocking.state.kind(),
                    })
                }
                Condition::Lrtq => other(Error::conflict(format!(
                    "Missing trust quorum configurations for rack {}. \
                     Upgrade to trust quorum required.",
                    fixture.rack_id,
                ))),
                Condition::StillPreparing => {
                    let in_flight = self
                        .in_flight
                        .as_ref()
                        .expect("an in-flight config was set up");
                    other(Error::conflict(format!(
                        "Trust quorum reconfiguration in progress: still \
                         preparing in epoch {}. Wait for it to finish and \
                         retry, or abort it to reconfigure now.",
                        in_flight.epoch,
                    )))
                }
                Condition::TooFewCommitAcks => {
                    let in_flight = self
                        .in_flight
                        .as_ref()
                        .expect("an in-flight config was set up");
                    other(Error::conflict(format!(
                        "Trust quorum reconfiguration in progress: not \
                         enough nodes have acked commit in epoch {}. \
                         Expected at least {} acks, Got {} acks. If this \
                         persists please contact Oxide support.",
                        in_flight.epoch,
                        usize::from(in_flight.threshold.0)
                            + usize::from(in_flight.commit_crash_tolerance),
                        in_flight.acked_commits(),
                    )))
                }
                Condition::NotMember => {
                    refused(SledExpungeRefusal::NotTrustQuorumMember {
                        sled_id,
                        baseboard_id: fixture.target.clone(),
                        rack_id: fixture.rack_id,
                        epoch: Epoch(2),
                    })
                }
                Condition::MinimumMembers => {
                    refused(SledExpungeRefusal::TooFewTrustQuorumMembers {
                        sled_id,
                        rack_id: fixture.rack_id,
                        num_members: TRUST_QUORUM_MIN_MEMBERS,
                    })
                }
            }
        }
    }

    /// Test refusal conditions for expunging a sled.
    ///
    /// For the most part we don't test the actual order of refusal checks
    /// because it's not hugely relevant. But in a few cases we do, in
    /// particular when there are behavior changes and not just different
    /// messages. See inline comments for details.
    #[tokio::test]
    async fn test_sled_expunge_request_create_refusals() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_create_refusals");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;

        let cases: &[(&[Condition], Expect)] = &[
            (&[], Expect::Created),
            (&[Condition::NonProvisionable], Expect::Created),
            // Each condition on its own.
            (
                &[Condition::MissingSled],
                Expect::OutcomeOf(Condition::MissingSled),
            ),
            (
                &[Condition::WrongSerial],
                Expect::OutcomeOf(Condition::WrongSerial),
            ),
            (
                &[Condition::Unfinished],
                Expect::OutcomeOf(Condition::Unfinished),
            ),
            (&[Condition::Expunged], Expect::OutcomeOf(Condition::Expunged)),
            (
                &[Condition::BaseboardHasUnfinishedRequest],
                Expect::OutcomeOf(Condition::BaseboardHasUnfinishedRequest),
            ),
            (&[Condition::Lrtq], Expect::OutcomeOf(Condition::Lrtq)),
            (
                &[Condition::StillPreparing],
                Expect::OutcomeOf(Condition::StillPreparing),
            ),
            (
                &[Condition::TooFewCommitAcks],
                Expect::OutcomeOf(Condition::TooFewCommitAcks),
            ),
            (&[Condition::NotMember], Expect::OutcomeOf(Condition::NotMember)),
            (
                &[Condition::MinimumMembers],
                Expect::OutcomeOf(Condition::MinimumMembers),
            ),
            // Combinations where the order of checks changes behavior.
            //
            // - An incorrect serial number is refused even when the sled has an
            //   unfinished request.
            (
                &[Condition::WrongSerial, Condition::Unfinished],
                Expect::OutcomeOf(Condition::WrongSerial),
            ),
            // - Retrying a request returns the existing one even if expungement
            //   has completed.
            (
                &[Condition::Unfinished, Condition::Expunged],
                Expect::OutcomeOf(Condition::Unfinished),
            ),
            // - Retrying a request returns the existing one even if the sled is
            //   not a TQ member.
            (
                &[Condition::Unfinished, Condition::NotMember],
                Expect::OutcomeOf(Condition::Unfinished),
            ),
        ];

        for condition in Condition::VARIANTS {
            assert!(
                cases
                    .iter()
                    .any(|(conditions, _)| conditions.contains(condition)),
                "condition {condition:?} is covered by at least one case",
            );
        }

        for &(conditions, expect) in cases {
            // Note that each case starts with a new rack ID, which effectively
            // provides a clean slate -- there are no data dependencies between
            // the cases.
            let setup = CaseSetup::new(&db, conditions).await;
            let fixture = &setup.fixture;
            let input = setup.input(db.opctx(), conditions);
            let before = fixture.create_writes(&db).await;
            let outcome = create(&db, &input).await;
            match expect {
                Expect::Created => {
                    fixture
                        .assert_created(
                            &db,
                            outcome.expect("created a request"),
                            test_presence(
                                SledExpungeCreationSpSlotSource::Inventory,
                            ),
                            before,
                        )
                        .await;
                }
                Expect::OutcomeOf(condition) => {
                    assert_eq!(
                        outcome,
                        setup.outcome_of(condition),
                        "conditions {conditions:?}",
                    );
                    assert_eq!(
                        fixture.create_writes(&db).await,
                        before,
                        "conditions {conditions:?}",
                    );
                }
            }
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Updates to existing requests ---

    const PREVIOUS_LAST_ERROR: &str = "previous last error";
    const NEW_LAST_ERROR: &str = "new last error";
    const OTHER_SP_SLOT: u16 = TEST_SP_SLOT + 1;

    fn inventory_cubby() -> SledExpungeRecordedCubby {
        SledExpungeRecordedCubby {
            slot: TEST_SP_SLOT,
            source: SledExpungeSpSlotSource::AtCreation(
                SledExpungeCreationSpSlotSource::Inventory,
            ),
        }
    }

    /// Inserts a request in `state`, gives it a previous `last_error`, and
    /// backdates it so that a write's new `time_modified` is later. Returns
    /// the current copy.
    async fn insert_for_update(
        db: &TestDatabase,
        opctx: &OpContext,
        state: SledExpungeRequestStateKind,
        sp_slot: Option<u16>,
    ) -> SledExpungeRequest {
        let datastore = db.datastore();
        let request = TestSledExpungeRequest {
            sp_slot,
            ..TestSledExpungeRequest::new(Epoch(1), state)
        }
        .insert(datastore, &unique_baseboard())
        .await;
        let request =
            set_last_error(db, opctx, &request, PREVIOUS_LAST_ERROR).await;
        backdate_sled_expunge_request(datastore, &request).await
    }

    #[derive(Clone, Copy, Debug)]
    enum UpdateKind {
        Transition,
        SetLastError,
    }

    /// Checks that an existing request was successfully updated.
    ///
    /// - The datastore returned the stored row as `Updated`.
    /// - The row has the expected state.
    /// - The generation went up by one, and `time_modified` moved forward.
    /// - A transition moved `time_state_updated` to the new `time_modified`.
    ///   Setting `last_error` left `time_state_updated` alone.
    async fn assert_updated(
        datastore: &DataStore,
        opctx: &OpContext,
        outcome: SledExpungeRequestUpdateOutcome,
        before: &SledExpungeRequest,
        expected_state: SledExpungeRequestState,
        update: UpdateKind,
        context: &str,
    ) {
        let after = datastore
            .sled_expunge_request_get(opctx, before.id)
            .await
            .expect("got the request");
        assert_eq!(
            outcome,
            SledExpungeRequestUpdateOutcome::Updated { request: after.clone() },
            "{context}",
        );
        assert_eq!(after.generation, before.generation.next(), "{context}");
        assert!(after.time_modified > before.time_modified, "{context}");
        assert_eq!(after.state, expected_state, "{context}");
        let expected_time_state_updated = match update {
            UpdateKind::Transition => after.time_modified,
            UpdateKind::SetLastError => before.time_state_updated,
        };
        assert_eq!(
            after.time_state_updated, expected_time_state_updated,
            "{context}",
        );
    }

    /// Runs tests for each kind of update:
    ///
    /// - advance to a new state
    /// - abort
    /// - record invariant violation
    /// - set last error
    ///
    /// Each update is performed on a request in a state where that call is
    /// allowed, and the stored row is checked afterwards.
    #[tokio::test]
    async fn test_sled_expunge_request_updates() {
        let logctx = dev::test_setup_log("test_sled_expunge_request_updates");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let opctx = &opctx_as(&db, authn::Context::internal_api());
        let cubby = Some(inventory_cubby());

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::WaitingForTrustQuorum,
            Some(TEST_SP_SLOT),
        )
        .await;
        let outcome = datastore
            .sled_expunge_request_to_powering_off(opctx, &before)
            .await
            .expect("advanced to powering_off");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::PoweringOff { cubby, last_error: None },
            UpdateKind::Transition,
            "advance to powering_off",
        )
        .await;

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::PoweringOff,
            Some(TEST_SP_SLOT),
        )
        .await;
        let outcome = datastore
            .sled_expunge_request_to_expunging(
                opctx,
                &before,
                SledExpungePowerOffOutcome::PoweredOff,
            )
            .await
            .expect("advanced to expunging");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::Expunging {
                power_off: SledExpungePowerOff::PoweredOff {
                    cubby: inventory_cubby(),
                },
                last_error: None,
            },
            UpdateKind::Transition,
            "advance to expunging in a cubby",
        )
        .await;

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::PoweringOff,
            None,
        )
        .await;
        let outcome = datastore
            .sled_expunge_request_to_expunging(
                opctx,
                &before,
                SledExpungePowerOffOutcome::NotFound,
            )
            .await
            .expect("advanced to expunging");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::Expunging {
                power_off: SledExpungePowerOff::NotFound {
                    last_known_cubby: None,
                },
                last_error: None,
            },
            UpdateKind::Transition,
            "advance to expunging, not found",
        )
        .await;

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::WaitingForTrustQuorum,
            Some(TEST_SP_SLOT),
        )
        .await;
        let outcome = datastore
            .sled_expunge_request_abort(
                opctx,
                &before,
                TEST_ABORT_KIND,
                TEST_ABORT_REASON.to_string(),
            )
            .await
            .expect("aborted");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::Aborted {
                cubby,
                kind: TEST_ABORT_KIND,
                reason: TEST_ABORT_REASON.to_string(),
            },
            UpdateKind::Transition,
            "abort",
        )
        .await;

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::PoweringOff,
            Some(TEST_SP_SLOT),
        )
        .await;
        let outcome = datastore
            .sled_expunge_request_record_invariant_violation(
                opctx,
                &before,
                TEST_INVARIANT_VIOLATION_REASON.to_string(),
            )
            .await
            .expect("recorded an invariant violation");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::InvariantViolation {
                power_off: SledExpungePowerOffProgress::Pending { cubby },
                reason: TEST_INVARIANT_VIOLATION_REASON.to_string(),
            },
            UpdateKind::Transition,
            "invariant violation while powering off",
        )
        .await;

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::Expunging,
            Some(TEST_SP_SLOT),
        )
        .await;
        let SledExpungeRequestState::Expunging { power_off, .. } = before.state
        else {
            panic!("inserted an expunging request: {before:?}");
        };
        let outcome = datastore
            .sled_expunge_request_record_invariant_violation(
                opctx,
                &before,
                TEST_INVARIANT_VIOLATION_REASON.to_string(),
            )
            .await
            .expect("recorded an invariant violation");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::InvariantViolation {
                power_off: SledExpungePowerOffProgress::Settled(power_off),
                reason: TEST_INVARIANT_VIOLATION_REASON.to_string(),
            },
            UpdateKind::Transition,
            "invariant violation while expunging",
        )
        .await;

        let before = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::PoweringOff,
            Some(TEST_SP_SLOT),
        )
        .await;
        let outcome = datastore
            .sled_expunge_request_set_last_error(
                opctx,
                &before,
                NEW_LAST_ERROR.to_string(),
            )
            .await
            .expect("set last_error");
        assert_updated(
            datastore,
            opctx,
            outcome,
            &before,
            SledExpungeRequestState::PoweringOff {
                cubby,
                last_error: Some(NEW_LAST_ERROR.to_string()),
            },
            UpdateKind::SetLastError,
            "set last_error",
        )
        .await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests the ways in which updates are refused.
    #[tokio::test]
    async fn test_sled_expunge_request_update_refusals() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_update_refusals");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let opctx = &opctx_as(&db, authn::Context::internal_api());

        // The request is updated after we read it (e.g. by another Nexus
        // instance).
        let stale = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::WaitingForTrustQuorum,
            Some(TEST_SP_SLOT),
        )
        .await;
        // Simulate a stale read by writing to the row again -- we choose
        // backdating for convenience but any other generation bump would also
        // work.
        let current = backdate_sled_expunge_request(datastore, &stale).await;
        let current_row = fetch_row(datastore, &current).await;
        assert_eq!(
            datastore
                .sled_expunge_request_to_powering_off(opctx, &stale,)
                .await
                .expect("a stale write returns Ok"),
            SledExpungeRequestUpdateOutcome::Stale { current: current.clone() },
        );
        assert_eq!(fetch_row(datastore, &current).await, current_row);

        let powering_off = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::PoweringOff,
            Some(TEST_SP_SLOT),
        )
        .await;
        let powering_off_row = fetch_row(datastore, &powering_off).await;
        // Abort isn't legal from `powering_off`, so this is a programming error.
        let result = datastore
            .sled_expunge_request_abort(
                opctx,
                &powering_off,
                TEST_ABORT_KIND,
                TEST_ABORT_REASON.to_string(),
            )
            .await;
        let Err(Error::InternalError { .. }) = result else {
            panic!("aborting a powering_off copy: {result:?}");
        };
        assert_eq!(fetch_row(datastore, &powering_off).await, powering_off_row);

        // `powered_off` on a request with no recorded cubby is refused by a
        // CHECK constraint.
        let no_cubby = insert_for_update(
            &db,
            opctx,
            SledExpungeRequestStateKind::PoweringOff,
            None,
        )
        .await;
        let no_cubby_row = fetch_row(datastore, &no_cubby).await;
        let result = datastore
            .sled_expunge_request_to_expunging(
                opctx,
                &no_cubby,
                SledExpungePowerOffOutcome::PoweredOff,
            )
            .await;
        let Err(Error::InternalError { .. }) = result else {
            panic!(
                "moving to expunging with powered_off and no recorded \
                 cubby is an internal error: {result:?}"
            );
        };
        assert_eq!(fetch_row(datastore, &no_cubby).await, no_cubby_row);

        // A request that doesn't exist.
        let missing_baseboard = HwBaseboardId::from(unique_baseboard());
        let missing = decode(
            TestSledExpungeRequest::new(
                Epoch(2),
                SledExpungeRequestStateKind::PoweringOff,
            )
            .build(missing_baseboard.id()),
            missing_baseboard,
        );
        let not_found = Error::ObjectNotFound {
            type_name: ResourceType::SledExpungeRequest,
            lookup_type: LookupType::ById(missing.id.into_untyped_uuid()),
        };
        assert_eq!(
            datastore
                .sled_expunge_request_record_invariant_violation(
                    opctx,
                    &missing,
                    TEST_INVARIANT_VIOLATION_REASON.to_string(),
                )
                .await
                .expect_err("a write to a missing request fails"),
            not_found,
        );
        assert_eq!(
            datastore
                .sled_expunge_request_record_sp_slot(
                    opctx,
                    &missing,
                    SledExpungeRecordedCubby {
                        slot: OTHER_SP_SLOT,
                        source: SledExpungeSpSlotSource::Relocated,
                    },
                )
                .await
                .expect_err("recording a cubby on a missing request fails"),
            not_found,
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_sled_expunge_request_record_sp_slot() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_record_sp_slot");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let opctx = &opctx_as(&db, authn::Context::internal_api());
        let recorded = OTHER_SP_SLOT;

        for (&state, sp_slot) in iproduct!(
            SledExpungeRequestStateKind::ALL,
            [None, Some(TEST_SP_SLOT)]
        ) {
            let request = TestSledExpungeRequest {
                sp_slot,
                ..TestSledExpungeRequest::new(Epoch(1), state)
            }
            .insert(datastore, &unique_baseboard())
            .await;
            let request = match state.as_unfinished() {
                Some(_) => {
                    set_last_error(&db, opctx, &request, NEW_LAST_ERROR).await
                }
                None => request,
            };
            let before =
                backdate_sled_expunge_request(datastore, &request).await;
            let before_row = fetch_row(datastore, &before).await;
            let context = format!("{state} with sp_slot {sp_slot:?}");
            let expected_source = match sp_slot {
                None => SledExpungeSpSlotSource::FoundAfterAbsent,
                Some(_) => SledExpungeSpSlotSource::Relocated,
            };
            let cubby = SledExpungeRecordedCubby {
                slot: recorded,
                source: expected_source,
            };

            let result = datastore
                .sled_expunge_request_record_sp_slot(opctx, &before, cubby)
                .await;
            let records = match state {
                SledExpungeRequestStateKind::PoweringOff => true,
                SledExpungeRequestStateKind::WaitingForTrustQuorum
                | SledExpungeRequestStateKind::Expunging
                | SledExpungeRequestStateKind::Done
                | SledExpungeRequestStateKind::Aborted
                | SledExpungeRequestStateKind::InvariantViolation => false,
            };
            // A new SP slot can only be recorded in the `powering_off` state.
            if !records {
                let Err(Error::InternalError { .. }) = result else {
                    panic!(
                        "{context}: recording a slot in this state is an \
                         internal error: {result:?}"
                    );
                };
                assert_eq!(
                    datastore
                        .sled_expunge_request_get(opctx, before.id)
                        .await
                        .expect("got the request"),
                    before,
                    "{context}",
                );
                continue;
            }
            let outcome =
                result.unwrap_or_else(|error| panic!("{context}: {error}"));

            let after_row = fetch_row(datastore, &before).await;
            let after = decode_with_baseboard_of(after_row.clone(), &before);
            assert_eq!(
                outcome,
                SledExpungeRequestUpdateOutcome::Updated {
                    request: after.clone()
                },
                "{context}",
            );
            assert!(
                after.time_modified > before.time_modified,
                "{context}: recording sp_slot moves time_modified forward",
            );
            assert_eq!(
                after.time_state_updated, before.time_state_updated,
                "{context}: recording sp_slot leaves time_state_updated alone",
            );
            assert_eq!(
                after_row,
                DbSledExpungeRequest {
                    sp_slot: Some(SpMgsSlot::from(recorded)),
                    sp_slot_source: Some(DbSledExpungeSpSlotSource::from(
                        expected_source
                    )),
                    identity: SledExpungeRequestIdentity {
                        time_modified: after_row.identity.time_modified,
                        ..before_row.identity.clone()
                    },
                    generation: after_row.generation,
                    ..before_row
                },
                "{context}",
            );
            assert_eq!(
                after.generation,
                before.generation.next(),
                "{context}: recording sp_slot bumps the generation",
            );

            // Setting the same slot again is treated as a programming error (we
            // want the caller to check before doing a generation bump).
            assert_eq!(
                datastore
                    .sled_expunge_request_record_sp_slot(opctx, &after, cubby)
                    .await
                    .expect_err("recording the same slot again fails"),
                Error::internal_error(format!(
                    "cannot record new cubby {recorded} for {}: it is the \
                     same cubby that was previously recorded",
                    sled_expunge_request_context(&after),
                )),
                "{context}",
            );
            assert_eq!(
                datastore
                    .sled_expunge_request_get(opctx, after.id)
                    .await
                    .expect("got the request"),
                after,
                "{context}",
            );
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Unfinished requests by baseboard ---

    #[tokio::test]
    async fn test_lookup_unfinished_sled_expunge_requests_matches_ids() {
        let logctx = dev::test_setup_log(
            "test_lookup_unfinished_sled_expunge_requests_matches_ids",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let [queried, not_queried, queried_finished] =
            create_hw_baseboard_ids(&db, 3)
                .await
                .into_iter()
                .map(BaseboardId::from)
                .collect::<Vec<_>>()
                .try_into()
                .expect("three baseboards");

        let queried_unfinished = TestSledExpungeRequest::new(
            Epoch(1),
            SledExpungeRequestStateKind::PoweringOff,
        )
        .insert(datastore, &queried)
        .await;
        TestSledExpungeRequest::new(
            Epoch(2),
            SledExpungeRequestStateKind::WaitingForTrustQuorum,
        )
        .insert(datastore, &not_queried)
        .await;
        // These two requests are finished -- the query for unfinished
        // baseboards must not return them.
        TestSledExpungeRequest::new(
            Epoch(3),
            SledExpungeRequestStateKind::Aborted,
        )
        .insert(datastore, &queried)
        .await;
        let finished = TestSledExpungeRequest::new(
            Epoch(4),
            SledExpungeRequestStateKind::InvariantViolation,
        )
        .insert(datastore, &queried_finished)
        .await;

        let found =
            DataStore::sled_expunge_request_unfinished_for_baseboards_conn(
                &conn,
                vec![
                    queried_unfinished.hw_baseboard_id,
                    finished.hw_baseboard_id,
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            found,
            vec![queried_unfinished],
            "only the queried unfinished request is returned",
        );

        let found =
            DataStore::sled_expunge_request_unfinished_for_baseboards_conn(
                &conn,
                Vec::new(),
            )
            .await
            .unwrap();
        assert!(found.is_empty(), "no members match no requests: {found:?}");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- TQ removal status ---

    /// Inserts a request for the fixture's sled at `tq_epoch`, and checks that
    /// its removal status is `expected`.
    async fn assert_tq_removal_status(
        db: &TestDatabase,
        fixture: &RackFixture,
        tq_epoch: u64,
        expected: SledTqRemovalStatusOutcome,
    ) {
        let datastore = db.datastore();
        let opctx = opctx_as(db, authn::Context::internal_api());
        let request = fixture
            .insert_request(
                db,
                tq_epoch,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        assert_eq!(
            datastore
                .sled_expunge_request_tq_removal_status(&opctx, &request)
                .await
                .expect("checked the removal status"),
            expected,
        );
    }

    #[tokio::test]
    async fn test_sled_expunge_request_tq_removal_status() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_request_tq_removal_status");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();

        // Note that each case below starts with a new rack ID, which
        // effectively provides a clean slate -- there are no data dependencies
        // between the cases.

        // Case: The removal is proposed but not yet committed. No member has
        // acknowledged it yet.
        let fixture = RackFixture::new(&db).await;
        fixture.propose_removal(&db).await;
        let config = fixture.tq(&db).config(2).await;
        assert_tq_removal_status(
            &db,
            &fixture,
            2,
            SledTqRemovalStatusOutcome::Status(
                SledTqRemovalStatus::RemovalPreparing(SledTqRemovalPreparing {
                    rack_id: config.rack_id,
                    epoch: config.epoch,
                    coordinator: config.coordinator.clone(),
                    min_acks: usize::from(config.threshold.0)
                        + usize::from(config.commit_crash_tolerance),
                    acknowledged: BTreeSet::new(),
                    unacknowledged: fixture.members_without(&[&fixture.target]),
                }),
            ),
        )
        .await;

        // Case: The removal is aborted.
        let fixture = RackFixture::new(&db).await;
        fixture.propose_removal(&db).await;
        datastore
            .tq_abort_config(
                db.opctx(),
                make_authz_tq(fixture.rack_id),
                Epoch(2),
                TrustQuorumAbortKind::CoordinatorNotInService,
                "test".to_string(),
            )
            .await
            .expect("aborted the removal");
        assert_tq_removal_status(
            &db,
            &fixture,
            2,
            SledTqRemovalStatusOutcome::Status(
                SledTqRemovalStatus::RemovalAborted {
                    kind: TrustQuorumAbortKind::CoordinatorNotInService,
                    reason: "test".to_string(),
                },
            ),
        )
        .await;

        // Case: The epoch does not have an associated TQ config.
        let fixture = RackFixture::new(&db).await;
        fixture.propose_removal(&db).await;
        assert_tq_removal_status(
            &db,
            &fixture,
            9,
            SledTqRemovalStatusOutcome::RemovalConfigMissing,
        )
        .await;

        // Case: The removal is committed.
        let fixture = RackFixture::new(&db).await;
        fixture.propose_removal(&db).await;
        fixture.tq(&db).commit(2).await;
        assert_tq_removal_status(
            &db,
            &fixture,
            2,
            SledTqRemovalStatusOutcome::Status(
                SledTqRemovalStatus::SledRemoved,
            ),
        )
        .await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Completion ---

    async fn sled_policy(db: &TestDatabase, sled_id: SledUuid) -> SledPolicy {
        let conn = db.datastore().pool_connection_for_tests().await.unwrap();
        DataStore::sled_get_live_conn(&conn, sled_id)
            .await
            .expect("read the sled")
            .expect("the sled exists")
            .policy()
    }

    #[track_caller]
    fn assert_done(before: &SledExpungeRequest, after: &SledExpungeRequest) {
        let SledExpungeRequestState::Expunging { power_off, .. } = before.state
        else {
            panic!("the request was expunging: {:?}", before.state);
        };
        assert_eq!(after.state, SledExpungeRequestState::Done { power_off },);
        assert_eq!(after.generation, before.generation.next());
    }

    #[tokio::test]
    async fn test_sled_expunge_request_complete() {
        let logctx = dev::test_setup_log("test_sled_expunge_request_complete");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let opctx = &opctx_as(&db, authn::Context::internal_api());
        let get = |request: &SledExpungeRequest| {
            let id = request.id;
            async move {
                datastore
                    .sled_expunge_request_get(opctx, id)
                    .await
                    .expect("got the request")
            }
        };

        let fixture = RackFixture::new(&db).await;

        // If the data is stale, nothing is written.
        let stale = fixture
            .insert_request(&db, 2, SledExpungeRequestStateKind::Expunging)
            .await;
        let request =
            set_last_error(&db, opctx, &stale, PREVIOUS_LAST_ERROR).await;
        assert_eq!(
            datastore
                .sled_expunge_request_complete(opctx, &stale)
                .await
                .expect("a stale complete returns Ok"),
            SledExpungeRequestCompleteOutcome::Stale {
                current: Box::new(request.clone()),
            },
        );
        assert_eq!(get(&request).await, request);
        assert_eq!(
            sled_policy(&db, fixture.sled_id).await,
            SledPolicy::InService {
                provision_policy: SledProvisionPolicy::Provisionable,
            },
        );

        assert_eq!(
            datastore
                .sled_expunge_request_complete(opctx, &request)
                .await
                .expect("completed the request"),
            SledExpungeRequestCompleteOutcome::Completed,
        );
        assert_done(&request, &get(&request).await);
        assert_eq!(
            sled_policy(&db, fixture.sled_id).await,
            SledPolicy::Expunged,
        );

        // If the sled is already expunged, nothing is written.
        let request = fixture
            .insert_request(&db, 2, SledExpungeRequestStateKind::Expunging)
            .await;
        assert_eq!(
            datastore
                .sled_expunge_request_complete(opctx, &request)
                .await
                .expect("complete returns Ok"),
            SledExpungeRequestCompleteOutcome::SledAlreadyExpunged,
        );
        assert_eq!(get(&request).await, request);

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
