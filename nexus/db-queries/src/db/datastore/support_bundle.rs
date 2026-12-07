// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on [`SupportBundle`]s.

use super::DataStore;
use super::RunnableQuery;
use super::problem::InsertProblemChild;
use crate::authz;
use crate::context::OpContext;
use crate::db::model::ProblemSupportBundle;
use crate::db::model::RendezvousDebugDataset;
use crate::db::model::SupportBundle;
use crate::db::model::SupportBundleState;
use crate::db::pagination::paginated;
use crate::db::pagination::paginated_multicolumn;
use crate::db::sitrep_guard::SitrepGuardedInsert;
use crate::db::sitrep_guard::SitrepGuardedInsertOutcome;
use crate::db::update_and_check::{UpdateAndCheck, UpdateStatus};
use async_bb8_diesel::AsyncRunQueryDsl;
use diesel::prelude::*;
use diesel::result::Error as DbError;
use futures::FutureExt;
use futures::future::BoxFuture;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_lookup::LookupPath;
use nexus_db_schema::schema::support_bundle::dsl as support_bundle_dsl;
use nexus_types::deployment::BlueprintDatasetDisposition;
use nexus_types::deployment::BlueprintExpungedZoneAccessReason;
use nexus_types::fm::problem::SupportBundleLink;
use nexus_types::support_bundle::BundleData;
use nexus_types::support_bundle::BundleDataSelection;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_generation_kinds::SitrepSupportBundleGeneration;
use omicron_uuid_kinds::CaseUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::ProblemUuid;
use omicron_uuid_kinds::SupportBundleUuid;
use std::collections::HashSet;
use uuid::Uuid;

const CANNOT_ALLOCATE_ERR_MSG: &'static str = "Current policy limits support bundle creation to 'one per external disk', and \
 no disks are available. You must delete old support bundles before new ones \
 can be created";

const FAILURE_REASON_NO_DATASET: &'static str =
    "Allocated dataset no longer exists";
const FAILURE_REASON_NO_NEXUS: &'static str =
    "Nexus managing this bundle no longer exists";

/// Provides a report on how many bundle were expunged, and why.
#[derive(Default, Debug, Clone, PartialEq)]
pub struct SupportBundleExpungementReport {
    /// Bundles marked "failed" because the datasets storing them have been
    /// expunged.
    pub bundles_failed_missing_datasets: usize,
    /// Bundles already in the "destroying" state that have been deleted because
    /// the datasets storing them have been expunged.
    pub bundles_deleted_missing_datasets: usize,

    /// Bundles marked "destroying" because the nexuses managing them have been
    /// expunged.
    ///
    /// These bundles should be re-assigned to a different nexus for cleanup.
    pub bundles_failing_missing_nexus: usize,

    /// Bundles which had a new Nexus assigned to them.
    pub bundles_reassigned: usize,
}

/// Parameters for creating a support bundle.
pub struct SupportBundleCreateParams<'a> {
    /// Why this bundle is being created.
    pub reason: &'a str,
    /// The Nexus instance responsible for collection.
    pub nexus_id: OmicronZoneUuid,
    /// Optional user-provided comment.
    pub user_comment: Option<String>,
    /// What data to include in the bundle.
    pub data_selection: nexus_types::support_bundle::BundleDataSelection,
}

#[derive(Debug, thiserror::Error)]
enum CreateError {
    #[error("insufficient capacity to allocate a support bundle")]
    TooManyBundles,
    #[error(transparent)]
    Database(#[from] diesel::result::Error),
}

impl From<CreateError> for Error {
    fn from(e: CreateError) -> Self {
        match e {
            CreateError::TooManyBundles => Error::insufficient_capacity(
                CANNOT_ALLOCATE_ERR_MSG,
                "Support Bundle storage exhausted",
            ),
            CreateError::Database(e) => {
                public_error_from_diesel(e, ErrorHandler::Server)
            }
        }
    }
}

impl DataStore {
    /// Creates a new support bundle.
    ///
    /// Requires that the UUID of the calling Nexus be supplied as input -
    /// this particular Zone is responsible for the collection process.
    ///
    /// Note that really any functioning Nexus would work as the "assignee",
    /// but it's clear that our instance will work, because we're currently
    /// running.
    ///
    /// Finds a free debug dataset, creates a `SupportBundle` in `Collecting`
    /// state, and inserts it. If no free dataset is available, returns
    /// [`Error::insufficient_capacity`].
    pub async fn support_bundle_create(
        &self,
        opctx: &OpContext,
        params: SupportBundleCreateParams<'_>,
    ) -> CreateResult<SupportBundle> {
        let SupportBundleCreateParams {
            reason,
            nexus_id,
            user_comment,
            data_selection,
        } = params;
        let id = SupportBundleUuid::new_v4();
        let reason = reason.to_string();

        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        self.support_bundle_create_impl(
            &conn,
            data_selection,
            move |dataset, conn| {
                Box::pin(async move {
                    let bundle = SupportBundle::new(
                        id,
                        reason,
                        dataset.pool_id(),
                        dataset.id(),
                        nexus_id,
                        user_comment,
                        None,
                    );
                    diesel::insert_into(support_bundle_dsl::support_bundle)
                        .values(bundle.clone())
                        .execute_async(conn)
                        .await?;
                    Ok(bundle)
                })
            },
        )
        .await
        .map_err(Error::from)
    }

    /// Creates a new support bundle (fault management rendezvous version)
    ///
    /// This method is intended to be used when creating a support bundle
    /// requested by a case in the fault management sitrep. Unlike the
    /// [`DataStore::support_bundle_create`] method, this method takes as
    /// arguments the [`SupportBundleUuid`] of the support bundle to create,
    /// the [`CaseUuid`] of the case requesting the bundle, and the expected
    /// support bundle generation of the current sitrep. A support bundle is
    /// not created if the requested bundle already exists, or if the current
    /// sitrep is out of date (indicated by the generation counter advancing).
    /// Creating a support bundle for an external API request should use
    /// [`DataStore::support_bundle_create`] instead.
    ///
    /// Requires that the UUID of the calling Nexus be supplied as input -
    /// this particular Zone is responsible for the collection process.
    ///
    /// Note that really any functioning Nexus would work as the "assignee",
    /// but it's clear that our instance will work, because we're currently
    /// running.
    ///
    /// Finds a free debug dataset, creates a `SupportBundle` in `Collecting`
    /// state, and inserts it. If no free dataset is available, returns
    /// [`Error::insufficient_capacity`].
    ///
    /// # Arguments
    ///
    /// - `id`: The ID of the requested support bundle. If a support bundle with
    ///   this ID was already created, this function returns
    ///   [`SitrepGuardedInsertOutcome::AlreadyCreated`].
    /// - `case_id`: FM case that requested this bundle.
    /// - `expected_generation`: Generation counter the FM rendezvous task
    ///   expects to see in the latest sitrep's `support_bundle_generation`
    ///   column. If the generation of the current sitrep in the database has
    ///   advanced past this generation, this function returns
    ///   [`SitrepGuardedInsertOutcome::StaleSitrep`], and the support bundle
    ///   is not created.
    pub async fn fm_rendezvous_support_bundle_create(
        &self,
        opctx: &OpContext,
        id: SupportBundleUuid,
        case_id: CaseUuid,
        expected_generation: SitrepSupportBundleGeneration,
        params: SupportBundleCreateParams<'_>,
    ) -> CreateResult<SitrepGuardedInsertOutcome<SupportBundle>> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        // If the guarded insert doesn't create the bundle, we roll back the
        // transaction, so that we don't create data selection rows if the
        // bundle was created already or the sitrep was stale. In order to abort
        // the transaction, we stuff the `SitrepGuardedInsertOutcome` in here,
        // and return it once the transaction has been rolled back.
        let not_created = OptionalError::new();
        let SupportBundleCreateParams {
            reason,
            nexus_id,
            user_comment,
            data_selection,
        } = params;
        self.support_bundle_create_impl(&conn, data_selection, {
            let not_created = not_created.clone();
            let user_comment = user_comment.clone();
            let reason = reason.to_string();
            move |dataset, conn| {
                let bundle = SupportBundle::new(
                    id,
                    reason,
                    dataset.pool_id(),
                    dataset.id(),
                    nexus_id,
                    user_comment,
                    Some(case_id),
                );
                Box::pin(async move {
                    let insert =
                        diesel::insert_into(support_bundle_dsl::support_bundle)
                            .values(bundle)
                            .on_conflict(support_bundle_dsl::id)
                            .do_nothing()
                            .returning(SupportBundle::as_returning());
                    let guarded = SitrepGuardedInsert::<SupportBundle, _>::new(
                        id.into_untyped_uuid(),
                        expected_generation,
                        insert,
                    );
                    match guarded.execute_async(&conn).await? {
                        SitrepGuardedInsertOutcome::Created(row) => Ok(row),
                        outcome => Err(not_created.bail(outcome)),
                    }
                })
            }
        })
        .await
        .map(SitrepGuardedInsertOutcome::Created)
        .or_else(|e| {
            // If we aborted the transaction because the bundle was already
            // created or the sitrep was stale, turn that into an `Ok` outcome.
            // Otherwise, the bundle creation failed.
            match not_created.take() {
                Some(outcome) => Ok(outcome),
                None => Err(e.into()),
            }
        })
    }

    /// Shared implementation behind [`Self::support_bundle_create`] and
    /// [`Self::fm_rendezvous_support_bundle_create`]. Runs the creation
    /// transaction: find a free debug dataset, perform the caller-supplied
    /// `insert`, then write the data-selection rows.
    ///
    /// `insert` performs the path-specific row insert: a plain insert for the
    /// user path, or a [`SitrepGuardedInsert`] for the FM path. It may signal
    /// path-specific outcomes (already-created, stale sitrep) by bailing
    /// through its own [`OptionalError`].
    async fn support_bundle_create_impl<I>(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        mut data_selection: BundleDataSelection,
        insert: I,
    ) -> Result<SupportBundle, CreateError>
    where
        I: for<'a> FnOnce(
            RendezvousDebugDataset,
            &'a async_bb8_diesel::Connection<DbConnection>,
        )
            -> BoxFuture<'a, Result<SupportBundle, DbError>>,
        I: Clone + Send + Sync,
    {
        // When we persist the support bundle database record,
        // we ensure that a start bound exists for it.
        //
        // If the caller supplies an explicit start bound, we'll use it, but
        // otherwise, we set a default bound to avoid collecting too much data.
        let start = data_selection.ensure_start_bound(
            omicron_common::now_db_precision(),
            BundleDataSelection::DEFAULT_LOOKBACK,
        );

        let err = OptionalError::new();
        self.transaction_retry_wrapper("support_bundle_create")
            .transaction(&conn, |conn| {
                let err = err.clone();
                let data_selection = data_selection.clone();
                let insert = insert.clone();

                async move {
                    use nexus_db_schema::schema::rendezvous_debug_dataset::dsl as dataset_dsl;

                    // Observe all "non-deleted, debug datasets".
                    //
                    // Return the first one we find that doesn't already
                    // have a support bundle allocated to it.
                    let free_dataset = dataset_dsl::rendezvous_debug_dataset
                        .filter(dataset_dsl::time_tombstoned.is_null())
                        .left_join(support_bundle_dsl::support_bundle.on(
                            dataset_dsl::id.eq(support_bundle_dsl::dataset_id),
                        ))
                        .filter(support_bundle_dsl::dataset_id.is_null())
                        .select(RendezvousDebugDataset::as_select())
                        .first_async(&conn)
                        .await
                        .optional()?;

                    let Some(dataset) = free_dataset else {
                        return Err(
                            err.bail(CreateError::TooManyBundles)
                        );
                    };

                    // We could check that `nexus_id` is not expunged, but we
                    // have some evidence that it is valid: this Nexus is
                    // currently running!
                    //
                    // Besides, we COULD be expunged immediately after inserting
                    // the SupportBundle. In this case, we'd fall back to the
                    // case of "clean up a bundle which is managed by an
                    // expunged Nexus" anyway.

                    let inserted = insert(dataset, &conn).await?;
                    Self::support_bundle_data_selection_insert_on_conn(
                        &conn,
                        inserted.id.into(),
                        data_selection,
                        start,
                    )
                    .await?;

                    Ok(inserted)
                }
            })
            .await
            .map_err(|e| err.take().unwrap_or(CreateError::Database(e)))
    }

    /// Returns the [`BundleDataSelection`] for a support bundle.
    ///
    /// [`BundleDataSelection`]: nexus_types::support_bundle::BundleDataSelection
    pub async fn support_bundle_data_selection_get(
        &self,
        opctx: &OpContext,
        authz_bundle: &authz::SupportBundle,
    ) -> Result<nexus_types::support_bundle::BundleDataSelection, Error> {
        opctx.authorize(authz::Action::Read, authz_bundle).await?;
        let bundle_id: SupportBundleUuid = authz_bundle.id();

        use crate::db::model::BundleDataSelection as DbBundleDataSelection;
        use nexus_db_schema::schema::support_bundle_data_selection_ereports::dsl as ereports_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_flags::dsl as flags_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_host_info::dsl as host_info_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_time_range::dsl as time_range_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;
        let bundle_uuid = bundle_id.into_untyped_uuid();

        flags_dsl::support_bundle_data_selection_flags
            .filter(flags_dsl::bundle_id.eq(bundle_uuid))
            .left_join(
                host_info_dsl::support_bundle_data_selection_host_info
                    .on(host_info_dsl::bundle_id.eq(flags_dsl::bundle_id)),
            )
            .left_join(
                ereports_dsl::support_bundle_data_selection_ereports
                    .on(ereports_dsl::bundle_id.eq(flags_dsl::bundle_id)),
            )
            .left_join(
                time_range_dsl::support_bundle_data_selection_time_range
                    .on(time_range_dsl::bundle_id.eq(flags_dsl::bundle_id)),
            )
            .select(DbBundleDataSelection::as_select())
            .first_async(&*conn)
            .await
            .map_err(|e| {
                public_error_from_diesel(e, ErrorHandler::Server)
                    .internal_context(
                        "failed to query data selection for bundle",
                    )
            })?
            .try_into()
            .map_err(|e: Error| {
                e.internal_context("failed to convert data selection")
            })
    }

    /// Looks up a single support bundle
    pub async fn support_bundle_get(
        &self,
        opctx: &OpContext,
        id: SupportBundleUuid,
    ) -> LookupResult<SupportBundle> {
        let (.., db_bundle) =
            LookupPath::new(opctx, self).support_bundle(id).fetch().await?;

        Ok(db_bundle)
    }

    /// Lists one page of support bundles ordered by creation time
    pub async fn support_bundle_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, (chrono::DateTime<chrono::Utc>, Uuid)>,
    ) -> ListResultVec<SupportBundle> {
        opctx.authorize(authz::Action::Read, &authz::FLEET).await?;
        use nexus_db_schema::schema::support_bundle::dsl;

        let conn = self.pool_connection_authorized(opctx).await?;
        paginated_multicolumn(
            dsl::support_bundle,
            (dsl::time_created, dsl::id),
            pagparams,
        )
        .select(SupportBundle::as_select())
        .load_async(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Lists one page of support bundles attached to a problem as of its
    /// current revision, ordered by creation time.
    ///
    /// Only support bundles attached at the problem's current revision or
    /// earlier are listed. Support bundles which do not
    /// exist (or no longer exist) are not listed. If the problem has been
    /// deleted, no support bundles are listed.
    pub async fn problem_list_support_bundles(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        pagparams: &DataPageParams<'_, (chrono::DateTime<chrono::Utc>, Uuid)>,
    ) -> ListResultVec<SupportBundle> {
        opctx.authorize(authz::Action::ListChildren, authz_problem).await?;

        let conn = self.pool_connection_authorized(opctx).await?;
        Self::problem_list_support_bundles_query(authz_problem.id(), pagparams)
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    fn problem_list_support_bundles_query(
        problem_id: ProblemUuid,
        pagparams: &DataPageParams<'_, (chrono::DateTime<chrono::Utc>, Uuid)>,
    ) -> impl RunnableQuery<SupportBundle> + use<> {
        use nexus_db_schema::schema::problem::dsl as problem_dsl;
        use nexus_db_schema::schema::problem_support_bundle::dsl as problem_bundle_dsl;
        use nexus_db_schema::schema::support_bundle::dsl;

        // Unlike `alert_list_matching`, the problem filter here is not
        // optional, so we can use an INNER JOIN rather than a subquery. Since
        // `(problem_id, support_bundle_id)` is the primary key of
        // `problem_support_bundle`, each support bundle matches at most one
        // association record, so the join will not return duplicates.
        paginated_multicolumn(
            dsl::support_bundle,
            (dsl::time_created, dsl::id),
            pagparams,
        )
        .inner_join(
            problem_bundle_dsl::problem_support_bundle.on(
                problem_bundle_dsl::support_bundle_id.eq(dsl::id).and(
                    problem_bundle_dsl::problem_id
                        .eq(problem_id.into_untyped_uuid()),
                ),
            ),
        )
        .inner_join(
            problem_dsl::problem.on(problem_dsl::id
                .eq(problem_bundle_dsl::problem_id)
                .and(problem_dsl::time_deleted.is_null())
                .and(
                    problem_bundle_dsl::revision
                        .le(problem_dsl::current_revision),
                )),
        )
        .select(SupportBundle::as_select())
    }

    /// Creates externally-visible records in the `problem_support_bundle`
    /// association table for support bundle links requested for
    /// `authz_problem` in a sitrep.
    ///
    /// All records created by this method are for the problem ID provided by
    /// `authz_problem`. Callers must pass in only `links` requested for that
    /// problem in the sitrep (i.e. those returned by
    /// [`SitrepProblem::support_bundles`]).
    ///
    /// This function may create support bundle links requested by multiple
    /// revisions of the problem's revision history. A support bundle attached
    /// at a given revision remains attached in subsequent revisions of the
    /// problem. Attached support bundles do not become visible in the external
    /// API until the revision at which they were attached (or a later one)
    /// becomes the problem's current revision.
    ///
    /// Attaching support bundles to a problem is idempotent. If a given support
    /// bundle UUID is already attached to the problem, no association record
    /// is created for that support bundle, even if the existing attachment's
    /// revision differs from the requested one. This function returns the
    /// number of new support bundle link records that were actually created.
    ///
    /// This does not check that the revisions or the support bundles exist. A
    /// support bundle may be attached before it has been created. In that
    /// case, it will not be returned by [`Self::problem_list_support_bundles`]
    /// until the support bundle record with the provided ID exists. If such a
    /// support bundle is never created, its attachment record remains, but is
    /// never visible.
    ///
    /// # Errors
    ///
    /// Returns a not-found error for `authz_problem` if the problem does not
    /// exist or has been soft-deleted. If this is the case, no support bundles are
    /// attached.
    ///
    /// If `links` is empty, this method returns `Ok(0)` without checking for
    /// the problem's existence.
    ///
    /// [`SitrepProblem::support_bundles`]: nexus_types::fm::problem::SitrepProblem::support_bundles
    pub async fn problem_attach_support_bundles(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        links: impl IntoIterator<Item = &'_ SupportBundleLink>,
    ) -> CreateResult<usize> {
        opctx.authorize(authz::Action::Modify, authz_problem).await?;
        let problem_id = authz_problem.id();
        let records = links
            .into_iter()
            .map(|link| ProblemSupportBundle::from_sitrep(problem_id, link))
            .collect::<Vec<_>>();
        if records.is_empty() {
            return Ok(0);
        }

        let conn = self.pool_connection_authorized(opctx).await?;
        Self::problem_attach_support_bundles_query(authz_problem, records)
            .execute_async(&conn)
            .await
    }

    /// Returns the query run by [`Self::problem_attach_support_bundles`],
    /// which inserts `records` if and only if the problem exists and has not
    /// been soft-deleted. See [`ProblemGuardedInsert`] for details.
    ///
    /// Every record in `records` must be for `authz_problem`, which
    /// `problem_attach_support_bundles` ensures by construction.
    ///
    /// The SQL generated by this query is output to
    /// `tests/output/problem_attach_support_bundles.sql`.
    fn problem_attach_support_bundles_query(
        authz_problem: &authz::Problem,
        records: Vec<ProblemSupportBundle>,
    ) -> InsertProblemChild<
        impl diesel::query_builder::QueryFragment<diesel::pg::Pg> + Send + 'static,
    > {
        use nexus_db_schema::schema::problem_support_bundle::dsl as problem_bundle_dsl;

        let insert =
            diesel::insert_into(problem_bundle_dsl::problem_support_bundle)
                .values(records)
                .on_conflict((
                    problem_bundle_dsl::problem_id,
                    problem_bundle_dsl::support_bundle_id,
                ))
                .do_nothing()
                .returning(problem_bundle_dsl::support_bundle_id);
        InsertProblemChild::new(authz_problem, insert)
    }

    /// Lists one page of support bundles in a particular state, assigned to
    /// a particular Nexus.
    pub async fn support_bundle_list_assigned_to_nexus(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
        nexus_id: OmicronZoneUuid,
        states: Vec<SupportBundleState>,
    ) -> ListResultVec<SupportBundle> {
        opctx.authorize(authz::Action::Read, &authz::FLEET).await?;
        use nexus_db_schema::schema::support_bundle::dsl;

        let conn = self.pool_connection_authorized(opctx).await?;
        paginated(dsl::support_bundle, dsl::id, pagparams)
            .filter(dsl::assigned_nexus.eq(nexus_id.into_untyped_uuid()))
            .filter(dsl::state.eq_any(states))
            .order(dsl::time_created.asc())
            .select(SupportBundle::as_select())
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Marks support bundles as failed if their assigned Nexus or backing
    /// dataset has been destroyed.
    pub async fn support_bundle_fail_expunged(
        &self,
        opctx: &OpContext,
        blueprint: &nexus_types::deployment::Blueprint,
        our_nexus_id: OmicronZoneUuid,
    ) -> Result<SupportBundleExpungementReport, Error> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;

        // For this blueprint: The set of all expunged Nexus zones that are
        // ready for cleanup
        let invalid_nexus_zones = blueprint
            .expunged_nexus_zones_ready_for_cleanup(
                BlueprintExpungedZoneAccessReason::NexusSupportBundleReassign,
            )
            .map(|(_sled, zone, _nexus_config)| zone.id.into_untyped_uuid())
            .collect::<Vec<Uuid>>();

        // For this blueprint: The set of expunged debug datasets
        let invalid_datasets = blueprint
            .all_omicron_datasets(BlueprintDatasetDisposition::is_expunged)
            .filter_map(|(_sled_id, dataset_config)| {
                if matches!(
                    dataset_config.kind,
                    omicron_common::api::internal::shared::DatasetKind::Debug
                ) {
                    Some(dataset_config.id.into_untyped_uuid())
                } else {
                    None
                }
            })
            .collect::<Vec<Uuid>>();

        let conn = self.pool_connection_authorized(opctx).await?;

        self.transaction_if_current_blueprint_is(
            &conn,
            "support_bundle_fail_expunged",
            opctx,
            blueprint.id,
            |conn| {
                let invalid_nexus_zones = invalid_nexus_zones.clone();
                let invalid_datasets = invalid_datasets.clone();
                async move {
                    use nexus_db_schema::schema::support_bundle::dsl;

                    // Find all bundles without backing storage.
                    let bundles_with_bad_datasets = dsl::support_bundle
                        .filter(dsl::dataset_id.eq_any(invalid_datasets))
                        .select(SupportBundle::as_select())
                        .load_async(conn)
                        .await?;

                    // Split these bundles into two categories:
                    // - Ones that are being destroyed anyway, and that can be
                    // fully deleted.
                    // - Ones that are NOT being destroyed, and should be marked
                    // failed so the end-user has visibility into their
                    // destruction.
                    let (bundles_to_delete, bundles_to_fail): (Vec<_>, Vec<_>) =
                        bundles_with_bad_datasets.into_iter().partition(
                            |bundle| {
                                bundle.state == SupportBundleState::Destroying
                            },
                        );
                    let bundles_to_delete = bundles_to_delete
                        .into_iter()
                        .map(|b| b.id)
                        .collect::<Vec<_>>();
                    let bundles_to_fail = bundles_to_fail
                        .into_iter()
                        .map(|b| b.id)
                        .collect::<Vec<_>>();

                    // Find all non-destroying bundles on datasets that no
                    // longer exist, and mark them "failed". They skip the
                    // "failing" state because there is no remaining storage to
                    // be cleaned up.
                    let state = SupportBundleState::Failed;
                    let bundles_failed_missing_datasets =
                        diesel::update(dsl::support_bundle)
                            .filter(dsl::state.eq_any(state.valid_old_states()))
                            .filter(dsl::id.eq_any(bundles_to_fail))
                            .set((
                                dsl::state.eq(state),
                                dsl::reason_for_failure
                                    .eq(FAILURE_REASON_NO_DATASET),
                            ))
                            .execute_async(conn)
                            .await?;
                    let bundle_uuids_to_delete: Vec<Uuid> = bundles_to_delete
                        .iter()
                        .map(|id| id.into_untyped_uuid())
                        .collect();
                    Self::support_bundle_data_selection_delete_on_conn(
                        conn,
                        bundle_uuids_to_delete,
                    )
                    .await?;
                    // For bundles that are in the process of being destroyed,
                    // the dataset expungement speeds up the process.
                    let bundles_deleted_missing_datasets =
                        diesel::delete(dsl::support_bundle)
                            .filter(dsl::id.eq_any(bundles_to_delete))
                            // This check should be redundant (we already
                            // partitioned above based on this state) but out of
                            // an abundance of caution we don't auto-delete a
                            // bundle in any other state.
                            .filter(
                                dsl::state.eq(SupportBundleState::Destroying),
                            )
                            .execute_async(conn)
                            .await?;

                    // Find all bundles managed by nexuses that no longer exist.
                    let bundles_with_bad_nexuses = dsl::support_bundle
                        .filter(dsl::assigned_nexus.eq_any(invalid_nexus_zones))
                        .select(SupportBundle::as_select())
                        .load_async(conn)
                        .await?;

                    let bundles_to_mark_failing = bundles_with_bad_nexuses
                        .iter()
                        .filter_map(|bundle| {
                            match bundle.state {
                                // If the Nexus died mid-collection, we'll mark
                                // this bundle failing. This should ensure that
                                // any storage it might have been using is
                                // cleaned up.
                                SupportBundleState::Collecting => {
                                    Some(bundle.id)
                                }
                                // If the bundle was marked "active", we need to
                                // re-assign the "owning Nexus" so it can later
                                // be deleted, but the bundle itself has already
                                // been stored on a sled.
                                //
                                // There's no need to fail it.
                                SupportBundleState::Active => None,
                                // If the bundle has already been marked
                                // "Destroying/Failing/Failed", it's already
                                // irreversibly marked for deletion.
                                SupportBundleState::Destroying
                                | SupportBundleState::Failing
                                | SupportBundleState::Failed => None,
                            }
                        })
                        .collect::<Vec<_>>();

                    let bundles_to_reassign = bundles_with_bad_nexuses
                        .iter()
                        .filter_map(|bundle| {
                            match bundle.state {
                                // If the bundle might be using any storage on
                                // the provisioned sled, it gets assigned to a
                                // new Nexus.
                                SupportBundleState::Collecting
                                | SupportBundleState::Active
                                | SupportBundleState::Destroying
                                | SupportBundleState::Failing => {
                                    Some(bundle.id)
                                }
                                SupportBundleState::Failed => None,
                            }
                        })
                        .collect::<Vec<_>>();

                    // Mark these support bundles as failing, and assign them
                    // to a new Nexus (ourselves).
                    //
                    // This should lead to their storage being freed, if it
                    // exists.
                    let state = SupportBundleState::Failing;
                    let bundles_failing_missing_nexus =
                        diesel::update(dsl::support_bundle)
                            .filter(dsl::state.eq_any(state.valid_old_states()))
                            .filter(dsl::id.eq_any(bundles_to_mark_failing))
                            .set((
                                dsl::state.eq(state),
                                dsl::reason_for_failure
                                    .eq(FAILURE_REASON_NO_NEXUS),
                            ))
                            .execute_async(conn)
                            .await?;

                    let mut report = SupportBundleExpungementReport {
                        bundles_failed_missing_datasets,
                        bundles_deleted_missing_datasets,
                        bundles_failing_missing_nexus,
                        bundles_reassigned: 0,
                    };

                    if !bundles_to_reassign.is_empty() {
                        // Reassign bundles that haven't been marked "fully failed"
                        // to ourselves, so we can free their storage if they have
                        // been provisioned on a sled.
                        report.bundles_reassigned =
                            diesel::update(dsl::support_bundle)
                                .filter(dsl::id.eq_any(bundles_to_reassign))
                                .set(
                                    dsl::assigned_nexus
                                        .eq(our_nexus_id.into_untyped_uuid()),
                                )
                                .execute_async(conn)
                                .await?;
                    }

                    Ok(report)
                }
                .boxed()
            },
        )
        .await
    }

    /// Updates the state of a support bundle.
    ///
    /// Returns:
    /// - "Ok" if the bundle was updated successfully.
    /// - "Err::InvalidRequest" if the bundle exists, but could not be updated
    /// because the state transition is invalid.
    pub async fn support_bundle_update(
        &self,
        opctx: &OpContext,
        authz_bundle: &authz::SupportBundle,
        state: SupportBundleState,
    ) -> Result<(), Error> {
        opctx.authorize(authz::Action::Modify, authz_bundle).await?;

        use nexus_db_schema::schema::support_bundle::dsl;

        let id = authz_bundle.id().into_untyped_uuid();
        let conn = self.pool_connection_authorized(opctx).await?;
        let result = diesel::update(dsl::support_bundle)
            .filter(dsl::id.eq(id))
            .filter(dsl::state.eq_any(state.valid_old_states()))
            .set(dsl::state.eq(state))
            .check_if_exists::<SupportBundle>(id)
            .execute_and_check(&conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        match result.status {
            UpdateStatus::Updated => Ok(()),
            UpdateStatus::NotUpdatedButExists => {
                Err(Error::invalid_request(format!(
                    "Cannot update support bundle state from {:?} to {:?}",
                    result.found.state, state
                )))
            }
        }
    }

    /// Updates the user comment of a support bundle.
    ///
    /// Returns:
    /// - "Ok" if the bundle was updated successfully.
    /// - "Err::InvalidRequest" if the comment exceeds the maximum length.
    pub async fn support_bundle_update_user_comment(
        &self,
        opctx: &OpContext,
        authz_bundle: &authz::SupportBundle,
        user_comment: Option<String>,
    ) -> Result<(), Error> {
        opctx.authorize(authz::Action::Modify, authz_bundle).await?;

        if let Some(ref comment) = user_comment {
            if comment.len() > 4096 {
                return Err(Error::invalid_request(
                    "User comment cannot exceed 4096 bytes",
                ));
            }
        }

        use nexus_db_schema::schema::support_bundle::dsl;

        let id = authz_bundle.id().into_untyped_uuid();
        let conn = self.pool_connection_authorized(opctx).await?;
        diesel::update(dsl::support_bundle)
            .filter(dsl::id.eq(id))
            .set(dsl::user_comment.eq(user_comment))
            .execute_async(&*conn)
            .await
            .map(|_rows_modified| ())
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    /// Decompose a [`BundleDataSelection`] into per-variant child table rows
    /// and insert them for the given bundle.
    ///
    /// `start` is the time range's start bound, as returned by
    /// [`BundleDataSelection::ensure_start_bound`]; it is passed separately
    /// because the table requires one (start_time is NOT NULL).
    ///
    /// [`BundleDataSelection`]: nexus_types::support_bundle::BundleDataSelection
    /// [`BundleDataSelection::ensure_start_bound`]: nexus_types::support_bundle::BundleDataSelection::ensure_start_bound
    async fn support_bundle_data_selection_insert_on_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        bundle_id: SupportBundleUuid,
        data_selection: BundleDataSelection,
        start: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), DbError> {
        use crate::db::model::{
            DataSelectionFlags, Ereports, HostInfo, TimeRange,
        };
        use nexus_db_schema::schema::support_bundle_data_selection_ereports::dsl as ereports_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_flags::dsl as flags_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_host_info::dsl as host_info_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_time_range::dsl as time_range_dsl;

        // Always insert a flags row.
        diesel::insert_into(flags_dsl::support_bundle_data_selection_flags)
            .values(DataSelectionFlags {
                bundle_id: bundle_id.into(),
                include_reconfigurator: data_selection
                    .contains_reconfigurator(),
                include_sled_cubby_info: data_selection
                    .contains_sled_cubby_info(),
                include_sp_dumps: data_selection.contains_sp_dumps(),
                include_sp_components: data_selection.contains_sp_components(),
            })
            .execute_async(conn)
            .await?;

        let end = data_selection.time_range().end();
        diesel::insert_into(
            time_range_dsl::support_bundle_data_selection_time_range,
        )
        .values(TimeRange::new(bundle_id, start, end))
        .execute_async(conn)
        .await?;

        // Insert payload tables for variants that carry data.
        for data in data_selection {
            match data {
                BundleData::Reconfigurator
                | BundleData::SledCubbyInfo
                | BundleData::SpDumps
                | BundleData::SpComponents => {
                    // Handled by flags row above.
                }
                BundleData::HostInfo(sleds) => {
                    diesel::insert_into(
                        host_info_dsl::support_bundle_data_selection_host_info,
                    )
                    .values(HostInfo::new(bundle_id, sleds))
                    .execute_async(conn)
                    .await?;
                }
                BundleData::Ereports(filters) => {
                    diesel::insert_into(
                        ereports_dsl::support_bundle_data_selection_ereports,
                    )
                    .values(Ereports::new(bundle_id, filters))
                    .execute_async(conn)
                    .await?;
                }
            }
        }

        Ok(())
    }

    /// Delete all data selection rows associated with the given bundle IDs.
    ///
    /// Both callers run this within a transaction alongside the bundle row
    /// delete, since the data selection tables have no ON DELETE CASCADE.
    async fn support_bundle_data_selection_delete_on_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        bundle_ids: Vec<Uuid>,
    ) -> Result<(), diesel::result::Error> {
        use nexus_db_schema::schema::support_bundle_data_selection_ereports::dsl as ereports_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_flags::dsl as flags_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_host_info::dsl as host_info_dsl;
        use nexus_db_schema::schema::support_bundle_data_selection_time_range::dsl as time_range_dsl;

        diesel::delete(flags_dsl::support_bundle_data_selection_flags)
            .filter(flags_dsl::bundle_id.eq_any(bundle_ids.clone()))
            .execute_async(conn)
            .await?;
        diesel::delete(host_info_dsl::support_bundle_data_selection_host_info)
            .filter(host_info_dsl::bundle_id.eq_any(bundle_ids.clone()))
            .execute_async(conn)
            .await?;
        diesel::delete(ereports_dsl::support_bundle_data_selection_ereports)
            .filter(ereports_dsl::bundle_id.eq_any(bundle_ids.clone()))
            .execute_async(conn)
            .await?;
        diesel::delete(
            time_range_dsl::support_bundle_data_selection_time_range,
        )
        .filter(time_range_dsl::bundle_id.eq_any(bundle_ids))
        .execute_async(conn)
        .await?;
        Ok(())
    }

    /// Deletes a support bundle.
    ///
    /// This should only be invoked after all storage for the support bundle has
    /// been cleared.
    ///
    /// Returns `Ok(())` if the bundle was deleted or did not exist
    /// (idempotent). Returns an error if the bundle exists but is not in the
    /// `Destroying` or `Failed` state.
    pub async fn support_bundle_delete(
        &self,
        opctx: &OpContext,
        authz_bundle: &authz::SupportBundle,
    ) -> Result<(), Error> {
        opctx.authorize(authz::Action::Delete, authz_bundle).await?;

        use nexus_db_schema::schema::support_bundle::dsl;

        let id = authz_bundle.id().into_untyped_uuid();
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;
        self.transaction_retry_wrapper("support_bundle_delete")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    // Check the bundle's current state before deleting
                    // anything.
                    let bundle = dsl::support_bundle
                        .filter(dsl::id.eq(id))
                        .select(SupportBundle::as_select())
                        .first_async(&conn)
                        .await
                        .optional()?;

                    let Some(bundle) = bundle else {
                        // Already gone — nothing to do.
                        return Ok(());
                    };

                    match bundle.state {
                        SupportBundleState::Destroying
                        | SupportBundleState::Failed => {}
                        state => {
                            return Err(err.bail(Error::invalid_request(
                                format!(
                                    "cannot delete support bundle in \
                                     state {state:?}"
                                ),
                            )));
                        }
                    }

                    Self::support_bundle_data_selection_delete_on_conn(
                        &conn,
                        vec![id],
                    )
                    .await?;
                    diesel::delete(dsl::support_bundle)
                        .filter(dsl::id.eq(id))
                        .execute_async(&conn)
                        .await?;
                    Ok(())
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    return err;
                }
                public_error_from_diesel(e, ErrorHandler::Server)
            })?;

        Ok(())
    }

    /// Given a set of support bundle ids, returns those that have a creation
    /// marker row in the FM `rendezvous_support_bundle_created` table (i.e. the
    /// support bundles that FM rendezvous has already created). Used by FM
    /// analysis to tell which support bundle requests on closed cases have been
    /// satisfied, to determine whether any cases can be dropped (see
    /// `nexus_fm::analysis_input::Builder::build`).
    pub async fn fm_rendezvous_existing_support_bundle_markers(
        &self,
        opctx: &OpContext,
        candidates: &[SupportBundleUuid],
    ) -> Result<HashSet<SupportBundleUuid>, Error> {
        if candidates.is_empty() {
            return Ok(HashSet::new());
        }
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        use nexus_db_schema::schema::rendezvous_support_bundle_created::dsl as marker_dsl;

        let candidate_uuids: Vec<Uuid> =
            candidates.iter().map(|id| id.into_untyped_uuid()).collect();

        let rows: Vec<Uuid> = marker_dsl::rendezvous_support_bundle_created
            .filter(marker_dsl::support_bundle_id.eq_any(candidate_uuids))
            .select(marker_dsl::support_bundle_id)
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(rows.into_iter().map(SupportBundleUuid::from_untyped_uuid).collect())
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use diesel::ExpressionMethods;
    use diesel::QueryDsl;
    use dropshot::PaginationOrder;
    use nexus_db_schema::schema::rendezvous_support_bundle_created::dsl as marker_dsl;

    use crate::db::datastore::test::bp_insert_and_make_target;
    use crate::db::datastore::test_utils::problem;
    use crate::db::pagination::Paginator;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::sled_upsert_expect_written;
    use crate::db::raw_query_builder::expectorate_query_contents;
    use nexus_db_model::SledBaseboard;
    use nexus_db_model::SledCpuFamily;
    use nexus_db_model::SledSystemHardware;
    use nexus_db_model::SledUpdate;
    use nexus_db_model::Zpool;
    use nexus_reconfigurator_planning::example::ExampleSystemBuilder;
    use nexus_reconfigurator_planning::example::SimRngState;
    use nexus_types::deployment::Blueprint;
    use nexus_types::deployment::BlueprintZoneDisposition;
    use nexus_types::deployment::BlueprintZoneType;
    use omicron_common::api::external::ByteCount;
    use omicron_common::api::external::LookupType;
    use omicron_common::api::internal::shared::DatasetKind::Debug as DebugDatasetKind;
    use omicron_generation_kinds::{
        SitrepAlertGeneration, SitrepProblemGeneration, SledConfigGeneration,
        SledRegistrationGeneration,
    };
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::BlueprintUuid;
    use omicron_uuid_kinds::DatasetUuid;
    use omicron_uuid_kinds::PhysicalDiskUuid;
    use omicron_uuid_kinds::RackUuid;
    use omicron_uuid_kinds::SitrepUuid;
    use omicron_uuid_kinds::SledUuid;
    use omicron_uuid_kinds::ZpoolUuid;
    use rand::Rng;
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;

    #[tokio::test]
    async fn explain_problem_list_support_bundles() {
        use crate::db::explain::ExplainableAsync;

        let logctx =
            dev::test_setup_log("explain_problem_list_support_bundles");
        let db = TestDatabase::new_with_pool(&logctx.log).await;
        let conn = db.pool().claim().await.unwrap();

        let pagparams = DataPageParams {
            marker: None,
            direction: dropshot::PaginationOrder::Ascending,
            limit: NonZeroU32::new(100).unwrap(),
        };
        let query = DataStore::problem_list_support_bundles_query(
            ProblemUuid::new_v4(),
            &pagparams,
        );
        let explanation = query
            .explain_async(&conn)
            .await
            .expect("Failed to explain query - is it valid SQL?");

        eprintln!("--- explanation: {explanation}");

        assert!(
            !explanation.contains("FULL SCAN"),
            "Found an unexpected FULL SCAN: {explanation}",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    fn authz_support_bundle_from_id(
        id: SupportBundleUuid,
    ) -> authz::SupportBundle {
        authz::SupportBundle::new(
            authz::FLEET,
            id,
            LookupType::ById(id.into_untyped_uuid()),
        )
    }

    // Pool/Dataset pairs, for debug datasets only.
    struct TestPool {
        pool: ZpoolUuid,
        dataset: DatasetUuid,
    }

    // Sleds and their pools, with a focus on debug datasets only.
    struct TestSled {
        sled: SledUuid,
        pools: Vec<TestPool>,
    }

    impl TestSled {
        fn new_with_pool_count(pool_count: usize) -> Self {
            Self {
                sled: SledUuid::new_v4(),
                pools: (0..pool_count)
                    .map(|_| TestPool {
                        pool: ZpoolUuid::new_v4(),
                        dataset: DatasetUuid::new_v4(),
                    })
                    .collect(),
            }
        }

        fn new_from_blueprint(blueprint: &Blueprint) -> Vec<Self> {
            let mut sleds = vec![];
            for (sled, config) in &blueprint.sleds {
                let pools = config
                    .datasets
                    .iter()
                    .filter_map(|dataset| {
                        if !matches!(dataset.kind, DebugDatasetKind)
                            || !dataset.disposition.is_in_service()
                        {
                            return None;
                        };

                        Some(TestPool {
                            pool: dataset.pool.id(),
                            dataset: dataset.id,
                        })
                    })
                    .collect();

                sleds.push(TestSled { sled: *sled, pools });
            }
            sleds
        }

        async fn create_database_records(
            &self,
            datastore: &DataStore,
            opctx: &OpContext,
        ) {
            let rack_id = RackUuid::new_v4();
            let blueprint_id = BlueprintUuid::new_v4();
            let sled = SledUpdate::new(
                self.sled,
                "[::1]:0".parse().unwrap(),
                0,
                SledBaseboard {
                    serial_number: format!(
                        "test-{}",
                        rand::rng().random::<u64>()
                    ),
                    part_number: "test-pn".to_string(),
                    revision: 0,
                },
                SledSystemHardware {
                    is_scrimlet: false,
                    usable_hardware_threads: 128,
                    usable_physical_ram: (64 << 30).try_into().unwrap(),
                    reservoir_size: (16 << 30).try_into().unwrap(),
                    cpu_family: SledCpuFamily::AmdMilan,
                },
                rack_id,
                SledRegistrationGeneration::new(),
            );
            sled_upsert_expect_written(datastore, sled).await;

            // Create fake zpools that back our fake datasets.
            for pool in &self.pools {
                let zpool = Zpool::new(
                    pool.pool,
                    self.sled,
                    PhysicalDiskUuid::new_v4(),
                    ByteCount::from(0).into(),
                );
                datastore
                    .zpool_insert(opctx, zpool)
                    .await
                    .expect("inserted zpool");

                let dataset = RendezvousDebugDataset::new(
                    pool.dataset,
                    pool.pool,
                    blueprint_id,
                );
                datastore
                    .debug_dataset_insert_if_not_exists(opctx, dataset)
                    .await
                    .expect("inserted debug dataset");
            }
        }
    }

    // Creates a fake sled with `pool_count` zpools, and a debug dataset on each
    // zpool.
    async fn create_sled_and_zpools(
        datastore: &DataStore,
        opctx: &OpContext,
        pool_count: usize,
    ) -> TestSled {
        let sled = TestSled::new_with_pool_count(pool_count);
        sled.create_database_records(&datastore, &opctx).await;
        sled
    }

    async fn support_bundle_create_expect_no_capacity(
        datastore: &DataStore,
        opctx: &OpContext,
        this_nexus_id: OmicronZoneUuid,
    ) {
        let err = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for tests",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect_err("Shouldn't provision bundle without datasets");
        let Error::InsufficientCapacity { message } = err else {
            panic!(
                "Unexpected error: {err:?} - we expected 'InsufficientCapacity'"
            );
        };
        assert_eq!(
            CANNOT_ALLOCATE_ERR_MSG,
            message.external_message(),
            "Unexpected error: {message:?}"
        );
    }

    #[tokio::test]
    async fn test_bundle_list_filtering() {
        let logctx = dev::test_setup_log("test_bundle_create_capacity_limits");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let nexus_a = OmicronZoneUuid::new_v4();
        let nexus_b = OmicronZoneUuid::new_v4();

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 5).await;

        let pagparams = DataPageParams::max_page();

        // No bundles exist yet, so the list should be empty

        assert_eq!(
            datastore
                .support_bundle_list_assigned_to_nexus(
                    &opctx,
                    &pagparams,
                    nexus_a,
                    vec![SupportBundleState::Collecting]
                )
                .await
                .expect("Should always be able to list bundles"),
            vec![]
        );

        // Create two bundles on "nexus A", one bundle on "nexus B"

        let bundle_a1 = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: nexus_a,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        let bundle_a2 = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: nexus_a,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        let bundle_b1 = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: nexus_b,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");

        assert_eq!(
            datastore
                .support_bundle_list_assigned_to_nexus(
                    &opctx,
                    &pagparams,
                    nexus_a,
                    vec![SupportBundleState::Collecting]
                )
                .await
                .expect("Should always be able to list bundles")
                .iter()
                .map(|b| b.id)
                .collect::<Vec<_>>(),
            vec![bundle_a1.id, bundle_a2.id,]
        );
        assert_eq!(
            datastore
                .support_bundle_list_assigned_to_nexus(
                    &opctx,
                    &pagparams,
                    nexus_b,
                    vec![SupportBundleState::Collecting]
                )
                .await
                .expect("Should always be able to list bundles")
                .iter()
                .map(|b| b.id)
                .collect::<Vec<_>>(),
            vec![bundle_b1.id,]
        );

        // When we update the state of the bundles, the list results
        // should also be filtered.
        let authz_bundle = authz_support_bundle_from_id(bundle_a1.id.into());
        datastore
            .support_bundle_update(
                &opctx,
                &authz_bundle,
                SupportBundleState::Active,
            )
            .await
            .expect("Should have been able to update state");

        // "bundle_a1" is no longer collecting, so it won't appear here.
        assert_eq!(
            datastore
                .support_bundle_list_assigned_to_nexus(
                    &opctx,
                    &pagparams,
                    nexus_a,
                    vec![SupportBundleState::Collecting]
                )
                .await
                .expect("Should always be able to list bundles")
                .iter()
                .map(|b| b.id)
                .collect::<Vec<_>>(),
            vec![bundle_a2.id,]
        );

        // ... but if we ask for enough states, it'll show up
        assert_eq!(
            datastore
                .support_bundle_list_assigned_to_nexus(
                    &opctx,
                    &pagparams,
                    nexus_a,
                    vec![
                        SupportBundleState::Active,
                        SupportBundleState::Collecting
                    ]
                )
                .await
                .expect("Should always be able to list bundles")
                .iter()
                .map(|b| b.id)
                .collect::<Vec<_>>(),
            vec![bundle_a1.id, bundle_a2.id,]
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bundle_create_capacity_limits() {
        let logctx = dev::test_setup_log("test_bundle_create_capacity_limits");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let this_nexus_id = OmicronZoneUuid::new_v4();

        // No sleds, no datasets. Allocation should fail.

        support_bundle_create_expect_no_capacity(
            &datastore,
            &opctx,
            this_nexus_id,
        )
        .await;

        // Create a sled with a couple pools. Allocation should succeed.

        const POOL_COUNT: usize = 2;
        let _test_sled =
            create_sled_and_zpools(&datastore, &opctx, POOL_COUNT).await;
        let mut bundles = vec![];
        for _ in 0..POOL_COUNT {
            bundles.push(
                datastore
                    .support_bundle_create(
                        &opctx,
                        SupportBundleCreateParams {
                            reason: "for the test",
                            nexus_id: this_nexus_id,
                            user_comment: None,
                            data_selection: BundleDataSelection::all(),
                        },
                    )
                    .await
                    .expect("Should be able to create bundle"),
            );
        }

        // If we try to allocate any more bundles, we'll run out of capacity.

        support_bundle_create_expect_no_capacity(
            &datastore,
            &opctx,
            this_nexus_id,
        )
        .await;

        // If we destroy a bundle, it isn't deleted (yet).
        // This operation should signify that we can start to free up
        // storage on the dataset, but that needs to happen outside the
        // database.
        //
        // We should still expect to hit capacity limits.
        let authz_bundle = authz_support_bundle_from_id(bundles[0].id.into());
        datastore
            .support_bundle_update(
                &opctx,
                &authz_bundle,
                SupportBundleState::Destroying,
            )
            .await
            .expect("Should be able to destroy this bundle");
        support_bundle_create_expect_no_capacity(
            &datastore,
            &opctx,
            this_nexus_id,
        )
        .await;

        // If we delete a bundle, it should be gone. This means we can
        // re-allocate from that dataset which was just freed up.

        let authz_bundle = authz_support_bundle_from_id(bundles[0].id.into());
        datastore
            .support_bundle_delete(&opctx, &authz_bundle)
            .await
            .expect("Should be able to destroy this bundle");
        datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_crud_operations() {
        let logctx = dev::test_setup_log("test_crud_operations");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let test_sled = create_sled_and_zpools(&datastore, &opctx, 1).await;
        let reason = "Bundle for test";
        let this_nexus_id = OmicronZoneUuid::new_v4();

        // Create the bundle, then observe it through the "getter" APIs

        let mut bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason,
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        assert_eq!(bundle.reason_for_creation, reason);
        assert_eq!(bundle.reason_for_failure, None);
        assert_eq!(bundle.assigned_nexus, Some(this_nexus_id.into()));
        assert_eq!(bundle.state, SupportBundleState::Collecting);
        assert_eq!(bundle.zpool_id, test_sled.pools[0].pool.into());
        assert_eq!(bundle.dataset_id, test_sled.pools[0].dataset.into());

        let observed_bundle = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Should be able to get bundle we just created");
        // Overwrite this column; it is modified slightly upon database insertion.
        bundle.time_created = observed_bundle.time_created;
        assert_eq!(bundle, observed_bundle);

        let pagparams = DataPageParams::max_page();
        let observed_bundles = datastore
            .support_bundle_list(&opctx, &pagparams)
            .await
            .expect("Should be able to get bundle we just created");
        assert_eq!(1, observed_bundles.len());
        assert_eq!(bundle, observed_bundles[0]);

        // Destroy the bundle, observe the new state
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        datastore
            .support_bundle_update(
                &opctx,
                &authz_bundle,
                SupportBundleState::Destroying,
            )
            .await
            .expect("Should be able to destroy our bundle");
        let observed_bundle = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Should be able to get bundle we just created");
        assert_eq!(SupportBundleState::Destroying, observed_bundle.state);

        // Delete the bundle, observe that it's gone

        // Verify data selection exists before delete
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        let selection = datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect("Should be able to query data selection");
        // The read-back selection is the one we passed in, plus the default
        // start bound that creation stamps onto every persisted selection
        // (see test_create_stamps_default_start_bound for the full contract).
        assert_ne!(
            selection,
            BundleDataSelection::new(),
            "Data selection should exist before delete"
        );
        assert!(
            selection.time_range().start().is_some(),
            "Persisted selection should carry a start bound"
        );

        datastore
            .support_bundle_delete(&opctx, &authz_bundle)
            .await
            .expect("Should be able to destroy our bundle");
        let observed_bundles = datastore
            .support_bundle_list(&opctx, &pagparams)
            .await
            .expect("Should be able to query when no bundles exist");
        assert!(observed_bundles.is_empty());

        // Verify data selection rows were also cleaned up. The bundle has
        // been deleted, so querying its data selection should fail with
        // not-found.
        datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect_err("Data selection should not exist after bundle delete");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_data_selection_read_without_time_range_row() {
        let logctx = dev::test_setup_log(
            "test_data_selection_read_without_time_range_row",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 1).await;
        let this_nexus_id = OmicronZoneUuid::new_v4();

        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "legacy bundle without a time range row",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");

        // Bundles that were already collected before time ranges existed
        // have no time_range row at all (the schema migration only creates
        // rows for bundles still awaiting collection). Simulate one by
        // deleting the row that creation stamped.
        {
            use nexus_db_schema::schema::support_bundle_data_selection_time_range::dsl;
            diesel::delete(
                dsl::support_bundle_data_selection_time_range
                    .filter(dsl::bundle_id.eq(bundle.id.into_untyped_uuid())),
            )
            .execute_async(&*conn)
            .await
            .expect("Should be able to delete time range row");
        }

        // The read maps the absent row to the default (unbounded) range and
        // preserves the rest of the selection.
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        let selection = datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect("Should be able to read selection without time range row");
        assert_eq!(selection.time_range(), &Default::default());
        assert_eq!(selection, BundleDataSelection::all());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_create_stamps_default_start_bound() {
        let logctx =
            dev::test_setup_log("test_create_stamps_default_start_bound");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 2).await;
        let this_nexus_id = OmicronZoneUuid::new_v4();

        // A selection persisted without a time range comes back with the
        // default start bound stamped at creation; everything else is
        // unchanged.
        let windowless = BundleDataSelection::all();
        assert!(!windowless.time_range().has_bounds());
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "windowless selection",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: windowless.clone(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        let mut selection = datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect("Should be able to query data selection");
        let range = selection.time_range();
        assert!(
            range.start().is_some(),
            "persisted selection should carry a start bound"
        );
        assert!(range.end().is_none(), "no end bound was supplied");
        selection.set_time_range(Default::default());
        assert_eq!(
            selection, windowless,
            "creation should change nothing but the time range"
        );

        // A selection with explicit bounds round-trips exactly: supplied
        // bounds always win over the default.
        let now = omicron_common::now_db_precision();
        let bounded = BundleDataSelection::all().with_time_range(
            nexus_types::support_bundle::BundleTimeRange::new(
                Some(now - chrono::Duration::hours(2)),
                Some(now - chrono::Duration::hours(1)),
            )
            .expect("valid range"),
        );
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "bounded selection",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: bounded.clone(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        let selection = datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect("Should be able to query data selection");
        assert_eq!(
            selection, bounded,
            "explicit bounds should round-trip unmodified"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bundle_delete_wrong_state_preserves_data_selection() {
        let logctx = dev::test_setup_log(
            "test_bundle_delete_wrong_state_preserves_data_selection",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 1).await;
        let this_nexus_id = OmicronZoneUuid::new_v4();

        // Create a bundle (starts in Collecting state).
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "test wrong-state delete",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        assert_eq!(bundle.state, SupportBundleState::Collecting);

        // Verify data selection exists.
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        let selection_before = datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect("Data selection should exist");

        // Try to delete the bundle while it's still Collecting — should fail.
        datastore
            .support_bundle_delete(&opctx, &authz_bundle)
            .await
            .expect_err(
                "Should not be able to delete bundle in Collecting state",
            );

        // Verify the bundle still exists.
        let observed = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Bundle should still exist after failed delete");
        assert_eq!(observed.state, SupportBundleState::Collecting);

        // Verify data selection rows were not partially deleted.
        let selection_after = datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect("Data selection should still exist after failed delete");
        assert_eq!(selection_before, selection_after);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    fn get_in_service_nexuses_from_blueprint(
        bp: &Blueprint,
    ) -> Vec<OmicronZoneUuid> {
        bp.sleds
            .values()
            .flat_map(|sled_config| {
                let mut nexus_zones = vec![];
                for zone in &sled_config.zones {
                    if matches!(zone.zone_type, BlueprintZoneType::Nexus(_))
                        && zone.disposition.is_in_service()
                    {
                        nexus_zones.push(zone.id);
                    }
                }
                nexus_zones
            })
            .collect()
    }

    fn get_in_service_debug_datasets_from_blueprint(
        bp: &Blueprint,
    ) -> Vec<DatasetUuid> {
        bp.sleds
            .values()
            .flat_map(|sled_config| {
                let mut debug_datasets = vec![];
                for dataset in sled_config.datasets.iter() {
                    if matches!(dataset.kind, DebugDatasetKind)
                        && dataset.disposition.is_in_service()
                    {
                        debug_datasets.push(dataset.id);
                    }
                }
                debug_datasets
            })
            .collect()
    }

    fn expunge_dataset_for_bundle(bp: &mut Blueprint, bundle: &SupportBundle) {
        for sled in bp.sleds.values_mut() {
            for mut dataset in sled.datasets.iter_mut() {
                if dataset.id == bundle.dataset_id.into() {
                    dataset.disposition = BlueprintDatasetDisposition::Expunged;
                }
            }
        }
    }

    fn expunge_nexus_for_bundle(bp: &mut Blueprint, bundle: &SupportBundle) {
        for sled in bp.sleds.values_mut() {
            for mut zone in &mut sled.zones {
                if zone.id == bundle.assigned_nexus.unwrap().into() {
                    zone.disposition = BlueprintZoneDisposition::Expunged {
                        as_of_generation: SledConfigGeneration::new(),
                        ready_for_cleanup: true,
                    };
                }
            }
        }
    }

    #[tokio::test]
    async fn test_bundle_failed_from_expunged_dataset() {
        static TEST_NAME: &str = "test_bundle_failed_from_expunged_dataset";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut rng = SimRngState::from_seed(TEST_NAME);
        let (_example, mut bp1) = ExampleSystemBuilder::new_with_rng(
            &logctx.log,
            rng.next_system_rng(),
        )
        .build();

        // Weirdly, the "ExampleSystemBuilder" blueprint has a parent blueprint,
        // but which isn't exposed through the API. Since we're only able to see
        // the blueprint it emits, that means we can't actually make it the
        // target because "the parent blueprint is not the current target".
        //
        // Instead of dealing with that, we lie: claim this is the primordial
        // blueprint, with no parent.
        //
        // Regardless, make this starter blueprint our target.
        bp1.parent_blueprint_id = None;
        bp_insert_and_make_target(&opctx, &datastore, &bp1).await;

        // Manually perform the equivalent of blueprint execution to populate
        // database records.
        let sleds = TestSled::new_from_blueprint(&bp1);
        for sled in &sleds {
            sled.create_database_records(&datastore, &opctx).await;
        }

        // Extract Nexus and Dataset information from the generated blueprint.
        let this_nexus_id = get_in_service_nexuses_from_blueprint(&bp1)
            .get(0)
            .map(|id| *id)
            .expect("There should be a Nexus in the example blueprint");
        let debug_datasets = get_in_service_debug_datasets_from_blueprint(&bp1);
        assert!(!debug_datasets.is_empty());

        // When we create a bundle, it should exist on a dataset provisioned by
        // the blueprint.
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        assert_eq!(bundle.assigned_nexus, Some(this_nexus_id.into()));
        assert!(
            debug_datasets.contains(&DatasetUuid::from(bundle.dataset_id)),
            "Bundle should have been allocated from a blueprint dataset"
        );

        // If we try to "fail support bundles" from expunged datasets/nexuses,
        // we should see a no-op. Nothing has been expunged yet!
        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp1, this_nexus_id)
            .await
            .expect(
                "Should have been able to perform no-op support bundle failure",
            );
        assert_eq!(SupportBundleExpungementReport::default(), report);

        // Expunge the bundle's dataset (manually)
        let bp2 = {
            let mut bp2 = bp1.clone();
            bp2.id = BlueprintUuid::new_v4();
            bp2.parent_blueprint_id = Some(bp1.id);
            expunge_dataset_for_bundle(&mut bp2, &bundle);
            bp2
        };
        bp_insert_and_make_target(&opctx, &datastore, &bp2).await;

        datastore
            .support_bundle_fail_expunged(&opctx, &bp1, this_nexus_id)
            .await
            .expect_err("bp1 is no longer the target; this should fail");
        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp2, this_nexus_id)
            .await
            .expect("Should have been able to mark bundle state as failed");
        assert_eq!(
            SupportBundleExpungementReport {
                bundles_failed_missing_datasets: 1,
                ..Default::default()
            },
            report
        );

        let observed_bundle = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Should be able to get bundle we just failed");
        assert_eq!(SupportBundleState::Failed, observed_bundle.state);
        assert!(
            observed_bundle
                .reason_for_failure
                .unwrap()
                .contains(FAILURE_REASON_NO_DATASET)
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bundle_deleted_from_expunged_dataset() {
        static TEST_NAME: &str = "test_bundle_deleted_from_expunged_dataset";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut rng = SimRngState::from_seed(TEST_NAME);
        let (_example, mut bp1) = ExampleSystemBuilder::new_with_rng(
            &logctx.log,
            rng.next_system_rng(),
        )
        .build();

        // Weirdly, the "ExampleSystemBuilder" blueprint has a parent blueprint,
        // but which isn't exposed through the API. Since we're only able to see
        // the blueprint it emits, that means we can't actually make it the
        // target because "the parent blueprint is not the current target".
        //
        // Instead of dealing with that, we lie: claim this is the primordial
        // blueprint, with no parent.
        //
        // Regardless, make this starter blueprint our target.
        bp1.parent_blueprint_id = None;
        bp_insert_and_make_target(&opctx, &datastore, &bp1).await;

        // Manually perform the equivalent of blueprint execution to populate
        // database records.
        let sleds = TestSled::new_from_blueprint(&bp1);
        for sled in &sleds {
            sled.create_database_records(&datastore, &opctx).await;
        }

        // Extract Nexus and Dataset information from the generated blueprint.
        let this_nexus_id = get_in_service_nexuses_from_blueprint(&bp1)
            .get(0)
            .map(|id| *id)
            .expect("There should be a Nexus in the example blueprint");
        let debug_datasets = get_in_service_debug_datasets_from_blueprint(&bp1);
        assert!(!debug_datasets.is_empty());

        // When we create a bundle, it should exist on a dataset provisioned by
        // the blueprint.
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: this_nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");
        assert_eq!(bundle.assigned_nexus, Some(this_nexus_id.into()));
        assert!(
            debug_datasets.contains(&DatasetUuid::from(bundle.dataset_id)),
            "Bundle should have been allocated from a blueprint dataset"
        );

        // Start the deletion of this bundle
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        datastore
            .support_bundle_update(
                &opctx,
                &authz_bundle,
                SupportBundleState::Destroying,
            )
            .await
            .expect("Should have been able to update state");

        // If we try to "fail support bundles" from expunged datasets/nexuses,
        // we should see a no-op. Nothing has been expunged yet!
        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp1, this_nexus_id)
            .await
            .expect(
                "Should have been able to perform no-op support bundle failure",
            );
        assert_eq!(SupportBundleExpungementReport::default(), report);

        // Expunge the bundle's dataset (manually)
        let bp2 = {
            let mut bp2 = bp1.clone();
            bp2.id = BlueprintUuid::new_v4();
            bp2.parent_blueprint_id = Some(bp1.id);
            expunge_dataset_for_bundle(&mut bp2, &bundle);
            bp2
        };
        bp_insert_and_make_target(&opctx, &datastore, &bp2).await;

        datastore
            .support_bundle_fail_expunged(&opctx, &bp1, this_nexus_id)
            .await
            .expect_err("bp1 is no longer the target; this should fail");
        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp2, this_nexus_id)
            .await
            .expect("Should have been able to mark bundle state as failed");
        assert_eq!(
            SupportBundleExpungementReport {
                bundles_deleted_missing_datasets: 1,
                ..Default::default()
            },
            report
        );

        // Should observe no bundles (it should have been deleted)
        let pagparams = DataPageParams::max_page();
        let observed_bundles = datastore
            .support_bundle_list(&opctx, &pagparams)
            .await
            .expect("Should be able to query when no bundles exist");
        assert!(observed_bundles.is_empty());

        // Verify data selection rows were also cleaned up.
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        datastore
            .support_bundle_data_selection_get(&opctx, &authz_bundle)
            .await
            .expect_err("Data selection should not exist after bundle delete");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bundle_failed_from_expunged_nexus_no_reassign() {
        static TEST_NAME: &str =
            "test_bundle_failed_from_expunged_nexus_no_reassign";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut rng = SimRngState::from_seed(TEST_NAME);
        let (_example, mut bp1) = ExampleSystemBuilder::new_with_rng(
            &logctx.log,
            rng.next_system_rng(),
        )
        .build();

        bp1.parent_blueprint_id = None;
        bp_insert_and_make_target(&opctx, &datastore, &bp1).await;

        // Manually perform the equivalent of blueprint execution to populate
        // database records.
        let sleds = TestSled::new_from_blueprint(&bp1);
        for sled in &sleds {
            sled.create_database_records(&datastore, &opctx).await;
        }

        // Extract Nexus and Dataset information from the generated blueprint.
        let nexus_ids = get_in_service_nexuses_from_blueprint(&bp1);
        let debug_datasets = get_in_service_debug_datasets_from_blueprint(&bp1);
        assert!(!debug_datasets.is_empty());

        // When we create a bundle, it should exist on a dataset provisioned by
        // the blueprint.
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: nexus_ids[0],
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");

        assert_eq!(bundle.state, SupportBundleState::Collecting);
        assert_eq!(bundle.assigned_nexus, Some(nexus_ids[0].into()));
        assert!(
            debug_datasets.contains(&DatasetUuid::from(bundle.dataset_id)),
            "Bundle should have been allocated from a blueprint dataset"
        );

        // Expunge the bundle's dataset. This marks it as "failed", and
        // is a prerequisite for the bundle not later being re-assigned.
        let bp2 = {
            let mut bp2 = bp1.clone();
            bp2.id = BlueprintUuid::new_v4();
            bp2.parent_blueprint_id = Some(bp1.id);
            expunge_dataset_for_bundle(&mut bp2, &bundle);
            bp2
        };
        bp_insert_and_make_target(&opctx, &datastore, &bp2).await;

        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp2, nexus_ids[0])
            .await
            .expect("Should have been able to mark bundle state as failed");
        assert_eq!(
            SupportBundleExpungementReport {
                bundles_failed_missing_datasets: 1,
                ..Default::default()
            },
            report
        );

        let observed_bundle = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Should be able to get bundle we just failed");
        assert_eq!(SupportBundleState::Failed, observed_bundle.state);
        assert!(
            observed_bundle
                .reason_for_failure
                .unwrap()
                .contains(FAILURE_REASON_NO_DATASET)
        );

        // Expunge the bundle's Nexus
        let bp3 = {
            let mut bp3 = bp2.clone();
            bp3.id = BlueprintUuid::new_v4();
            bp3.parent_blueprint_id = Some(bp2.id);
            expunge_nexus_for_bundle(&mut bp3, &bundle);
            bp3
        };
        bp_insert_and_make_target(&opctx, &datastore, &bp3).await;

        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp3, nexus_ids[1])
            .await
            .expect("Should have been able to mark bundle state as failed");

        // Although the record for this bundle already exists, it is not
        // re-assigned, and the original reason for it failing (dataset loss) is
        // preserved.
        assert_eq!(SupportBundleExpungementReport::default(), report);

        let observed_bundle = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Should be able to get bundle we just failed");
        assert_eq!(SupportBundleState::Failed, observed_bundle.state);
        assert!(
            observed_bundle
                .reason_for_failure
                .unwrap()
                .contains(FAILURE_REASON_NO_DATASET)
        );

        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        datastore
            .support_bundle_delete(&opctx, &authz_bundle)
            .await
            .expect("Should have been able to delete support bundle");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bundle_failed_from_expunged_nexus_with_reassign() {
        static TEST_NAME: &str =
            "test_bundle_failed_from_expunged_nexus_with_reassign";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut rng = SimRngState::from_seed(TEST_NAME);
        let (_example, mut bp1) = ExampleSystemBuilder::new_with_rng(
            &logctx.log,
            rng.next_system_rng(),
        )
        .build();

        bp1.parent_blueprint_id = None;
        bp_insert_and_make_target(&opctx, &datastore, &bp1).await;

        // Manually perform the equivalent of blueprint execution to populate
        // database records.
        let sleds = TestSled::new_from_blueprint(&bp1);
        for sled in &sleds {
            sled.create_database_records(&datastore, &opctx).await;
        }

        // Extract Nexus and Dataset information from the generated blueprint.
        let nexus_ids = get_in_service_nexuses_from_blueprint(&bp1);
        let debug_datasets = get_in_service_debug_datasets_from_blueprint(&bp1);
        assert!(!debug_datasets.is_empty());

        // When we create a bundle, it should exist on a dataset provisioned by
        // the blueprint.
        let bundle = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "for the test",
                    nexus_id: nexus_ids[0],
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("Should be able to create bundle");

        assert_eq!(bundle.state, SupportBundleState::Collecting);
        assert_eq!(bundle.assigned_nexus, Some(nexus_ids[0].into()));
        assert!(
            debug_datasets.contains(&DatasetUuid::from(bundle.dataset_id)),
            "Bundle should have been allocated from a blueprint dataset"
        );

        // Update the bundle's state.
        //
        // This is what we would do when we finish collecting, and
        // provisioned storage on a sled.
        let authz_bundle = authz_support_bundle_from_id(bundle.id.into());
        datastore
            .support_bundle_update(
                &opctx,
                &authz_bundle,
                SupportBundleState::Active,
            )
            .await
            .expect("Should have been able to update state");

        // Expunge the bundle's Nexus (manually)
        let bp2 = {
            let mut bp2 = bp1.clone();
            bp2.id = BlueprintUuid::new_v4();
            bp2.parent_blueprint_id = Some(bp1.id);
            expunge_nexus_for_bundle(&mut bp2, &bundle);
            bp2
        };
        bp_insert_and_make_target(&opctx, &datastore, &bp2).await;

        let report = datastore
            .support_bundle_fail_expunged(&opctx, &bp2, nexus_ids[1])
            .await
            .expect("Should have been able to mark bundle state as destroying");

        assert_eq!(
            SupportBundleExpungementReport {
                bundles_failing_missing_nexus: 0,
                bundles_reassigned: 1,
                ..Default::default()
            },
            report
        );

        let observed_bundle = datastore
            .support_bundle_get(&opctx, bundle.id.into())
            .await
            .expect("Should be able to get bundle we reassigned");
        assert_eq!(SupportBundleState::Active, observed_bundle.state);
        assert_eq!(
            observed_bundle.assigned_nexus.unwrap(),
            nexus_ids[1].into(),
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bundle_list_time_ordering() {
        let logctx = dev::test_setup_log("test_bundle_list_time_ordering");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 3).await;
        let this_nexus_id = OmicronZoneUuid::new_v4();

        // Create multiple bundles with slight time delays to ensure different creation times
        let mut bundle_ids = Vec::new();
        let mut bundle_times = Vec::new();

        for _i in 0..3 {
            let bundle = datastore
                .support_bundle_create(
                    &opctx,
                    SupportBundleCreateParams {
                        reason: "Bundle for time ordering test",
                        nexus_id: this_nexus_id,
                        user_comment: None,
                        data_selection: BundleDataSelection::all(),
                    },
                )
                .await
                .expect("Should be able to create bundle");
            bundle_ids.push(bundle.id);
            bundle_times.push(bundle.time_created);

            // Small delay to ensure different creation times
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }

        // List bundles using time-based pagination
        let pagparams = DataPageParams::max_page();
        let observed_bundles = datastore
            .support_bundle_list(&opctx, &pagparams)
            .await
            .expect("Should be able to list bundles");

        assert_eq!(3, observed_bundles.len());

        // Verify bundles are ordered by creation time (ascending)
        for i in 0..observed_bundles.len() - 1 {
            assert!(
                observed_bundles[i].time_created
                    <= observed_bundles[i + 1].time_created,
                "Bundles should be ordered by creation time (ascending). Bundle at index {} has time {:?}, but bundle at index {} has time {:?}",
                i,
                observed_bundles[i].time_created,
                i + 1,
                observed_bundles[i + 1].time_created
            );
        }

        // Verify that the bundles are our created bundles
        let returned_ids: Vec<_> =
            observed_bundles.iter().map(|b| b.id).collect();
        for bundle_id in &bundle_ids {
            assert!(
                returned_ids.contains(bundle_id),
                "Bundle ID {:?} should be in the returned list",
                bundle_id
            );
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    fn make_fm_sitrep(
        support_bundle_generation: SitrepSupportBundleGeneration,
    ) -> nexus_types::fm::Sitrep {
        use nexus_types::fm::Sitrep;
        use nexus_types::fm::SitrepMetadata;
        use omicron_uuid_kinds::CollectionUuid;
        use omicron_uuid_kinds::SitrepUuid;
        Sitrep {
            metadata: SitrepMetadata {
                id: SitrepUuid::new_v4(),
                inv_collection_id: CollectionUuid::new_v4(),
                creator_id: OmicronZoneUuid::new_v4(),
                comment: String::new(),
                time_created: chrono::Utc::now(),
                parent_sitrep_id: None,
                next_inv_min_time_started: chrono::Utc::now(),
                alert_generation: SitrepAlertGeneration::new(),
                support_bundle_generation,
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: Default::default(),
            ereports_by_id: Default::default(),
            problems: Default::default(),
        }
    }

    #[tokio::test]
    async fn support_bundle_create_fm_created_writes_marker() {
        use diesel::SelectableHelper;
        use nexus_db_model::fm::RendezvousSupportBundleCreated;

        let logctx = dev::test_setup_log(
            "support_bundle_create_fm_created_writes_marker",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 1).await;
        datastore
            .fm_sitrep_insert(
                opctx,
                make_fm_sitrep(SitrepSupportBundleGeneration::from_u32(3)),
                None,
            )
            .await
            .unwrap();

        let bundle_id = SupportBundleUuid::new_v4();
        let case_id = CaseUuid::new_v4();
        let nexus_id = OmicronZoneUuid::new_v4();
        let outcome = datastore
            .fm_rendezvous_support_bundle_create(
                &opctx,
                bundle_id,
                case_id,
                SitrepSupportBundleGeneration::from_u32(3),
                SupportBundleCreateParams {
                    reason: "fm happy path",
                    nexus_id,
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect(
                "fm_rendezvous_support_bundle_create happy path should succeed",
            );
        let SitrepGuardedInsertOutcome::Created(bundle) = outcome else {
            panic!("expected the bundle to be created, got {outcome:?}");
        };

        assert_eq!(SupportBundleUuid::from(bundle.id), bundle_id);
        assert_eq!(bundle.fm_case_id, Some(case_id.into()));
        assert_eq!(bundle.state, SupportBundleState::Collecting);
        assert_eq!(bundle.assigned_nexus, Some(nexus_id.into()));

        let marker = marker_dsl::rendezvous_support_bundle_created
            .filter(
                marker_dsl::support_bundle_id.eq(bundle_id.into_untyped_uuid()),
            )
            .select(RendezvousSupportBundleCreated::as_select())
            .first_async::<RendezvousSupportBundleCreated>(&*conn)
            .await
            .unwrap();
        assert_eq!(
            marker.created_at_generation(),
            SitrepSupportBundleGeneration::from_u32(3)
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn support_bundle_create_fm_already_exists_without_marker() {
        let logctx = dev::test_setup_log(
            "support_bundle_create_fm_already_exists_without_marker",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Two free datasets: the first backs the marker-free bundle row we
        // plant below; the second lets the FM create reach the sitrep-guard
        // (the free-dataset lookup precedes the guarded insert).
        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 2).await;
        datastore
            .fm_sitrep_insert(
                opctx,
                make_fm_sitrep(SitrepSupportBundleGeneration::new()),
                None,
            )
            .await
            .unwrap();

        // Plant a bundle row with no marker by creating it through the
        // non-FM (user) path, which never writes a
        // `rendezvous_support_bundle_created` row. Reuse its id for the FM
        // request so the inner INSERT conflicts on the primary key.
        let planted = datastore
            .support_bundle_create(
                &opctx,
                SupportBundleCreateParams {
                    reason: "marker-free row",
                    nexus_id: OmicronZoneUuid::new_v4(),
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await
            .expect("user-path create should succeed");
        let bundle_id = SupportBundleUuid::from(planted.id);

        let result = datastore
            .fm_rendezvous_support_bundle_create(
                &opctx,
                bundle_id,
                CaseUuid::new_v4(),
                SitrepSupportBundleGeneration::new(),
                SupportBundleCreateParams {
                    reason: "should hit existing row",
                    nexus_id: OmicronZoneUuid::new_v4(),
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await;
        assert!(
            matches!(result, Ok(SitrepGuardedInsertOutcome::AlreadyCreated)),
            "expected Ok(AlreadyCreated), got {result:?}"
        );

        // No marker may have been written: the `new_marker` CTE is gated by
        // `WHERE EXISTS (SELECT 1 FROM new_resource)`.
        let marker_count: i64 = marker_dsl::rendezvous_support_bundle_created
            .filter(
                marker_dsl::support_bundle_id.eq(bundle_id.into_untyped_uuid()),
            )
            .count()
            .get_result_async(&*conn)
            .await
            .unwrap();
        assert_eq!(marker_count, 0);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn support_bundle_create_fm_stale_sitrep() {
        let logctx =
            dev::test_setup_log("support_bundle_create_fm_stale_sitrep");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let _test_sled = create_sled_and_zpools(&datastore, &opctx, 1).await;
        // Latest sitrep at generation 5; the rendezvous task expects the
        // initial generation, which is stale.
        datastore
            .fm_sitrep_insert(
                opctx,
                make_fm_sitrep(SitrepSupportBundleGeneration::from_u32(5)),
                None,
            )
            .await
            .unwrap();

        let result = datastore
            .fm_rendezvous_support_bundle_create(
                &opctx,
                SupportBundleUuid::new_v4(),
                CaseUuid::new_v4(),
                SitrepSupportBundleGeneration::new(),
                SupportBundleCreateParams {
                    reason: "stale activation",
                    nexus_id: OmicronZoneUuid::new_v4(),
                    user_comment: None,
                    data_selection: BundleDataSelection::all(),
                },
            )
            .await;
        assert!(
            matches!(result, Ok(SitrepGuardedInsertOutcome::StaleSitrep)),
            "expected Ok(StaleSitrep), got {result:?}"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fm_rendezvous_existing_support_bundle_markers_returns_only_present_ids()
     {
        use nexus_db_model::fm::RendezvousSupportBundleCreated;

        let logctx = dev::test_setup_log(
            "fm_rendezvous_existing_support_bundle_markers_returns_only_present_ids",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let present_a = SupportBundleUuid::new_v4();
        let present_b = SupportBundleUuid::new_v4();
        let absent = SupportBundleUuid::new_v4();

        // Insert markers for present_a and present_b only.
        {
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            diesel::insert_into(marker_dsl::rendezvous_support_bundle_created)
                .values(vec![
                    RendezvousSupportBundleCreated::new(
                        present_a,
                        SitrepSupportBundleGeneration::new(),
                    ),
                    RendezvousSupportBundleCreated::new(
                        present_b,
                        SitrepSupportBundleGeneration::new(),
                    ),
                ])
                .execute_async(&*conn)
                .await
                .unwrap();
        }

        let candidates = vec![present_a, absent, present_b];
        let existing = datastore
            .fm_rendezvous_existing_support_bundle_markers(opctx, &candidates)
            .await
            .expect("query should succeed");

        assert_eq!(existing.len(), 2);
        assert!(existing.contains(&present_a));
        assert!(existing.contains(&present_b));
        assert!(!existing.contains(&absent));

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fm_rendezvous_existing_support_bundle_markers_empty_input_returns_empty()
     {
        let logctx = dev::test_setup_log(
            "fm_rendezvous_existing_support_bundle_markers_empty_input_returns_empty",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let existing = datastore
            .fm_rendezvous_existing_support_bundle_markers(opctx, &[])
            .await
            .expect("empty input must return Ok");

        assert!(existing.is_empty(), "empty input returns empty result");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Creates a support bundle record that is not associated with any FM
    /// case.
    ///
    /// This inserts the record directly, rather than using
    /// `support_bundle_create`, which requires a debug dataset to allocate the
    /// bundle in.
    async fn create_support_bundle(datastore: &DataStore) -> SupportBundleUuid {
        let bundle = SupportBundle::new(
            SupportBundleUuid::new_v4(),
            "test support bundle".to_string(),
            ZpoolUuid::new_v4(),
            // Each bundle gets its own dataset ID, since the
            // `one_bundle_per_dataset` index permits only one bundle per
            // dataset.
            DatasetUuid::new_v4(),
            OmicronZoneUuid::new_v4(),
            None,
            None,
        );
        let id = bundle.id();
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        diesel::insert_into(support_bundle_dsl::support_bundle)
            .values(bundle)
            .execute_async(&*conn)
            .await
            .expect("creating a support bundle should succeed");
        id
    }

    fn problem_link_request(
        support_bundle_id: SupportBundleUuid,
        revision: u32,
    ) -> SupportBundleLink {
        SupportBundleLink {
            support_bundle_id,
            revision: problem::rev(revision),
            linked_sitrep_id: SitrepUuid::new_v4(),
            comment: "test support bundle link".to_string(),
        }
    }

    /// Lists the support bundles attached to a problem as of its current
    /// revision, similarly to the external API.
    async fn list_attached_support_bundles(
        opctx: &OpContext,
        datastore: &DataStore,
        authz_problem: &authz::Problem,
    ) -> BTreeSet<SupportBundleUuid> {
        let mut bundles = BTreeSet::new();
        let mut paginator = Paginator::new(
            // Use a page size of 1 to ensure that any time we list more than
            // one support bundle, pagination is also exercised.
            NonZeroU32::new(1).unwrap(),
            PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let page = datastore
                .problem_list_support_bundles(
                    opctx,
                    authz_problem,
                    &p.current_pagparams(),
                )
                .await
                .expect("listing support bundles should succeed");
            paginator = p.found_batch(&page, &|bundle| {
                (bundle.time_created, bundle.id().into_untyped_uuid())
            });
            // This also ensures that the loop terminates if the query ignores
            // the pagination marker and returns the same page again.
            for bundle in page {
                let id = bundle.id();
                assert!(
                    bundles.insert(id),
                    "support bundle {id} was returned on more than one page \
                     (already listed: {bundles:?})",
                );
            }
        }
        bundles
    }

    /// Tests that a problem's support bundle list includes support bundles
    /// attached at its current revision or any earlier one. Support bundles
    /// that do not exist, support bundles at revisions that have not yet been
    /// made the current revision, and support bundles not attached to the
    /// problem are not returned.
    #[tokio::test]
    async fn test_problem_support_bundle_list_as_of_current_revision() {
        let logctx = dev::test_setup_log(
            "test_problem_support_bundle_list_as_of_current_revision",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        problem::insert_current_sitrep(
            opctx,
            datastore,
            SitrepProblemGeneration::new(),
        )
        .await;

        let (authz_problem, _) =
            problem::create_with_revisions(opctx, datastore, 2).await;
        let (other_problem, _) =
            problem::create_with_revisions(opctx, datastore, 1).await;
        let rev1_bundle = create_support_bundle(datastore).await;
        let rev2_bundle = create_support_bundle(datastore).await;
        let other_bundle = create_support_bundle(datastore).await;
        // A support bundle that is not attached to any problem at all.
        create_support_bundle(datastore).await;
        // A support bundle that is attached to the problem, but has not been
        // created.
        let nonexistent_bundle = SupportBundleUuid::new_v4();

        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &authz_problem,
                &[
                    problem_link_request(rev1_bundle, 1),
                    problem_link_request(nonexistent_bundle, 1),
                    problem_link_request(rev2_bundle, 2),
                ],
            )
            .await
            .expect("attaching support bundles should succeed");
        assert_eq!(
            attached, 3,
            "all support bundle attachment records should be created"
        );
        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &other_problem,
                &[problem_link_request(other_bundle, 1)],
            )
            .await
            .expect("attaching support bundles should succeed");
        assert_eq!(attached, 1, "the attachment should be inserted");

        assert_eq!(
            list_attached_support_bundles(opctx, datastore, &authz_problem)
                .await,
            BTreeSet::new(),
            "a problem at revision zero should have no visible support \
             bundles",
        );

        datastore
            .problem_set_current_revision(
                opctx,
                &authz_problem,
                problem::rev(1),
            )
            .await
            .expect("making revision 1 current should succeed");
        assert_eq!(
            list_attached_support_bundles(opctx, datastore, &authz_problem)
                .await,
            BTreeSet::from([rev1_bundle]),
            "a support bundle attached at a revision which is not yet \
             current, or which does not exist, should not be visible",
        );

        datastore
            .problem_set_current_revision(
                opctx,
                &authz_problem,
                problem::rev(2),
            )
            .await
            .expect("making revision 2 current should succeed");
        assert_eq!(
            list_attached_support_bundles(opctx, datastore, &authz_problem)
                .await,
            BTreeSet::from([rev1_bundle, rev2_bundle]),
            "support bundles attached at earlier revisions should remain \
             attached",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that re-attaching support bundles that are already attached does
    /// not insert them again or modify the existing attachments, even if the
    /// requested revision differs, while any new support bundles in the same
    /// batch are attached.
    #[tokio::test]
    async fn test_problem_attach_support_bundles_is_idempotent() {
        let logctx = dev::test_setup_log(
            "test_problem_attach_support_bundles_is_idempotent",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        problem::insert_current_sitrep(
            opctx,
            datastore,
            SitrepProblemGeneration::new(),
        )
        .await;

        let (authz_problem, _) =
            problem::create_with_revisions(opctx, datastore, 2).await;
        datastore
            .problem_set_current_revision(
                opctx,
                &authz_problem,
                problem::rev(1),
            )
            .await
            .expect("making revision 1 current should succeed");
        let first = create_support_bundle(datastore).await;
        let second = create_support_bundle(datastore).await;

        let attached = datastore
            .problem_attach_support_bundles(opctx, &authz_problem, &[])
            .await
            .expect("attaching no support bundles should succeed");
        assert_eq!(attached, 0);

        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &authz_problem,
                &[problem_link_request(first, 1)],
            )
            .await
            .expect("attaching a support bundle should succeed");
        assert_eq!(attached, 1, "a new attachment should be inserted");

        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &authz_problem,
                &[
                    problem_link_request(first, 1),
                    problem_link_request(second, 1),
                ],
            )
            .await
            .expect(
                "re-attaching a support bundle should succeed idempotently",
            );
        assert_eq!(
            attached, 1,
            "only the support bundle which was not already attached should be \
             inserted"
        );

        // If attaching `first` at revision 2 overwrote the existing
        // attachment, it would no longer be visible at revision 1.
        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &authz_problem,
                &[problem_link_request(first, 2)],
            )
            .await
            .expect(
                "re-attaching a support bundle should succeed idempotently",
            );
        assert_eq!(
            attached, 0,
            "an existing attachment should not be re-created"
        );
        assert_eq!(
            list_attached_support_bundles(opctx, datastore, &authz_problem)
                .await,
            BTreeSet::from([first, second]),
            "re-attaching a support bundle at a different revision should not \
             modify the existing attachment",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn expectorate_problem_attach_support_bundles() {
        let problem_id: ProblemUuid =
            "e2c7ba5e-2b1d-4c62-9d0b-6a2f8f4c1e01".parse().unwrap();
        let bundle_id: SupportBundleUuid =
            "6f1f3c1e-8d2a-4b7e-9c55-2a4e0d9b8f03".parse().unwrap();
        let authz_problem = authz::Problem::new(
            authz::FLEET,
            problem_id,
            LookupType::by_id(problem_id),
        );
        let records = vec![ProblemSupportBundle::from_sitrep(
            problem_id,
            &problem_link_request(bundle_id, 1),
        )];
        let query = DataStore::problem_attach_support_bundles_query(
            &authz_problem,
            records,
        );
        expectorate_query_contents(
            &query,
            "tests/output/problem_attach_support_bundles.sql",
        )
        .await;
    }

    /// Counts every `problem_support_bundle` record for the problem `id`.
    ///
    /// Unlike [`list_attached_support_bundles`], this does not go through the
    /// problem record, so it also counts records that would be orphaned if the
    /// problem were deleted.
    async fn count_support_bundle_attachments(
        datastore: &DataStore,
        id: ProblemUuid,
    ) -> i64 {
        use nexus_db_schema::schema::problem_support_bundle::dsl as problem_bundle_dsl;

        let conn = datastore.pool_connection_for_tests().await.unwrap();
        problem_bundle_dsl::problem_support_bundle
            .filter(problem_bundle_dsl::problem_id.eq(id.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .expect("counting support bundle attachments should succeed")
    }

    /// Support bundles cannot be attached to a problem that was never created,
    /// has been soft-deleted, or has been hard-deleted.
    #[tokio::test]
    async fn test_problem_attach_support_bundles_deleted_or_missing() {
        let logctx = dev::test_setup_log(
            "test_problem_attach_support_bundles_deleted_or_missing",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        problem::insert_current_sitrep(
            opctx,
            datastore,
            SitrepProblemGeneration::new(),
        )
        .await;
        // Attachments don't require the support bundle to exist, so we needn't
        // create any support bundles here.
        let first = SupportBundleUuid::new_v4();
        let second = SupportBundleUuid::new_v4();

        // A problem that was never created.
        let missing_id = ProblemUuid::new_v4();
        let missing = authz::Problem::new(
            authz::FLEET,
            missing_id,
            LookupType::by_id(missing_id),
        );
        let result = datastore
            .problem_attach_support_bundles(
                opctx,
                &missing,
                &[problem_link_request(first, 1)],
            )
            .await;
        assert!(
            matches!(result, Err(Error::ObjectNotFound { .. })),
            "attaching a support bundle to a missing problem should fail \
             with not-found, got {result:?}"
        );
        assert_eq!(
            count_support_bundle_attachments(datastore, missing_id).await,
            0
        );

        // A soft-deleted problem. Its existing attachment is left alone, and
        // no new attachment may be inserted.
        let (soft_deleted, _) =
            problem::create_with_revisions(opctx, datastore, 1).await;
        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &soft_deleted,
                &[problem_link_request(first, 1)],
            )
            .await
            .expect(
                "attaching a support bundle to a live problem should succeed",
            );
        assert_eq!(attached, 1);
        problem::soft_delete(datastore, &soft_deleted).await;
        let result = datastore
            .problem_attach_support_bundles(
                opctx,
                &soft_deleted,
                &[
                    problem_link_request(first, 1),
                    problem_link_request(second, 1),
                ],
            )
            .await;
        assert!(
            matches!(result, Err(Error::ObjectNotFound { .. })),
            "attaching support bundles to a soft-deleted problem should fail \
             with not-found, got {result:?}"
        );
        assert_eq!(
            count_support_bundle_attachments(datastore, soft_deleted.id())
                .await,
            1,
            "only the attachment from before the problem was deleted should \
             exist",
        );

        // A hard-deleted problem.
        let (hard_deleted, _) =
            problem::create_with_revisions(opctx, datastore, 0).await;
        problem::hard_delete(datastore, &hard_deleted).await;
        let result = datastore
            .problem_attach_support_bundles(
                opctx,
                &hard_deleted,
                &[problem_link_request(first, 1)],
            )
            .await;
        assert!(
            matches!(result, Err(Error::ObjectNotFound { .. })),
            "attaching a support bundle to a hard-deleted problem should fail \
             with not-found, got {result:?}"
        );
        assert_eq!(
            count_support_bundle_attachments(datastore, hard_deleted.id())
                .await,
            0
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
