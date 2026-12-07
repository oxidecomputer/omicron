// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods for alerts and alert delivery dispatching.

use super::DataStore;
use super::RunnableQuery;
use super::problem::InsertProblemChild;
use crate::authz;
use crate::context::OpContext;
use crate::db::model;
use crate::db::model::Alert;
use crate::db::model::DbTypedUuid;
use crate::db::model::fm;
use crate::db::pagination::paginated_multicolumn;
use crate::db::sitrep_guard::SitrepGuardedInsert;
use crate::db::sitrep_guard::SitrepGuardedInsertOutcome;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::DateTime;
use chrono::Utc;
use diesel::dsl::AsSelect;
use diesel::dsl::SqlTypeOf;
use diesel::pg::Pg;
use diesel::prelude::*;
use diesel::query_builder::Query;
use diesel::result::OptionalExtension;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_schema::schema::alert::dsl as alert_dsl;
use nexus_db_schema::schema::problem::dsl as problem_dsl;
use nexus_db_schema::schema::problem_alert::dsl as problem_alert_dsl;
use nexus_types::external_api::alert as external_api;
use nexus_types::fm::case::AlertRequest;
use nexus_types::fm::problem::AlertLink;
use nexus_types::identity::Asset;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::UpdateResult;
use omicron_generation_kinds::SitrepAlertGeneration;
use omicron_uuid_kinds::CaseKind;
use omicron_uuid_kinds::{AlertUuid, CaseUuid, GenericUuid};
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Debug, Default)]
pub struct AlertFilters {
    /// Include only alerts created before this timestamp
    before: Option<DateTime<Utc>>,

    /// Include only alerts created after this timestamp
    after: Option<DateTime<Utc>>,

    /// Include only alerts fully dispatched before this timestamp
    dispatched_before: Option<DateTime<Utc>>,

    /// Include only alerts fully dispatched after this timestamp
    dispatched_after: Option<DateTime<Utc>>,

    /// Include only alerts requested by the fault management case(s) with the
    /// specified UUIDs.
    ///
    /// If multiple case IDs are provided, alerts requested by any of those
    /// cases will be included in the output.
    ///
    /// Note that not all alerts are requested by fault management cases.
    cases: Vec<DbTypedUuid<CaseKind>>,

    /// Include only alerts with the specified alert classes.
    ///
    /// If this is empty, all alert classes will be included.
    classes: Vec<model::AlertClass>,

    /// If `true`, include only alerts that have been fully dispatched.
    /// If `false`, include only alerts that have not been fully dispatched.
    ///
    /// If this argument is not provided, both dispatched and un-dispatched
    /// events are included.
    dispatched: Option<bool>,

    /// If set, include only alerts attached to the specified problem as of
    /// its current revision.
    problem: Option<authz::Problem>,
}

impl AlertFilters {
    pub fn new() -> Self {
        Self::default()
    }

    /// Includes only alerts created at or after `time`
    ///
    /// Returns an error if `time` is after a previously set `before` time.
    pub fn after(mut self, time: DateTime<Utc>) -> Result<Self, Error> {
        if let Some(before) = self.before {
            if time > before {
                return Err(Error::invalid_request(
                    "`after` timestamp must be earlier than `before` \
                    timestamp",
                ));
            }
        }
        self.after = Some(time);
        Ok(self)
    }

    /// Includes only alerts created at or before `time`.
    ///
    /// Returns an error if `time` is before a previously set `after` time.
    pub fn before(mut self, time: DateTime<Utc>) -> Result<Self, Error> {
        if let Some(after) = self.after {
            if after > time {
                return Err(Error::invalid_request(
                    "`before` timestamp must be later than `after` \
                    timestamp",
                ));
            }
        }
        self.before = Some(time);
        Ok(self)
    }

    /// Includes only alerts dispatched at or after `time`
    ///
    /// Returns an error if `time` is after a previously set `dispatched_before`
    /// time.
    pub fn dispatched_after(
        mut self,
        time: DateTime<Utc>,
    ) -> Result<Self, Error> {
        if let Some(false) = self.dispatched {
            return Err(Error::invalid_request(
                "cannot filter by `dispatched_after` when querying \
                 for undispatched alerts (i.e. when `dispatched` is `false`)",
            ));
        }
        if let Some(before) = self.dispatched_before {
            if time > before {
                return Err(Error::invalid_request(
                    "`dispatched_after` timestamp must be earlier \
                    than `dispatched_before` timestamp",
                ));
            }
        }
        self.dispatched_after = Some(time);
        Ok(self)
    }

    /// Includes only alerts dispatched at or before `time`.
    ///
    /// Returns an error if `time` is before a previously set `dispatched_after`
    /// time.
    pub fn dispatched_before(
        mut self,
        time: DateTime<Utc>,
    ) -> Result<Self, Error> {
        if let Some(false) = self.dispatched {
            return Err(Error::invalid_request(
                "cannot filter by `dispatched_before` when querying \
                 for undispatched alerts (i.e. when `dispatched` is `false`)",
            ));
        }
        if let Some(after) = self.dispatched_after {
            if after > time {
                return Err(Error::invalid_request(
                    "`dispatched_before` timestamp must be later \
                    than  `dispatched_after` timestamp",
                ));
            }
        }
        self.dispatched_before = Some(time);
        Ok(self)
    }

    /// Add a set of fault management case IDs to filter by.
    ///
    /// Multiple calls to this method are additive: if this method is called
    /// multiple times on one instance of `AlertFilters`, the query will include
    /// alerts for any of the fault management case IDs passed to *any* of those
    /// calls.
    pub fn for_fm_cases<I>(mut self, cases: impl IntoIterator<Item = I>) -> Self
    where
        I: Into<DbTypedUuid<CaseKind>>,
    {
        self.cases.extend(cases.into_iter().map(Into::into));
        self
    }

    /// Add a set of alert classes to filter by.
    ///
    /// Multiple calls to this method are additive: if this method is called
    /// multiple times on one instance of `AlertFilters`, the query will include
    /// alerts with any of the alert classes passed to *any* of those calls.
    pub fn with_classes<I>(
        mut self,
        classes: impl IntoIterator<Item = I>,
    ) -> Self
    where
        I: Into<model::AlertClass>,
    {
        self.classes.extend(classes.into_iter().map(Into::into));
        self
    }

    /// If `true`, include only dispatched alerts; if `false`, include only
    /// undispatched alerts.
    pub fn dispatched(mut self, dispatched: bool) -> Result<Self, Error> {
        if !dispatched {
            if self.dispatched_after.is_some() {
                return Err(Error::invalid_request(
                    "cannot filter by `dispatched_after` when \
                     querying for undispatched alerts",
                ));
            }
            if self.dispatched_before.is_some() {
                return Err(Error::invalid_request(
                    "cannot filter by `dispatched_before` when \
                     querying for undispatched alerts",
                ));
            }
        }
        self.dispatched = Some(dispatched);
        Ok(self)
    }

    /// Includes only alerts attached to `authz_problem` as of its current
    /// revision.
    ///
    /// Alerts attached in a revision that has not yet been made the problem's
    /// current revision are not included. If the problem has been deleted, no
    /// alerts are included.
    pub fn for_problem(mut self, authz_problem: &authz::Problem) -> Self {
        self.problem = Some(authz_problem.clone());
        self
    }
}

impl TryFrom<external_api::AlertListParams> for AlertFilters {
    type Error = Error;
    fn try_from(
        params: external_api::AlertListParams,
    ) -> Result<Self, Self::Error> {
        let external_api::AlertListParams { alert_class, start_time, end_time } =
            params;

        let mut filters = Self::default();
        if let Some(start_time) = start_time {
            filters = filters.after(start_time)?;
        }
        if let Some(end_time) = end_time {
            filters = filters.before(end_time)?;
        }

        if let Some(alert_class) = alert_class {
            let subscription =
                model::AlertSubscriptionKind::try_from(alert_class)?;
            let classes = subscription.matching_classes()?.collect::<Vec<_>>();

            // If the provided glob doesn't match any classes, give up.
            if classes.is_empty() {
                return Err(Error::non_resourcetype_not_found(format!(
                    "alert class glob '{subscription}' does not match any \
                     existing alert classes"
                )));
            }

            // The `AlertFilters::with_classes` method will `into_iter()` the
            // argument and `extend()` the existing list of classes with it.
            // This is not necessary here, since we just created the alert
            // filters and are not going to add any other classes to it.
            filters.classes = classes;
        }
        Ok(filters)
    }
}

impl DataStore {
    /// Insert an alert row, returning the inserted alert on success.
    ///
    /// If a row with this alert's id already exists, returns
    /// [`Error::ObjectAlreadyExists`]. This is expected: multiple Nexus
    /// instances may race to insert the same alert, so the operation must be
    /// idempotent. We surface this as distinct from a successful
    /// [`CreateResult`] so the caller can increment the "already created"
    /// counter rather than the "created" counter.
    pub async fn alert_create(
        &self,
        opctx: &OpContext,
        alert: Alert,
    ) -> CreateResult<Alert> {
        let conn = self.pool_connection_authorized(opctx).await?;
        let alert_id = alert.id();

        let inserted: Option<Alert> = Self::alert_insert_query(alert)
            .get_result_async(&*conn)
            .await
            .optional()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        let alert = inserted.ok_or_else(|| Error::ObjectAlreadyExists {
            type_name: ResourceType::Alert,
            object_name: alert_id.to_string(),
        })?;

        slog::debug!(
            &opctx.log,
            "published alert";
            "alert_id" => ?alert.id(),
            "alert_class" => %alert.class,
            "alert_case_id" => ?alert.case_id,
            "time_created" => ?alert.identity.time_created,
        );

        Ok(alert)
    }

    /// Insert an alert described by a fault-management [`AlertRequest`],
    /// guarded against stale-sitrep execution.
    ///
    /// Similar to [`Self::alert_create`], but the insert is wrapped in a
    /// [`SitrepGuardedInsert`]: it writes a `rendezvous_alert_created` marker
    /// so a deleted alert is not resurrected by a later rendezvous pass, and
    /// it is gated on the executing sitrep still being current. If the latest
    /// sitrep's `alert_generation` has advanced past `expected_alert_generation`,
    /// the sitrep being executed is stale and this returns
    /// [`SitrepGuardedInsertOutcome::StaleSitrep`]. If the alert was already
    /// created, this returns [`SitrepGuardedInsertOutcome::AlreadyCreated`].
    pub async fn fm_rendezvous_alert_create(
        &self,
        opctx: &OpContext,
        request: &AlertRequest,
        case_id: CaseUuid,
        expected_alert_generation: SitrepAlertGeneration,
    ) -> CreateResult<SitrepGuardedInsertOutcome<Alert>> {
        let conn = self.pool_connection_authorized(opctx).await?;
        let alert = Alert::for_fm_alert_request(request, case_id);

        let guarded = SitrepGuardedInsert::<Alert, _>::new(
            alert.id().into_untyped_uuid(),
            expected_alert_generation,
            Self::alert_insert_query(alert),
        );

        let outcome = guarded
            .execute_async(&conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if let SitrepGuardedInsertOutcome::Created(ref alert) = outcome {
            slog::debug!(
                &opctx.log,
                "published alert for FM alert request";
                "alert_id" => ?alert.id(),
                "alert_class" => %alert.class,
                "alert_case_id" => ?alert.case_id,
                "time_created" => ?alert.identity.time_created,
            );
        }
        Ok(outcome)
    }

    fn alert_insert_query(
        alert: Alert,
    ) -> impl RunnableQuery<Alert> + Query<SqlType = SqlTypeOf<AsSelect<Alert, Pg>>>
    {
        diesel::insert_into(alert_dsl::alert)
            .values(alert)
            .on_conflict(alert_dsl::id)
            .do_nothing()
            .returning(Alert::as_returning())
    }

    pub async fn alert_select_next_for_dispatch(
        &self,
        opctx: &OpContext,
    ) -> Result<Option<Alert>, Error> {
        let conn = self.pool_connection_authorized(&opctx).await?;
        Self::alert_select_next_for_dispatch_query()
            .get_result_async(&*conn)
            .await
            .optional()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Returns the query used by [`Self::alert_select_next_for_dispatch`] to
    /// find the oldest not-yet-dispatched alert.
    ///
    /// The `LIMIT 1` is included here (rather than relying on `first_async`) so
    /// that the query's plan --- and therefore the `EXPLAIN` output exercised by
    /// tests --- matches what actually runs in production.
    fn alert_select_next_for_dispatch_query()
    -> impl RunnableQuery<Alert> + use<> {
        alert_dsl::alert
            .filter(alert_dsl::time_dispatched.is_null())
            .order_by(alert_dsl::time_created.asc())
            .select(Alert::as_select())
            .limit(1)
    }

    pub async fn alert_mark_dispatched(
        &self,
        opctx: &OpContext,
        alert_id: &AlertUuid,
        subscribed: usize,
    ) -> UpdateResult<usize> {
        let subscribed = i64::try_from(subscribed).map_err(|_| {
            // that is way too many alert receivers!
            Error::internal_error("alert subscribed count exceeds i64::MAX")
        })?;
        let conn = self.pool_connection_authorized(&opctx).await?;
        diesel::update(alert_dsl::alert)
            .filter(alert_dsl::id.eq(alert_id.into_untyped_uuid()))
            .filter(
                // Update the alert record if one of the following is true:
                // - The `time_dispatched`` field has not already been set, or
                // - `time_dispatched` IS set, but `num_dispatched` is less than
                //   the number of deliveries we believe has been dispatched.
                //   This may be the case if a webhook receiver which is
                //   subscribed to this alert was added concurrently with
                //   another Nexus' dispatching the alert, and we dispatched the
                //   alert to that receiver but the other Nexus did not. In that
                //   case, we would like to update the record to indicate the
                //   correct number of subscribers.
                alert_dsl::time_dispatched
                    .is_null()
                    .or(alert_dsl::num_dispatched.le(subscribed)),
            )
            .set((
                alert_dsl::time_dispatched.eq(diesel::dsl::now),
                alert_dsl::num_dispatched.eq(subscribed),
            ))
            .execute_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Given a set of alert ids, returns those that have a creation marker row
    /// in the FM `rendezvous_alert_created` table (i.e. the alerts that FM
    /// rendezvous has already created). Used by FM analysis to tell which alert
    /// requests on closed cases have been satisfied, to determine whether any
    /// cases can be dropped (see `nexus_fm::analysis_input::Builder::build`).
    pub async fn fm_rendezvous_existing_alert_markers(
        &self,
        opctx: &OpContext,
        candidates: &[AlertUuid],
    ) -> Result<HashSet<AlertUuid>, Error> {
        use nexus_db_schema::schema::rendezvous_alert_created::dsl as marker_dsl;

        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        if candidates.is_empty() {
            return Ok(HashSet::new());
        }
        let conn = self.pool_connection_authorized(opctx).await?;

        // The candidate list is bounded by the number of alert requests on the
        // parent sitrep's closed cases, so the `eq_any` below shouldn't need to
        // be chunked into batches.
        let candidate_uuids: Vec<Uuid> =
            candidates.iter().map(|id| id.into_untyped_uuid()).collect();

        let rows: Vec<Uuid> = marker_dsl::rendezvous_alert_created
            .filter(marker_dsl::alert_id.eq_any(candidate_uuids))
            .select(marker_dsl::alert_id)
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(rows.into_iter().map(AlertUuid::from_untyped_uuid).collect())
    }

    pub async fn alert_fetch_fm_rendezvous_gen(
        &self,
        opctx: &OpContext,
        authz_alert: &authz::Alert,
    ) -> LookupResult<Option<fm::RendezvousAlertCreated>> {
        use nexus_db_schema::schema::rendezvous_alert_created::dsl as marker_dsl;

        marker_dsl::rendezvous_alert_created
            .filter(
                marker_dsl::alert_id.eq(authz_alert.id().into_untyped_uuid()),
            )
            .select(fm::RendezvousAlertCreated::as_select())
            .first_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .optional()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn alert_list_matching(
        &self,
        opctx: &OpContext,
        filters: &AlertFilters,
        pagparams: &DataPageParams<'_, (DateTime<Utc>, Uuid)>,
    ) -> ListResultVec<(Alert, Option<fm::RendezvousAlertCreated>)> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        if let Some(authz_problem) = &filters.problem {
            opctx.authorize(authz::Action::ListChildren, authz_problem).await?;
        }

        Self::alert_list_matching_query(filters, pagparams)
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    fn alert_list_matching_query(
        filters: &AlertFilters,
        pagparams: &DataPageParams<'_, (DateTime<Utc>, Uuid)>,
    ) -> impl RunnableQuery<(Alert, Option<fm::RendezvousAlertCreated>)> + use<>
    {
        use nexus_db_schema::schema::rendezvous_alert_created::dsl as marker_dsl;

        let mut query = paginated_multicolumn(
            alert_dsl::alert,
            (alert_dsl::time_created, alert_dsl::id),
            &pagparams,
        )
        // The singleton probe alert should not appear in the alert list.
        .filter(alert_dsl::alert_class.ne(model::AlertClass::Probe))
        .left_join(marker_dsl::rendezvous_alert_created)
        .select((
            Alert::as_select(),
            Option::<fm::RendezvousAlertCreated>::as_select(),
        ));

        let &AlertFilters {
            before,
            after,
            dispatched_before,
            dispatched_after,
            dispatched,
            ref cases,
            ref classes,
            ref problem,
        } = filters;
        if let Some(before) = before {
            query = query.filter(alert_dsl::time_created.le(before));
        }

        if let Some(after) = after {
            query = query.filter(alert_dsl::time_created.ge(after));
        }

        if let Some(before) = dispatched_before {
            query = query.filter(alert_dsl::time_dispatched.le(before));
        }

        if let Some(after) = dispatched_after {
            query = query.filter(alert_dsl::time_dispatched.ge(after));
        }

        if let Some(dispatched) = dispatched {
            if dispatched {
                query = query.filter(alert_dsl::time_dispatched.is_not_null());
            } else {
                query = query.filter(alert_dsl::time_dispatched.is_null());
            }
        }

        if !cases.is_empty() {
            query = query.filter(alert_dsl::case_id.eq_any(cases.clone()));
        }

        if !classes.is_empty() {
            query =
                query.filter(alert_dsl::alert_class.eq_any(classes.clone()));
        }

        // If there is a problem filter, select only alerts attached to that
        // problem at its current revision or earlier.
        if let Some(authz_problem) = problem {
            // Note: logically, we would INNER JOIN the `alert` table with the
            // `problem_alert` table, but this is a subquery instead, because
            // diesel joins change the query's type (even when boxed), so one
            // cannot be added conditionally here. Since `(problem_id,
            // alert_id)` is the primary key of `problem_alert`, the subquery
            // selects each alert at most once, and the query plan ends up being
            // a lookup join anyway, so it should be equivalent.
            let attached_to_problem = problem_alert_dsl::problem_alert
                // INNER JOIN `problem_alert` with the `problem` table to select
                // the problem's currently active revision, in order to select
                // only alerts attached at or before that revision.
                .inner_join(
                    problem_dsl::problem.on(problem_dsl::id
                        .eq(problem_alert_dsl::problem_id)
                        .and(problem_dsl::time_deleted.is_null())
                        .and(
                            problem_alert_dsl::revision
                                .le(problem_dsl::current_revision),
                        )),
                )
                .filter(
                    problem_alert_dsl::problem_id
                        .eq(authz_problem.id().into_untyped_uuid()),
                )
                .select(problem_alert_dsl::alert_id);
            query = query.filter(alert_dsl::id.eq_any(attached_to_problem));
        }

        query
    }

    /// Creates externally-visible records in the `problem_alert` association
    /// table for alert links requested for `authz_problem` in a sitrep.
    ///
    /// All records created by this method are for the problem ID provided by
    /// `authz_problem`. Callers must pass in only `links` requested for that
    /// problem in the sitrep (i.e. those returned by
    /// [`SitrepProblem::alerts`]).
    ///
    /// This function may create alert links requested by multiple revisions of
    /// the problem's revision history. An alert attached at a given revision
    /// remains attached in subsequent revisions of the problem. Attached alerts
    /// do not become visible in the external API until the revision at which
    /// they were attached (or a later one) becomes the problem's current
    /// revision.
    ///
    /// Attaching alerts to a problem is idempotent. If a given alert UUID is
    /// already attached to the problem, no association record is created for
    /// that alert, even if the existing attachment's revision differs from the
    /// requested one. This function returns the number of new alert link
    /// records that were actually created.
    ///
    /// This does not check that the revisions or the alerts exist. An alert may
    /// be attached before it has been created. In that case, it will not be
    /// returned by `alert_list_matching` with a problem ID filter until the
    /// alert record with the provided ID exists. If such an alert is never
    /// created, its attachment record remains, but is never visible.
    ///
    /// # Errors
    ///
    /// Returns a not-found error for `authz_problem` if the problem does not
    /// exist or has been soft-deleted. If this is the case, no alerts are
    /// attached.
    ///
    /// If `links` is empty, this method returns `Ok(0)` without checking for
    /// the problem's existence.
    ///
    /// [`SitrepProblem::alerts`]: nexus_types::fm::problem::SitrepProblem::alerts
    pub async fn problem_attach_alerts(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        links: impl IntoIterator<Item = &'_ AlertLink>,
    ) -> CreateResult<usize> {
        opctx.authorize(authz::Action::Modify, authz_problem).await?;
        let problem_id = authz_problem.id();
        let records = links
            .into_iter()
            .map(|link| model::ProblemAlert::from_sitrep(problem_id, link))
            .collect::<Vec<_>>();
        if records.is_empty() {
            return Ok(0);
        }

        let conn = self.pool_connection_authorized(opctx).await?;
        Self::problem_attach_alerts_query(authz_problem, records)
            .execute_async(&conn)
            .await
    }

    /// Returns the query run by [`Self::problem_attach_alerts`], which inserts
    /// `records` if and only if the problem exists and has not been
    /// soft-deleted. See [`ProblemGuardedInsert`] for details.
    ///
    /// Every record in `records` must be for `authz_problem`, which
    /// `problem_attach_alerts` ensures by construction.
    ///
    /// The SQL generated by this query is output to
    /// `tests/output/problem_attach_alerts.sql`.
    fn problem_attach_alerts_query(
        authz_problem: &authz::Problem,
        records: Vec<model::ProblemAlert>,
    ) -> InsertProblemChild<
        impl diesel::query_builder::QueryFragment<Pg> + Send + 'static,
    > {
        let insert = diesel::insert_into(problem_alert_dsl::problem_alert)
            .values(records)
            .on_conflict((
                problem_alert_dsl::problem_id,
                problem_alert_dsl::alert_id,
            ))
            .do_nothing()
            .returning(problem_alert_dsl::alert_id);
        InsertProblemChild::new(authz_problem, insert)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::datastore::test_utils::problem;
    use crate::db::explain::ExplainableAsync;
    use crate::db::pagination::Paginator;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::raw_query_builder::expectorate_query_contents;
    use assert_matches::assert_matches;
    use chrono::Utc;
    use dropshot::PaginationOrder;
    use nexus_db_model::fm::RendezvousAlertCreated;
    use nexus_db_schema::schema::rendezvous_alert_created::dsl as alert_marker_dsl;
    use nexus_types::alert::AlertClass;
    use nexus_types::alert::test_alerts;
    use nexus_types::fm::Sitrep;
    use nexus_types::fm::SitrepMetadata;
    use omicron_common::api::external::LookupType;
    use omicron_generation_kinds::SitrepProblemGeneration;
    use omicron_generation_kinds::SitrepSupportBundleGeneration;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::CaseUuid;
    use omicron_uuid_kinds::CollectionUuid;
    use omicron_uuid_kinds::OmicronZoneUuid;
    use omicron_uuid_kinds::ProblemUuid;
    use omicron_uuid_kinds::SitrepUuid;
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;

    fn make_sitrep(alert_generation: SitrepAlertGeneration) -> Sitrep {
        Sitrep {
            metadata: SitrepMetadata {
                id: SitrepUuid::new_v4(),
                inv_collection_id: CollectionUuid::new_v4(),
                creator_id: OmicronZoneUuid::new_v4(),
                comment: String::new(),
                time_created: Utc::now(),
                parent_sitrep_id: None,
                next_inv_min_time_started: Utc::now(),
                alert_generation,
                support_bundle_generation: SitrepSupportBundleGeneration::new(),
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: Default::default(),
            ereports_by_id: Default::default(),
            problems: Default::default(),
        }
    }

    fn make_fm_alert(alert_id: AlertUuid, case_id: CaseUuid) -> Alert {
        let mut alert =
            Alert::new(alert_id, &test_alerts::Foo(json!({}))).unwrap();
        alert.case_id = Some(case_id.into());
        alert
    }

    fn make_alert_request(alert_id: AlertUuid) -> AlertRequest {
        AlertRequest {
            id: alert_id,
            class: nexus_types::alert::AlertClass::TestFoo,
            version: 0,
            payload: json!({}),
            requested_sitrep_id: SitrepUuid::new_v4(),
            comment: String::new(),
        }
    }

    #[tokio::test]
    async fn explain_alert_select_next_for_dispatch() {
        let logctx =
            dev::test_setup_log("explain_alert_select_next_for_dispatch");
        let db = TestDatabase::new_with_pool(&logctx.log).await;
        let pool = db.pool();
        let conn = pool.claim().await.unwrap();

        let query = DataStore::alert_select_next_for_dispatch_query();
        let explanation = query
            .explain_async(&conn)
            .await
            .expect("Failed to explain query - is it valid SQL?");

        eprintln!("{explanation}");

        // This query filters on `time_dispatched IS NULL` and orders by
        // `time_created`. It must be served by an index rather than a full
        // scan; in particular, dropping the old `lookup_undispatched_alerts`
        // partial index in favor of the single-column `time_dispatched` and
        // `time_created` indexes must not have regressed this query into a
        // full table scan.
        assert!(
            !explanation.contains("FULL SCAN"),
            "Found an unexpected FULL SCAN: {explanation}",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn explain_alert_list_matching_default() {
        explain_list_matching_query(
            "explain_alert_list_matching_default",
            AlertFilters::default(),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_created_time() {
        let now = Utc::now();
        explain_list_matching_query(
            "explain_alert_list_matching_created_time",
            AlertFilters::new()
                .after(now - chrono::Duration::hours(1))
                .expect("`after` is before `before`")
                .before(now)
                .expect("`before` is after `after`"),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_dispatched_time() {
        let now = Utc::now();
        explain_list_matching_query(
            "explain_alert_list_matching_dispatched_time",
            AlertFilters::new()
                .dispatched_after(now - chrono::Duration::hours(1))
                .expect("`dispatched_after` is before `dispatched_before`")
                .dispatched_before(now)
                .expect("`dispatched_before` is after `dispatched_after`"),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_dispatched_true() {
        explain_list_matching_query(
            "explain_alert_list_matching_dispatched_true",
            AlertFilters::new()
                .dispatched(true)
                .expect("no conflicting filters"),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_dispatched_false() {
        explain_list_matching_query(
            "explain_alert_list_matching_dispatched_false",
            AlertFilters::new()
                .dispatched(false)
                .expect("no conflicting filters"),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_only_cases() {
        explain_list_matching_query(
            "explain_alert_list_matching_only_cases",
            AlertFilters::new()
                .for_fm_cases([CaseUuid::new_v4(), CaseUuid::new_v4()]),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_only_classes() {
        explain_list_matching_query(
            "explain_alert_list_matching_only_classes",
            AlertFilters::new()
                .with_classes([AlertClass::TestFoo, AlertClass::TestFooBar]),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_cases_and_classes() {
        explain_list_matching_query(
            "explain_alert_list_matching_cases_and_classes",
            AlertFilters::new()
                .for_fm_cases([CaseUuid::new_v4(), CaseUuid::new_v4()])
                .with_classes([AlertClass::TestFoo, AlertClass::TestFooBar]),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_only_problem() {
        explain_list_matching_query(
            "explain_alert_list_matching_only_problem",
            AlertFilters::new()
                .for_problem(&authz_problem_from_id(ProblemUuid::new_v4())),
        )
        .await
    }

    #[tokio::test]
    async fn explain_alert_list_matching_all_filters() {
        let now = Utc::now();
        explain_list_matching_query(
            "explain_alert_list_matching_all_filters",
            AlertFilters::new()
                .after(now - chrono::Duration::hours(2))
                .expect("`after` is before `before`")
                .before(now)
                .expect("`before` is after `after`")
                .dispatched_after(now - chrono::Duration::hours(1))
                .expect("`dispatched_after` is before `dispatched_before`")
                .dispatched_before(now)
                .expect("`dispatched_before` is after `dispatched_after`")
                .dispatched(true)
                .expect("true and dispatched before/after is valid")
                .for_fm_cases([CaseUuid::new_v4(), CaseUuid::new_v4()])
                .with_classes([AlertClass::TestFoo, AlertClass::TestFooBar])
                .for_problem(&authz_problem_from_id(ProblemUuid::new_v4())),
        )
        .await
    }

    fn authz_problem_from_id(id: ProblemUuid) -> authz::Problem {
        authz::Problem::new(authz::FLEET, id, LookupType::by_id(id))
    }

    async fn explain_list_matching_query(
        test_name: &str,
        filters: AlertFilters,
    ) {
        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_pool(&logctx.log).await;
        let pool = db.pool();
        let conn = pool.claim().await.unwrap();

        let pagparams = DataPageParams::<'_, (DateTime<Utc>, Uuid)> {
            marker: None,
            direction: PaginationOrder::Ascending,
            limit: NonZeroU32::new(100).unwrap(),
        };
        eprintln!("--- filters: {filters:#?}\n");

        let query = DataStore::alert_list_matching_query(&filters, &pagparams);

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

    #[tokio::test]
    async fn alert_create_then_already_exists() {
        let logctx = dev::test_setup_log("alert_create_then_already_exists");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let alert =
            Alert::new(AlertUuid::new_v4(), &test_alerts::Foo(json!({})))
                .unwrap();
        let alert_id = alert.id();

        let inserted =
            datastore.alert_create(opctx, alert.clone()).await.unwrap();
        assert_eq!(inserted.id(), alert_id);
        assert!(inserted.case_id.is_none());

        let err = datastore.alert_create(opctx, alert).await.unwrap_err();
        assert!(
            matches!(err, Error::ObjectAlreadyExists { .. }),
            "expected ObjectAlreadyExists, got {err:?}"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fm_rendezvous_alert_create_writes_marker() {
        let logctx =
            dev::test_setup_log("fm_rendezvous_alert_create_writes_marker");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        datastore
            .fm_sitrep_insert(
                opctx,
                make_sitrep(SitrepAlertGeneration::from_u32(1)),
                None,
            )
            .await
            .unwrap();

        let alert_id = AlertUuid::new_v4();
        let case_id = CaseUuid::new_v4();
        let outcome = datastore
            .fm_rendezvous_alert_create(
                opctx,
                &make_alert_request(alert_id),
                case_id,
                SitrepAlertGeneration::from_u32(1),
            )
            .await
            .unwrap();
        let SitrepGuardedInsertOutcome::Created(inserted) = outcome else {
            panic!("expected the alert to be created, got {outcome:?}");
        };
        assert_eq!(inserted.id(), alert_id);
        assert_eq!(inserted.case_id.map(Into::into), Some(case_id));

        let marker = alert_marker_dsl::rendezvous_alert_created
            .filter(alert_marker_dsl::alert_id.eq(alert_id.into_untyped_uuid()))
            .select(RendezvousAlertCreated::as_select())
            .first_async::<RendezvousAlertCreated>(&*conn)
            .await
            .unwrap();
        assert_eq!(
            marker.created_at_generation(),
            SitrepAlertGeneration::new()
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fm_rendezvous_alert_create_already_exists_without_marker() {
        let logctx = dev::test_setup_log(
            "fm_rendezvous_alert_create_already_exists_without_marker",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        datastore
            .fm_sitrep_insert(
                opctx,
                make_sitrep(SitrepAlertGeneration::from_u32(1)),
                None,
            )
            .await
            .unwrap();

        let alert_id = AlertUuid::new_v4();
        let case_id = CaseUuid::new_v4();

        // Plant the alert row directly so no marker exists for it.
        diesel::insert_into(alert_dsl::alert)
            .values(make_fm_alert(alert_id, case_id))
            .execute_async(&*conn)
            .await
            .unwrap();

        let outcome = datastore
            .fm_rendezvous_alert_create(
                opctx,
                &make_alert_request(alert_id),
                case_id,
                SitrepAlertGeneration::from_u32(1),
            )
            .await
            .unwrap();
        assert_matches!(outcome, SitrepGuardedInsertOutcome::AlreadyCreated);

        // No marker may have been written: the `new_marker` CTE is gated
        // by `WHERE EXISTS (SELECT 1 FROM new_resource)`.
        let marker_count: i64 = alert_marker_dsl::rendezvous_alert_created
            .filter(alert_marker_dsl::alert_id.eq(alert_id.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .unwrap();
        assert_eq!(marker_count, 0);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fm_rendezvous_alert_create_stale_sitrep() {
        let logctx =
            dev::test_setup_log("fm_rendezvous_alert_create_stale_sitrep");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Latest sitrep is at generation 5; the rendezvous task expects 1.
        datastore
            .fm_sitrep_insert(
                opctx,
                make_sitrep(SitrepAlertGeneration::from_u32(5)),
                None,
            )
            .await
            .unwrap();

        let outcome = datastore
            .fm_rendezvous_alert_create(
                opctx,
                &make_alert_request(AlertUuid::new_v4()),
                CaseUuid::new_v4(),
                SitrepAlertGeneration::new(),
            )
            .await
            .unwrap();
        assert_matches!(outcome, SitrepGuardedInsertOutcome::StaleSitrep);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fm_rendezvous_existing_alert_markers_returns_only_present_ids() {
        let logctx = dev::test_setup_log(
            "fm_rendezvous_existing_alert_markers_returns_only_present_ids",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let present_a = AlertUuid::new_v4();
        let present_b = AlertUuid::new_v4();
        let absent = AlertUuid::new_v4();

        // Insert markers for present_a and present_b only.
        {
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            diesel::insert_into(alert_marker_dsl::rendezvous_alert_created)
                .values(vec![
                    RendezvousAlertCreated::new(
                        present_a,
                        SitrepAlertGeneration::new(),
                    ),
                    RendezvousAlertCreated::new(
                        present_b,
                        SitrepAlertGeneration::new(),
                    ),
                ])
                .execute_async(&*conn)
                .await
                .unwrap();
        }

        let candidates = vec![present_a, absent, present_b];
        let existing = datastore
            .fm_rendezvous_existing_alert_markers(opctx, &candidates)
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
    async fn fm_rendezvous_existing_alert_markers_empty_input_returns_empty() {
        let logctx = dev::test_setup_log(
            "fm_rendezvous_existing_alert_markers_empty_input_returns_empty",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let existing = datastore
            .fm_rendezvous_existing_alert_markers(opctx, &[])
            .await
            .expect("empty input must return Ok");

        assert!(existing.is_empty(), "empty input returns empty result");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Creates an alert that is not associated with any FM case.
    async fn create_alert(
        opctx: &OpContext,
        datastore: &DataStore,
    ) -> AlertUuid {
        let alert = crate::db::model::Alert::new(
            AlertUuid::new_v4(),
            &nexus_types::alert::test_alerts::Foo(serde_json::json!({})),
        )
        .unwrap();
        datastore
            .alert_create(opctx, alert)
            .await
            .expect("creating an alert should succeed")
            .id()
    }

    fn alert_link_request(alert_id: AlertUuid, revision: u32) -> AlertLink {
        AlertLink {
            alert_id,
            revision: problem::rev(revision),
            linked_sitrep_id: SitrepUuid::new_v4(),
            comment: "test alert link".to_string(),
        }
    }

    /// Lists the alerts attached to a problem, fetching multiple pages until
    /// there are no results to return.
    async fn list_attached_alerts(
        opctx: &OpContext,
        datastore: &DataStore,
        authz_problem: &authz::Problem,
    ) -> BTreeSet<AlertUuid> {
        let filters = AlertFilters::new().for_problem(authz_problem);

        let mut alerts = BTreeSet::new();
        let mut paginator = Paginator::new(
            // Use a page size of 1 to ensure that any time we list more than
            // one alert, pagination is also exercised.
            NonZeroU32::new(1).unwrap(),
            PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let page = datastore
                .alert_list_matching(opctx, &filters, &p.current_pagparams())
                .await
                .expect("listing alerts should succeed");
            paginator = p.found_batch(&page, &|(alert, _)| {
                (alert.time_created(), alert.id().into_untyped_uuid())
            });
            // This also ensures that the loop terminates if the query ignores
            // the pagination marker and returns the same page again.
            for (alert, _) in page {
                let id = alert.id();
                assert!(
                    alerts.insert(id),
                    "alert {id} was returned on more than one page \
                     (already listed: {alerts:?})",
                );
            }
        }
        alerts
    }

    /// Tests that a problem's alert list includes alerts attached at its
    /// current revision or any earlier one. Alerts that do not exist, alerts at
    /// revisions that have not yet been made the current revision, and alerts
    /// not attached to the problem are not returned.
    #[tokio::test]
    async fn test_problem_alert_list_as_of_current_revision() {
        let logctx = dev::test_setup_log(
            "test_problem_alert_list_as_of_current_revision",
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
        let rev1_alert = create_alert(opctx, datastore).await;
        let rev2_alert = create_alert(opctx, datastore).await;
        let other_alert = create_alert(opctx, datastore).await;
        // An alert that is not attached to any problem at all.
        create_alert(opctx, datastore).await;

        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &authz_problem,
                &[
                    alert_link_request(rev1_alert, 1),
                    alert_link_request(rev2_alert, 2),
                ],
            )
            .await
            .expect("attaching alerts should succeed");
        assert_eq!(
            attached, 2,
            "both alert attachment records should be created."
        );
        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &other_problem,
                &[alert_link_request(other_alert, 1)],
            )
            .await
            .expect("attaching alerts should succeed");
        assert_eq!(attached, 1, "the attachment should be inserted");

        assert_eq!(
            list_attached_alerts(opctx, datastore, &authz_problem).await,
            BTreeSet::new(),
            "a problem at revision zero should have no visible alerts",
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
            list_attached_alerts(opctx, datastore, &authz_problem).await,
            BTreeSet::from([rev1_alert]),
            "an alert attached at a revision which is not yet current \
             should not be visible",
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
            list_attached_alerts(opctx, datastore, &authz_problem).await,
            BTreeSet::from([rev1_alert, rev2_alert]),
            "alerts attached at earlier revisions should remain attached",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that re-attaching alerts that are already attached does not insert
    /// them again or modify the existing attachments, even if the requested
    /// revision differs while any new alerts in the same batch are attached.
    #[tokio::test]
    async fn test_problem_attach_alerts_is_idempotent() {
        let logctx =
            dev::test_setup_log("test_problem_attach_alerts_is_idempotent");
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
        let first = create_alert(opctx, datastore).await;
        let second = create_alert(opctx, datastore).await;

        let attached = datastore
            .problem_attach_alerts(opctx, &authz_problem, &[])
            .await
            .expect("attaching no alerts should succeed");
        assert_eq!(attached, 0);

        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &authz_problem,
                &[alert_link_request(first, 1)],
            )
            .await
            .expect("attaching an alert should succeed");
        assert_eq!(attached, 1, "a new attachment should be inserted");

        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &authz_problem,
                &[alert_link_request(first, 1), alert_link_request(second, 1)],
            )
            .await
            .expect("re-attaching an alert should succeed idempotently");
        assert_eq!(
            attached, 1,
            "only the alert which was not already attached should be inserted"
        );

        // If attaching `first` at revision 2 overwrote the existing
        // attachment, it would no longer be visible at revision 1.
        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &authz_problem,
                &[alert_link_request(first, 2)],
            )
            .await
            .expect("re-attaching an alert should succeed idempotently");
        assert_eq!(
            attached, 0,
            "an existing attachment should not be re-created"
        );
        assert_eq!(
            list_attached_alerts(opctx, datastore, &authz_problem).await,
            BTreeSet::from([first, second]),
            "re-attaching an alert at a different revision should not \
             modify the existing attachment",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn expectorate_problem_attach_alerts() {
        let problem_id: ProblemUuid =
            "e2c7ba5e-2b1d-4c62-9d0b-6a2f8f4c1e01".parse().unwrap();
        let alert_id: AlertUuid =
            "0b9e64a4-56a5-4f53-9a3e-0f0d3b4f7c02".parse().unwrap();
        let records = vec![model::ProblemAlert::from_sitrep(
            problem_id,
            &alert_link_request(alert_id, 1),
        )];
        let query = DataStore::problem_attach_alerts_query(
            &authz_problem_from_id(problem_id),
            records,
        );
        expectorate_query_contents(
            &query,
            "tests/output/problem_attach_alerts.sql",
        )
        .await;
    }

    /// Counts every `problem_alert` record for the problem `id`.
    ///
    /// Unlike [`list_attached_alerts`], this does not go through the problem
    /// record, so it also counts records that would be orphaned if the problem
    /// were deleted.
    async fn count_alert_attachments(
        datastore: &DataStore,
        id: ProblemUuid,
    ) -> i64 {
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        problem_alert_dsl::problem_alert
            .filter(problem_alert_dsl::problem_id.eq(id.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .expect("counting alert attachments should succeed")
    }

    /// Alerts cannot be attached to a problem that was never created, has
    /// been soft-deleted, or has been hard-deleted.
    #[tokio::test]
    async fn test_problem_attach_alerts_deleted_or_missing() {
        let logctx = dev::test_setup_log(
            "test_problem_attach_alerts_deleted_or_missing",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        problem::insert_current_sitrep(
            opctx,
            datastore,
            SitrepProblemGeneration::new(),
        )
        .await;
        // Attachments don't require the alert to exist, so we needn't create
        // any alerts here.
        let first = AlertUuid::new_v4();
        let second = AlertUuid::new_v4();

        // A problem that was never created.
        let missing = authz_problem_from_id(ProblemUuid::new_v4());
        let err = datastore
            .problem_attach_alerts(
                opctx,
                &missing,
                &[alert_link_request(first, 1)],
            )
            .await
            .expect_err("attaching an alert to a missing problem should fail");
        assert_matches!(err, Error::ObjectNotFound { .. });
        assert_eq!(count_alert_attachments(datastore, missing.id()).await, 0);

        // A soft-deleted problem. Its existing attachment is left alone, and
        // no new attachment may be inserted.
        let (soft_deleted, _) =
            problem::create_with_revisions(opctx, datastore, 1).await;
        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &soft_deleted,
                &[alert_link_request(first, 1)],
            )
            .await
            .expect("attaching an alert to a live problem should succeed");
        assert_eq!(attached, 1);
        problem::soft_delete(datastore, &soft_deleted).await;
        let err = datastore
            .problem_attach_alerts(
                opctx,
                &soft_deleted,
                &[alert_link_request(first, 1), alert_link_request(second, 1)],
            )
            .await
            .expect_err(
                "attaching alerts to a soft-deleted problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        assert_eq!(
            count_alert_attachments(datastore, soft_deleted.id()).await,
            1,
            "only the attachment from before the problem was deleted should \
             exist",
        );

        // A hard-deleted problem.
        let (hard_deleted, _) =
            problem::create_with_revisions(opctx, datastore, 0).await;
        problem::hard_delete(datastore, &hard_deleted).await;
        let err = datastore
            .problem_attach_alerts(
                opctx,
                &hard_deleted,
                &[alert_link_request(first, 1)],
            )
            .await
            .expect_err(
                "attaching an alert to a hard-deleted problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        assert_eq!(
            count_alert_attachments(datastore, hard_deleted.id()).await,
            0
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
