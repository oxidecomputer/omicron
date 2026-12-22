// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on problems and problem revisions.
//!
//! See [RFD 699](https://rfd.shared.oxide.computer/rfd/0699) for details on
//! problems.
//!
//! ## Problem Lifecycle
//!
//! A single active problem is represented by rows in several different database
//! tables. In order to understand the behavior of the queries in this module,
//! it's helpful to have a high-level overview of these records, when and where
//! they are created and deleted, and when they become visible in the external
//! API.
//!
//! First, of course, each problem has a record in the [`problem`] table, with the
//! problem's UUID as its primary key. These records are created by FM
//! rendezvous when the problem is first requested by the sitrep, and exist as
//! long as the problem exists.
//!
//! The actual state of the problem, however, is represented by a record in the
//! [`problem_revision`] table. Changes to the problem (i.e. updating its
//! description or action required texts, and so on) are represented not by
//! mutating fields on the [`problem`] record, but by creating new
//! [`problem_revision`] records. This is done so that the full revision history
//! of the problem and its changes over time are preserved for later export. The
//! primary key for the revision table is the tuple of `(problem_id, revision)`,
//! where the `revision` is an integer that's incremented each time a new
//! revision is created. The [`problem`] record has a `current_revision` field
//! that stores the revision number of the most recent reveision of that problem
//! that has been fully created in the database.
//!
//! When an external API caller views a problem, the
//! [`DataStore::problem_fetch_current_revision`] function returns its state *as
//! of the revision referenced by its `current_revision`* field. Note that,
//! importantly, this is *not* necessarily the highest revision number in the
//! [`problem_revision`] table for that problem's ID. New revisions are inserted
//! by [`DataStore::problem_revision_insert`] during FM rendezvous. This
//! operation does *not* change the value of the [`problem`] record's
//! `current_revision` field. Instead, a subsequent call to
//! [`DataStore::problem_set_current_revision`] makes a revision the current
//! one, *provided that it exists and the problem has not already advanced to a
//! later revision*.
//!
//! In addition to revision records, there are other child records associated
//! with a problem, of which it can have many. These include association table
//! entries for alerts and support bundles attached to a problem, and entries in
//! the problem's impact list. Such records are all also tagged with the
//! revision number at which they were created, and are considered logically
//! part of that revision: the revision is not considered fully inserted until
//! all records requested by the sitrep with that revision number have been
//! inserted. These child records differ from other datastore "collections"
//! because these records are all logically considered *part* of the problem API
//! resource, rather than independent API resources attached to it. While child
//! resources attached to other API collections *prevent* the collection from
//! being deleted, child records attached to a problem are *owned* by the
//! problem and are therefore deleted along with it.
//!
//! [`DataStore::problem_soft_delete`] deletes a problem by soft-deleting its
//! [`problem`] record (which you probably could have figured out from the
//! name). Other records owned by the problem (i.e., its revisions and their
//! child records) are left in place, but are also considered
//! soft-deleted. All queries that read a problem's child records perform INNER
//! JOINs with the [`problem`] table and filter out problems where
//! `time_deleted` is not `NULL`, so no records associated with a soft-deleted
//! problem are listed. Problems can be hard-deleted by deleting the problem
//! record along with all its children once the problem record has been
//! soft-deleted (but note that this isn't currently implemented).
//!
//! Finally, note that the problem's state (whether it is `active` or
//! `resolved`) is determined by its current revision. Once a problem has had a
//! revision with the `resolved` state made current, no future sitrep will
//! request subsequent revisions of that problem. This property is enforced by
//! the sitrep builder in `nexus-fm`. Problems may only be deleted once they
//! have reached the `resolved` state, which [`DataStore::problem_soft_delete`]
//! enforces. Because problems are only created by the fault management sitrep,
//! the [`SitrepGuardedInsert`] mechanism is used to ensure that if a problem is
//! deleted, a rendezvous task which is operating on an out-of-date sitrep does
//! not re-create the problem.
//!
//! Taking all of this into consideration, along with the knowledge that problem
//! records are only inserted in FM rendezvous, we can piece together the
//! constraints on the various queries that insert these records. In particular:
//!
//! - Inserting a revision may create multiple records (the revision itself, plus
//!   any alert and/or support bundle links and impact list entries that were
//!   added as part of that revision).
//! - Inserting a revision need not be atomic, because the revision does not
//!   become visible until the revision is *made current*, not when it is
//!   inserted. Because revisions are inserted in FM rendezvous, multiple
//!   rendezvous task executions may insert some of the records that comprise
//!   that revision. The revision is only made current once a rendezvous task
//!   has ensured all other records that make up that revision have been
//!   inserted.
//! - However, for the same reason, inserting these records *does* need to be
//!   idempotent, because multiple rendezvous tasks will attempt to create them.
//! - Rendezvous tasks always attempt to insert revision records in order by
//!   revision number, which means earlier revisions are created before later
//!   ones.
//! - The creation of child records must be conditional on the problem still
//!   existing, to prevent a rendezvous task executing an old sitrep from
//!   re-creating records associated with a resolved problem that has been
//!   deleted. While such zombie records would not be visible in the external
//!   API, they would be leaked forever without some mechanism to
//!   garbage-collect them. Making their insertion conditional on the problem's
//!   existence avoids needing a separate GC mechanism.
//! - A caller who wishes to delete a problem, however, does not need to worry
//!   about racing with the concurrent creation of child records. This is
//!   because the problem can only be deleted once its current revision marks it
//!   as `resolved`, and that revision will not be made the current one until
//!   all its child records have been inserted. This property must be upheld by
//!   the fault management rendezvous task.
//!
//! Therefore, rather than using the [`collection_insert`] mechanism, this module
//! provides its own [`InsertProblemChild`] combinator. This combinator performs
//! a CTE that checks that the problem record still exists when inserting a
//! child record, but does not increment an `rcgen` generation counter on the
//! problem itself like [`collection_insert`] does.
//!
//! Because the [`InsertProblemChild`] CTE reads the problem record before
//! inserting the child record(s), it is ordered correctly relative to anything
//! that writes to (or deletes) that record, so once a problem is soft-deleted,
//! no new child records can be created for it. Code that *hard*-deletes
//! problems must likewise ensure that the `problem` record is soft- or
//! hard-deleted either before, or in the same transaction as, the child
//! records owned by that problem. If child records were deleted while the
//! problem record was still live, a rendezvous task could re-create them
//! before the problem record was deleted, and they would be leaked
//! permanently. So don't do that.
//!
//! Deleting a problem does *not* delete its `rendezvous_problem_created`
//! creation marker, or any of the sitrep's records of the problem. The marker
//! is what prevents a rendezvous task from re-creating the problem while a
//! sitrep still requests that problem. Markers are garbage-collected once the
//! sitrep's problem generation indicates no more requests for that problem
//! exist (see `fm_rendezvous_gc`).
//!
//! ## Causality
//!
//! Records in the [`ProblemCausality`] table represent relationships where one
//! problem causes another, as discussed in [§4.2 RFD 699]. We refer to a
//! problem caused by another problem as a _consequence_ of that problem.
//!
//! These link records are (at time of writing) the only entity in our data
//! model which connect two distinct problems. Because of this, the rules
//! governing the visibility and lifetime of the `ProblemCausality` records are
//! a bit complex and potentially unintuitive. Hopefully, the design here will
//! make somewhat more sense if we begin with the user experience we hope to
//! provide for operators and work backwards:
//!
//! - As we described [above](#problem-lifecycle), references to the IDs of
//!   problems which have not yet been made visible in the external API should
//!   not be visible until the problems themselves are.
//!
//! - However, if a cause or consequence of a problem is resolved and then
//!   manually deleted by an operator, we *do* still wish to show a reference
//!   to the deleted problem when listing the non-deleted problem's causes or
//!   consequences. When something is explicitly deleted, it feels preferable to
//!   still say "hi yes this was caused by another thing, which you have
//!   since deleted", rather than silently memory-holing the fact that the
//!   relationship ever existed, even if the referenced problem ID will now 404.
//!
//! - Adding a cause to a problem is logically "mutating" that problem, so it
//!   should create or be part of a new revision of that problem. The link
//!   should therefore only become visible once the revision at which it was
//!   added is visible.
//!
//! - However, it is reasonable to want to communicate that a problem which has
//!   since been resolved is the cause of another problem which is still active,
//!   *even if this is only determined AFTER the cause has been resolved*. Thus,
//!   adding a causal relationship cannot create a new revision of the *cause*,
//!   since a resolved problem can no longer be revised.
//!
//!   The simplest way to navigate this is to say that adding a causal
//!   relationship creates a revision of the *consequence*, but not the *cause*.
//!   This seems a bit weird but maybe kinda makes sense if you squint hard
//!   enough: we could argue that "our understanding of" (imagine me doing air
//!   quotes) the consequence is what has changed when we decide that another
//!   problem is its cause. On the cause's side, the list of consequences does
//!   not substantially change our "understanding" of that problem, and is
//!   instead more of a thing that's provided for navigational purposes. I will
//!   be the first to admit that I am standing on somewhat shaky ground with
//!   this argument, but, well, I really couldn't think of anything better
//!   within the constraints of the rules that the entire data model now rely
//!   on...
//!
//!
//! [`problem`]: crate::db::model::Problem
//! [`problem_revision`]: crate::db::model::ProblemRevision
//! [`collection_insert`]: crate::db::collection_insert
//! [§4.2 RFD 699]: https://rfd.shared.oxide.computer/rfd/0699#causality
use super::DataStore;
use super::RunnableQuery;
use crate::authz;
use crate::authz::ApiResource;
use crate::context::OpContext;
use crate::db::model::DbTypedGeneration;
use crate::db::model::Problem;
use crate::db::model::ProblemCausality;
use crate::db::model::ProblemIdentity;
use crate::db::model::ProblemRevision;
use crate::db::model::ProblemView;
use crate::db::pagination::paginated;
use crate::db::pagination::paginated_multicolumn;
use crate::db::sitrep_guard::SitrepGuardedInsert;
use crate::db::sitrep_guard::SitrepGuardedInsertOutcome;
use crate::db::true_or_cast_error::TrueOrCastError;
use crate::db::true_or_cast_error::matches_sentinel;
use crate::db::update_and_check::UpdateAndCheck;
use crate::db::update_and_check::UpdateStatus;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::DateTime;
use chrono::Utc;
use diesel::pg::Pg;
use diesel::prelude::*;
use diesel::query_builder::AstPass;
use diesel::query_builder::InsertStatement;
use diesel::query_builder::Query;
use diesel::query_builder::QueryFragment;
use diesel::query_builder::QueryId;
use diesel::query_builder::returning::ReturningClause;
use diesel::query_source::QuerySource;
use diesel::sql_types;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_schema::schema::problem::dsl as problem_dsl;
use nexus_db_schema::schema::problem_causality::dsl as causality_dsl;
use nexus_db_schema::schema::problem_revision::dsl as rev_dsl;
use nexus_types::external_api::problem as api;
use nexus_types::fm::problem::ProblemExistence;
use nexus_types::identity::Asset;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::UpdateResult;
use omicron_generation_kinds::ProblemRevNum;
use omicron_generation_kinds::SitrepProblemGeneration;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::ProblemUuid;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashSet;
use uuid::Uuid;

impl DataStore {
    /// Fetches the current revision of an already-fetched problem record,
    /// returning a view of the problem at that revision.
    ///
    /// Since revisions are immutable once written, the returned
    /// [`ProblemView`] is consistent as of the time `problem` was
    /// fetched, even if a newer revision has been created since then.
    ///
    /// The `problem` and `authz_problem` arguments must represent the same
    /// problem (i.e. because they were both returned by a call to
    /// `lookup::Problem::fetch_for`). If they do not, this method returns an
    /// internal error.
    pub async fn problem_fetch_current_revision(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        problem: Problem,
    ) -> LookupResult<ProblemView> {
        // Make sure the authz problem and the problem model refer to the same
        // problem ID. We don't *strictly* need to check this before hitting
        // the DB, since the returned revision would not match the problem, and
        // `ProblemView::try_from` will fail, but this saves us a database
        // query and lets us return a slightly more descriptive error message.
        if problem.id() != authz_problem.id() {
            return Err(Error::InternalError {
                internal_message: format!(
                    "attempted to fetch the current revision of problem {} \
                     using an `authz::Problem` for problem {}. this is a bug!",
                    problem.id(),
                    authz_problem.id(),
                ),
            });
        }

        opctx.authorize(authz::Action::Read, authz_problem).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        let revision = rev_dsl::problem_revision
            .filter(
                rev_dsl::problem_id.eq(authz_problem.id().into_untyped_uuid()),
            )
            .filter(rev_dsl::revision.eq(problem.current_revision))
            .select(ProblemRevision::as_select())
            .get_result_async(&*conn)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByResource(authz_problem),
                )
            })?;
        ProblemView::try_from((problem, revision))
    }

    /// List problems matching the provided set of `filters`, paginated by
    /// `time_created` and `ID`.
    pub async fn problem_list(
        &self,
        opctx: &OpContext,
        filter: &api::ProblemListParams,
        pagparams: &DataPageParams<'_, (DateTime<Utc>, Uuid)>,
    ) -> ListResultVec<ProblemView> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let problems = Self::problem_list_query(filter, pagparams)
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        problems
            .into_iter()
            .map(ProblemView::try_from)
            .collect::<Result<Vec<_>, _>>()
    }

    fn problem_list_query(
        filter: &api::ProblemListParams,
        pagparams: &DataPageParams<'_, (DateTime<Utc>, Uuid)>,
    ) -> impl RunnableQuery<(Problem, ProblemRevision)> + use<> {
        let mut query = paginated_multicolumn(
            problem_dsl::problem,
            (problem_dsl::time_created, problem_dsl::id),
            pagparams,
        )
        // Exclude problems for which the first revision has not yet been
        // inserted. This is not strictly necessary, since the `INNER JOIN` also
        // ensures we will not return any rows for problems which do not have a
        // revision, but it probably helps CRDB to avoid hitting the JOINed
        // index in that case?
        .filter(problem_dsl::current_revision.gt(0))
        .filter(problem_dsl::time_deleted.is_null())
        .inner_join(
            rev_dsl::problem_revision.on(rev_dsl::problem_id
                .eq(problem_dsl::id)
                .and(rev_dsl::revision.eq(problem_dsl::current_revision))),
        )
        .select((Problem::as_select(), ProblemRevision::as_select()));
        match filter.state {
            Some(api::ProblemState::Active) => {
                query = query.filter(rev_dsl::time_resolved.is_null())
            }
            Some(api::ProblemState::Resolved) => {
                query = query.filter(rev_dsl::time_resolved.is_not_null())
            }
            None => {}
        }
        query
    }

    /// Creates the metadata record for a new problem, returning the inserted
    /// record.
    ///
    /// The inserted problem is created *without* a current revision (i.e. at
    /// revision 0). Problems without a current revision are excluded from
    /// [`Self::problem_list`], and [`Self::problem_fetch_current_revision`]
    /// returns a not-found error for them, until a revision has been inserted
    /// with [`DataStore::problem_revision_insert`] and set as the current
    /// revision by [`DataStore::problem_set_current_revision`]. Until then,
    /// the problem will not be visible in the external API.
    ///
    /// Problems are created during FM rendezvous, based on requested problems
    /// in the sitrep being executed. Therefore, this insertion is a
    /// [`SitrepGuardedInsert`], which succeeds if and only if the
    /// `expected_generation` (the problem generation number of the sitrep
    /// being executed) is equal to that of the current sitrep in the database,
    /// and no `rendezvous_problem_created` marker already exists for this
    /// problem. This way, previously created problems are not re-created, even
    /// if they have since been hard-deleted.
    ///
    /// ## Atomicity and Idempotency
    ///
    /// Creating a problem, creating its first revision, and setting the first
    /// revision as the current one are all separate steps, so this process is
    /// not atomic. This is fine, because the creation of problems and
    /// revisions is performed by the `fm_rendezvous` background task, with
    /// revision numbers generated by the sitrep. Therefore, if one Nexus only
    /// partially creates a problem, other rendezvous tasks will continue
    /// ensuring all necessary records exist. The step of making the revision
    /// current is performed last, and the new revision does not become
    /// visible to the outside world until then.
    ///
    /// Because creating problems and revisions may be performed by multiple
    /// rendezvous tasks, creating a problem is idempotent: if this problem was
    /// already created, the existing record is left unchanged and this returns
    /// [`SitrepGuardedInsertOutcome::AlreadyCreated`]. A rendezvous task should
    /// treat that as permission to proceed to inserting revisions, bearing in
    /// mind that `AlreadyCreated` does *not* imply that the problem still
    /// exists: it may since have been deleted, in which case those operations
    /// fail with a not-found error.
    ///
    /// If the latest sitrep's `problem_generation` is not
    /// `expected_generation`, this returns
    /// [`SitrepGuardedInsertOutcome::StaleSitrep`].
    pub async fn problem_create(
        &self,
        opctx: &OpContext,
        identity: ProblemIdentity,
        expected_generation: SitrepProblemGeneration,
    ) -> CreateResult<SitrepGuardedInsertOutcome<Problem>> {
        opctx.authorize(authz::Action::CreateChild, &authz::FLEET).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        // Taking the guard's resource ID from the inserted record ensures that
        // the marker is written for the same ID as the problem itself.
        let id = ProblemUuid::from(identity.id);
        let insert = diesel::insert_into(problem_dsl::problem)
            .values(Problem {
                identity,
                time_deleted: None,
                current_revision: ProblemRevNum::ZERO.into(),
            })
            .on_conflict(problem_dsl::id)
            .do_nothing()
            .returning(Problem::as_returning());
        let guarded = SitrepGuardedInsert::<Problem, _>::new(
            id.into_untyped_uuid(),
            expected_generation,
            insert,
        );
        let outcome = guarded
            .execute_async(&conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if let SitrepGuardedInsertOutcome::Created(ref problem) = outcome {
            slog::debug!(
                &opctx.log,
                "created problem";
                "problem_id" => %id,
                "time_created" => ?problem.identity.time_created,
                "problem_generation" => %expected_generation,
            );
        }

        Ok(outcome)
    }

    /// Inserts a revision of a problem.
    ///
    /// Inserting a revision does not make it the problem's current revision.
    /// Use [`Self::problem_set_current_revision`] to update the problem record
    /// to point to that revision.
    ///
    /// Creating a revision and making it the current revision is therefore
    /// non-atomic. This is acceptable because creating revisions and marking
    /// them as the current revision is performed by the `fm_rendezvous`
    /// background task. Should one Nexus replica die while in the midst of
    /// performing rendezvous, another Nexus will finish creating the problem.
    /// Revisions which have not yet been made current are not visible in the
    /// external API until they are made current, and creating a revision is
    /// idempotent: if this problem already has a revision with the same
    /// number, the existing revision is left unchanged, and this returns
    /// `Ok(false)`. Otherwise, this returns `Ok(true)`.
    ///
    /// The revision is only inserted if its problem exists and has not been
    /// deleted.
    ///
    /// # Errors
    ///
    /// This function returns `ObjectNotFound` if the problem that the inserted
    /// revision is for does not exist or has been soft-deleted.
    pub async fn problem_revision_insert(
        &self,
        opctx: &OpContext,
        revision: ProblemRevision,
    ) -> CreateResult<bool> {
        let problem_id = ProblemUuid::from(revision.problem_id);
        let authz_problem = authz::Problem::new(
            authz::FLEET,
            problem_id,
            LookupType::by_id(problem_id),
        );
        opctx.authorize(authz::Action::Modify, &authz_problem).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        let inserted =
            Self::problem_revision_insert_query(&authz_problem, revision)
                .execute_async(&conn)
                .await?;
        Ok(inserted > 0)
    }

    /// Returns the query run by [`Self::problem_revision_insert`], which
    /// inserts `revision` if and only if its problem exists and has not been
    /// soft-deleted. See [`InsertProblemChild`] for details.
    ///
    /// The SQL generated by this query is output to
    /// `tests/output/problem_revision_insert.sql`.
    fn problem_revision_insert_query(
        authz_problem: &authz::Problem,
        revision: ProblemRevision,
    ) -> InsertProblemChild<impl QueryFragment<Pg> + Send + 'static> {
        // This is ensured by `problem_revision_insert`, which constructs the
        // authz itself, but let's make sure to panic in tests if someone breaks
        // that!
        debug_assert_eq!(
            authz_problem.id(),
            revision.problem_id.into(),
            "the inserted revision must be for `authz_problem`"
        );

        let insert = diesel::insert_into(rev_dsl::problem_revision)
            .values(revision)
            .on_conflict((rev_dsl::problem_id, rev_dsl::revision))
            .do_nothing()
            .returning(rev_dsl::problem_id);
        InsertProblemChild::new(authz_problem, insert)
    }

    /// Makes an existing revision the current revision of a problem.
    ///
    /// The problem's `time_modified` is set to the new revision's
    /// `time_created`, if the new revision is made current.
    ///
    /// A problem's current revision number only ever increases monotonically.
    /// If the `new_revision` is already the problem's current revision, or the
    /// current revision number is greater than `new_revision`, the record is
    /// not modified. This makes the operation idempotent, and prevents a Nexus
    /// performing rendezvous on an out-of-date sitrep from rolling a problem
    /// back to an earlier revision. The returned [`SetCurrentRevisionOutcome`]
    /// indicates whether or not the record was actually updated.
    ///
    /// # Errors
    ///
    /// - Returns a not-found error for `authz_problem` if the problem does not
    ///   exist or has been deleted.
    /// - Returns an internal error if the revision number is greater than the
    ///   current revision, but no revision of this problem with that number
    ///   actually exists in the database.
    pub async fn problem_set_current_revision(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        new_revision: ProblemRevNum,
    ) -> UpdateResult<SetCurrentRevisionOutcome> {
        opctx.authorize(authz::Action::Modify, authz_problem).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let problem_id = authz_problem.id();
        // If no problem with this ID exists at all, the query returns no rows,
        // which is reported as a not-found error.
        let (_, updated_id, problem) =
            Self::problem_set_current_revision_query(problem_id, new_revision)
                .get_result_async::<(Option<Uuid>, Option<Uuid>, Problem)>(
                    &*conn,
                )
                .await
                .map_err(|e| {
                    public_error_from_diesel(
                        e,
                        ErrorHandler::NotFoundByResource(authz_problem),
                    )
                })?;

        // Did we update the problem record?
        if updated_id.is_some() {
            return Ok(SetCurrentRevisionOutcome::Updated);
        }

        // ...I guess not. Okay, let's figure out why by inspecting the current
        // state of the problem record we found.
        if problem.time_deleted.is_some() {
            return Err(authz_problem.not_found());
        }

        // The problem record hasn't been deleted, so compare the current
        // revision number with the one we're trying to set to determine what's
        // going on here.
        let current_revision = problem.current_revision();
        match current_revision.cmp(&new_revision) {
            Ordering::Equal => Ok(SetCurrentRevisionOutcome::AlreadyCurrent),
            Ordering::Greater => {
                Ok(SetCurrentRevisionOutcome::Superseded { current_revision })
            }
            // The problem exists, is not deleted, and is at an earlier
            // revision, so the only condition that can have failed is the one
            // requiring the revision to exist.
            Ordering::Less => Err(Error::InternalError {
                internal_message: format!(
                    "problem {problem_id} revision {new_revision} does not \
                    exist (the current revision is {current_revision})",
                ),
            }),
        }
    }

    /// Returns the query run by [`Self::problem_set_current_revision`], which
    /// makes `new_revision` the current revision of a problem, and sets the
    /// problem's `time_modified` to the revision's `time_created`.
    ///
    /// The problem is only updated if it exists and is not deleted, a revision
    /// record for the new revision number exists, and the problem's current
    /// revision is earlier than `new_revision`.
    ///
    /// The problem's ID, the ID of the updated row (or `NULL` if the problem
    /// was not updated), and the problem's record as it was before the update,
    /// as returned by [`UpdateAndCheck::check_if_exists`]
    ///
    /// The SQL generated by this query is output to
    /// `tests/output/problem_set_current_revision.sql`.
    fn problem_set_current_revision_query(
        problem_id: ProblemUuid,
        new_revision: ProblemRevNum,
    ) -> impl RunnableQuery<(Option<Uuid>, Option<Uuid>, Problem)> {
        let revision_num = DbTypedGeneration::from(new_revision);
        let revision_row = rev_dsl::problem_revision
            .filter(rev_dsl::problem_id.eq(problem_id.into_untyped_uuid()))
            .filter(rev_dsl::revision.eq(revision_num));
        diesel::update(problem_dsl::problem)
            .filter(problem_dsl::id.eq(problem_id.into_untyped_uuid()))
            .filter(problem_dsl::time_deleted.is_null())
            .filter(problem_dsl::current_revision.lt(revision_num))
            .filter(diesel::dsl::exists(revision_row))
            .set((
                problem_dsl::current_revision.eq(revision_num),
                // The `EXISTS` filter above guarantees that this subquery
                // returns a row, so it is never `NULL`.
                problem_dsl::time_modified.eq(revision_row
                    .select(rev_dsl::time_created)
                    .single_value()
                    .assume_not_null()),
            ))
            .check_if_exists::<Problem>(problem_id.into_untyped_uuid())
    }

    /// Deletes a resolved problem.
    ///
    /// This soft-deletes the problem's record. All other rows associated with
    /// the deleted problem are left in place, but are considered soft-deleted
    /// as well (see the [module-level documentation](self#problem-lifecycle)
    /// for details).
    ///
    /// Only a problem whose *current revision* is `resolved` may be deleted. If
    /// a revision record that resolves the problem has been inserted but not
    /// yet made current, the problem cannot be deleted until that revision is
    /// current. This is necessary for two reasons:
    ///
    /// 1. The resolved state has not yet been made visible to external API
    ///    callers, so the problem is not yet considered resolved, and,
    /// 2. The creation of the revision record does *not* imply that *all*
    ///    records for that revision have been inserted, so rendezvous tasks may
    ///    still try to insert them.  Making the revision current, on the other
    ///    hand, means that all records for that revision have been written.
    ///    Since no new revisions will be created once a problem is resolved,
    ///    this means that the problem is safe to delete without having to worry
    ///    about rendezvous tasks trying to create more records for a problem
    ///    that no longer exists.
    ///
    /// # Errors
    ///
    /// - [`Error::ObjectNotFound`] if no problem with the requested ID exists,
    ///    or if the problem has already been deleted.
    /// - [`Error::InvalidRequest`] if the problem is not `resolved` as of its
    ///   current revision. Active problems cannot be deleted.
    /// - [`Error::InternalError`] in the event of an unexpected database error.
    pub async fn problem_soft_delete(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
    ) -> DeleteResult {
        opctx.authorize(authz::Action::Delete, authz_problem).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let problem_id = authz_problem.id();
        let id = problem_id.into_untyped_uuid();

        // Soft-delete the problem only if its current revision is resolved.
        //
        // This is written as `current_revision IN (<resolved revisions>)`,
        // rather than as an `EXISTS` subquery that refers to
        // `current_revision`, because Diesel can't type-check a subquery that
        // refers to a column of the outer query's table. Note that while the
        // SQL here could return any number of rows, in practice, this will only
        // ever return one revision, since once a problem has been resolved, no
        // subsequent revisions will be created.
        let resolved_revisions = rev_dsl::problem_revision
            .filter(rev_dsl::problem_id.eq(id))
            .filter(rev_dsl::time_resolved.is_not_null())
            .select(rev_dsl::revision);
        // If no problem with this ID exists at all, this returns a not-found
        // error.
        let result = diesel::update(problem_dsl::problem)
            .filter(problem_dsl::id.eq(id))
            .filter(problem_dsl::time_deleted.is_null())
            .filter(problem_dsl::current_revision.eq_any(resolved_revisions))
            .set(problem_dsl::time_deleted.eq(Utc::now()))
            .check_if_exists::<Problem>(id)
            .execute_and_check(&conn)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByResource(authz_problem),
                )
            })?;
        let problem = result.found;

        if result.status == UpdateStatus::Updated {
            // The problem was deleted successfully.
            slog::info!(
                &opctx.log,
                "deleted a resolved problem";
                "problem_id" => %problem_id,
                "revision" => %problem.current_revision(),
            );
            Ok(())
        } else {
            // If we didn't update any rows, either the problem was already
            // deleted, or it was not yet resolved. Check which is the case.
            if problem.time_deleted.is_some() {
                return Err(authz_problem.not_found());
            }

            // If the problem was not already deleted, the only condition that
            // can have failed is the one requiring the current revision to be
            // resolved.
            Err(Error::invalid_request(
                "an active problem cannot be deleted until it is \
                 resolved",
            ))
        }
    }

    /// Checks whether the `problem` records for the provided `problem_id`s
    /// exist (or have been deleted). This is used by FM analysis to determine
    /// which resolved problems must be copied forward into a new sitrep.
    ///
    /// The returned map will always contain an entry for each ID in
    /// `problem_ids`. Queries are performed using an `IN` clause over
    /// `problem_ids`, so callers should keep the list reasonably small. The
    /// value is a [`ProblemExistence`] enum that indicates whether the
    /// corresponding problem record has not yet been created, exists in the
    /// database, or was created previously but has since been deleted.
    ///
    /// Whether a non-existent problem record doesn't exist because it was
    /// created and then deleted, or because it has not yet been created, is
    /// determined based on the presence of its `rendezvous_problem_created`
    /// marker.
    pub async fn problem_existence_check(
        &self,
        opctx: &OpContext,
        problem_ids: impl IntoIterator<Item = ProblemUuid>,
    ) -> Result<BTreeMap<ProblemUuid, ProblemExistence>, Error> {
        use nexus_db_schema::schema::rendezvous_problem_created::dsl as marker_dsl;

        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;

        let ids = problem_ids
            .into_iter()
            .map(|id| id.into_untyped_uuid())
            .collect::<Vec<_>>();
        if ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let conn = self.pool_connection_authorized(opctx).await?;

        // These are two separate queries, and therefore do not observe the same
        // snapshot. This is fine, IF AND ONLY IF the creation markers are
        // *always* read before the problem records themselves.
        //
        // The creation markers are considered when there is no problem record
        // found for a given ID, in order to determine whether the problem
        // record is `NotCreated`, or has been created and was `Deleted`. The
        // marker rows in the database are created by `SitrepGuardedInsert`,
        // which writes both the problem record and the marker record
        // atomically. Therefore, if we observe a marker row but no problem row,
        // the problem was created prior to the second query, and has since been
        // deleted. If we read the creation markers only *after* reading problem
        // records, however, we could race with a rendezvous task that creates
        // both the marker and problem rows between the two queries, and
        // incorrectly report a problem that was just created as having been
        // `Deleted`.
        //
        // If neither a creation marker nor a problem record is found for a
        // particular problem ID, it is reported as `NotCreated`, so its request
        // is copied into the next sitrep. This is also the result if the marker
        // has been garbage-collected, which only happens once a sitrep at a
        // later problem generation than the creation marker's generation no
        // longer contains a request for that problem. Therefore, if the parent
        // sitrep we are preparing an analysis step from still requests the
        // problem, our parent is older than the current sitrep, and any new
        // sitrep being prepared will never be made current. Copying the request
        // forward into a sitrep that will never be committed is harmless.
        //
        // Hopefully this all makes sense!
        let found_creation_markers = marker_dsl::rendezvous_problem_created
            .filter(marker_dsl::problem_id.eq_any(ids.clone()))
            .select(marker_dsl::problem_id)
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?
            .into_iter()
            .collect::<HashSet<Uuid>>();
        // N.B. that this intentionally includes soft-deleted records, since we
        // can reliably detect their deletion even if their creation marker is
        // gone for some reason.
        let found_records = problem_dsl::problem
            .filter(problem_dsl::id.eq_any(ids.clone()))
            .select(Problem::as_select())
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        // Begin constructing the map of IDs to the existence of the
        // corresponding problem. First, for every problem record we found, we
        // know that problem either exists or has been soft-deleted...
        let mut existence: BTreeMap<_, _> = found_records
            .into_iter()
            .map(|problem| {
                let existence = if problem.time_deleted.is_some() {
                    ProblemExistence::Deleted
                } else {
                    let current_revision = problem.current_revision();
                    ProblemExistence::Exists { current_revision }
                };
                (problem.id(), existence)
            })
            .collect();
        // Next, consider the problem IDs that were *not* returned by querying
        // the problem table. These are the IDs of problems that have no record
        // in the database. If we *did* find a creation marker for that
        // problem's ID, we know it has been hard-deleted. Otherwise, the lack
        // of a marker indicates it has not yet been created.
        for id in ids {
            existence.entry(ProblemUuid::from_untyped_uuid(id)).or_insert_with(
                || {
                    if found_creation_markers.contains(&id) {
                        ProblemExistence::Deleted
                    } else {
                        ProblemExistence::NotCreated
                    }
                },
            );
        }
        Ok(existence)
    }

    /// Lists any problems that are considered to have caused the provided
    /// `problem` as of the provided revision.
    ///
    /// Causes are added to a problem at a particular revision of the problem,
    /// and are created along with other records for that revision, so they may
    /// appear after that revision is published. The causing problem is
    /// referenced as of a revision of *that* problem, but that revision may
    /// have existed prior to the system recording the link between that problem
    /// and this one. Such relationships only become visible in this list once
    /// both problems have reached the revisions that are referenced by the
    /// causal link. See the module level documentation for details.
    ///
    /// The state of any returned causes are determined as of the current
    /// revision of those problems. Causes which have been soft-deleted are
    /// still included in this list, and are always considered `resolved` (as
    /// they must be resolved before they can be deleted). Looking up any
    /// deleted causes by ID will nonetheless return a not-found error.
    ///
    /// If the provided `filter` specifies a state, only causes in that state
    /// are included.
    pub async fn problem_causes_list(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        problem: &Problem,
        filter: &api::ProblemListParams,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<api::RelatedProblem> {
        opctx.authorize(authz::Action::ListChildren, authz_problem).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let causes =
            Self::problem_causes_list_query(problem, filter, pagparams)
                .load_async(&*conn)
                .await
                .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?
                .into_iter()
                .map(|(c, time_deleted, time_resolved)| {
                    let ProblemCausality {
                        cause_id,
                        consequence_revision,
                        reason,
                        ..
                    } = c;
                    let state = if time_resolved.is_some() {
                        api::ProblemState::Resolved
                    } else {
                        api::ProblemState::Active
                    };
                    let revision_added =
                        ProblemRevNum::from(consequence_revision).as_u64();
                    api::RelatedProblem {
                        id: cause_id.into(),
                        reason,
                        revision_added,
                        state,
                        time_deleted,
                    }
                })
                .collect();
        Ok(causes)
    }

    /// Returns the query for [`DataStore::problem_causes_list`].
    fn problem_causes_list_query(
        problem: &Problem,
        filter: &api::ProblemListParams,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> impl RunnableQuery<RelatedProblemRow> + use<> {
        let consequence_id = problem.id().into_untyped_uuid();
        let consequence_current_revision = problem.current_revision;

        // Since we are listing causes
        let query = paginated(
            causality_dsl::problem_causality,
            causality_dsl::cause_id,
            pagparams,
        )
        .filter(causality_dsl::consequence_id.eq(consequence_id))
        // The link must have been added at or before the consequence's
        // current revision.
        .filter(
            causality_dsl::consequence_revision
                .le(consequence_current_revision),
        )
        // Causes with no `problem` record aren't listed, since the record may
        // not have been created yet.
        .inner_join(
            problem_dsl::problem
                .on(problem_dsl::id.eq(causality_dsl::cause_id)),
        )
        // The cause's state is determined by its current revision. Every cause
        // that passes the filter below has a non-zero current revision: a
        // live cause's is at least the link's `cause_revision`, which is never
        // zero, and a soft-deleted cause's resolves it. So, this record
        // exists.
        .inner_join(
            rev_dsl::problem_revision.on(rev_dsl::problem_id
                .eq(problem_dsl::id)
                .and(rev_dsl::revision.eq(problem_dsl::current_revision))),
        )
        // The cause's revision that the link refers to must have been
        // published, unless the cause has been soft-deleted, in which case
        // every revision of it is considered published.
        .filter(problem_dsl::time_deleted.is_not_null().or(
            causality_dsl::cause_revision.le(problem_dsl::current_revision),
        ))
        .select((
            ProblemCausality::as_select(),
            problem_dsl::time_deleted,
            rev_dsl::time_resolved,
        ));
        match filter.state {
            Some(api::ProblemState::Active) => {
                query.filter(rev_dsl::time_resolved.is_null())
            }
            Some(api::ProblemState::Resolved) => {
                query.filter(rev_dsl::time_resolved.is_not_null())
            }
            None => query,
        }
    }

    /// Lists any problems that are considered to be caused by the provided
    /// `problem` as of the provided revision.
    ///
    /// Note that other problems may become consequences of this one without
    /// creating new revisions of this problem, so this list is not guaranteed
    /// to always have the same contents at a particular revision. However, the
    /// relationship between this problem and its consequences will only become
    /// visible in this list once both problems have reached the revisions that
    /// are referenced by the causal link. See the module-level documentation
    /// for details.
    ///
    /// The state of any returned consequences of this problem are determined as
    /// of the current revision of those problems. Consequences which have been
    /// soft-deleted are still included in this list, and are always considered
    /// `resolved` (as they must be resolved before they can be deleted).
    /// Looking up any deleted causes by ID will nonetheless return a not-found
    /// error.
    ///
    /// If the provided `filter` specifies a state, only causes in that state
    /// are included.
    pub async fn problem_consequences_list(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        problem: &Problem,
        filter: &api::ProblemListParams,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<api::RelatedProblem> {
        opctx.authorize(authz::Action::ListChildren, authz_problem).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let consequences =
            Self::problem_consequences_list_query(problem, filter, pagparams)
                .load_async(&*conn)
                .await
                .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?
                .into_iter()
                .map(|(c, time_deleted, time_resolved)| {
                    let ProblemCausality {
                        consequence_id,
                        cause_revision,
                        reason,
                        ..
                    } = c;
                    let state = if time_resolved.is_some() {
                        api::ProblemState::Resolved
                    } else {
                        api::ProblemState::Active
                    };
                    let revision_added =
                        ProblemRevNum::from(cause_revision).as_u64();
                    api::RelatedProblem {
                        id: consequence_id.into(),
                        reason,
                        revision_added,
                        state,
                        time_deleted,
                    }
                })
                .collect();
        Ok(consequences)
    }

    /// Returns the query for [`Self::problem_consequences_list`].
    fn problem_consequences_list_query(
        problem: &Problem,
        filter: &api::ProblemListParams,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> impl RunnableQuery<RelatedProblemRow> + use<> {
        let cause_id = problem.id().into_untyped_uuid();
        let cause_current_revision = problem.current_revision;
        let query = paginated(
            causality_dsl::problem_causality,
            causality_dsl::consequence_id,
            pagparams,
        )
        .filter(causality_dsl::cause_id.eq(cause_id))
        // The cause's revision that the link refers to must have been
        // published.
        .filter(causality_dsl::cause_revision.le(cause_current_revision))
        // Consequences with no `problem` record aren't listed, since the record
        // may not have been created yet.
        .inner_join(
            problem_dsl::problem
                .on(problem_dsl::id.eq(causality_dsl::consequence_id)),
        )
        // The consequence must have published the revision that added the
        // link. Unlike the cause side of `problem_causes_list_query`, this
        // needs no exception for soft-deleted problems: a problem is only
        // deleted once its final revision is current, and every link the
        // consequence added was added at or before that revision.
        .filter(
            causality_dsl::consequence_revision
                .le(problem_dsl::current_revision),
        )
        // The consequence's state is determined by its current revision. Its
        // current revision is at least the link's `consequence_revision`,
        // which is never zero, so this record exists.
        .inner_join(
            rev_dsl::problem_revision.on(rev_dsl::problem_id
                .eq(problem_dsl::id)
                .and(rev_dsl::revision.eq(problem_dsl::current_revision))),
        )
        .select((
            ProblemCausality::as_select(),
            problem_dsl::time_deleted,
            rev_dsl::time_resolved,
        ));
        match filter.state {
            Some(api::ProblemState::Active) => {
                query.filter(rev_dsl::time_resolved.is_null())
            }
            Some(api::ProblemState::Resolved) => {
                query.filter(rev_dsl::time_resolved.is_not_null())
            }
            None => query,
        }
    }
}

/// A row returned by [`DataStore::problem_causes_list_query`] and
/// [`DataStore::problem_consequences_list_query`].
///
/// This is the causality record, followed by the related problem's
/// `time_deleted` and the `time_resolved` of its current revision.
type RelatedProblemRow =
    (ProblemCausality, Option<DateTime<Utc>>, Option<DateTime<Utc>>);

/// The outcome of [`DataStore::problem_set_current_revision`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetCurrentRevisionOutcome {
    /// The revision was made the problem's current revision.
    Updated,
    /// The revision was already the problem's current revision, so nothing
    /// was changed.
    AlreadyCurrent,
    /// The problem was already at a later revision, so nothing was changed.
    Superseded {
        /// The problem's current revision.
        current_revision: ProblemRevNum,
    },
}

/// Uncastable sentinel used by [`InsertProblemChild`] to fail the query if
/// the problem does not exist or has been soft-deleted.
const PROBLEM_NOT_FOUND: &str = "problem-not-found";

/// A combinator around an `INSERT` statement for creating rows own by a
/// problem. This combinator ensures that the insert statement creates row(s)
/// if, and only if, the problem exists and has not been soft-deleted.
///
/// This combinator should be used any time records which are logically of a
/// problem are inserted. See ["Problem Lifecycle"](self#problem-lifecycle) for
/// more details. This query will check that the problem still exists and create
/// the inserted rows in a single atomic operation. If the problem does not
/// exist or has been soft-deleted, the query returns an `ObjectNotFound` error.
#[must_use = "this query does nothing unless executed"]
pub(in crate::db::datastore) struct InsertProblemChild<I> {
    authz_problem: authz::Problem,
    problem_exists: Box<dyn QueryFragment<Pg> + Send>,
    insert: I,
}

impl<T, U, Op, Ret>
    InsertProblemChild<InsertStatement<T, U, Op, ReturningClause<Ret>>>
where
    T: QuerySource,
{
    /// Wraps the provided `INSERT` statement so that it only inserts rows if
    /// the provided `authz_problem` exists and has not been soft-deleted.
    ///
    /// ## Requirements
    ///
    /// - `insert` must have a `RETURNING` clause. This combinator `count(*)`s
    ///   the rows returned by the `INSERT` statement to determine whether new
    ///   rows were created.
    ///
    ///   If it does not have a `RETURNING` clause, the compiler reports a
    ///   confusingly terse type mismatch between `InsertStatement`s here. Add
    ///   a `.returning(...)` that returns any column of the inserted rows to
    ///   fix this. Sorry about `diesel`.
    ///
    /// - Every row created by the `INSERT` statement must be owned by
    ///   `authz_problem`. The generated CTE will only check if `authz_problem`
    ///   exists, so rows owned by any other problem will escape the guarantee
    ///   that the problem exists. This cannot be checked by this combinator, so
    ///   callers must ensure that they do not insert rows that are owned by
    ///   other problems.
    pub(in crate::db::datastore) fn new(
        authz_problem: &authz::Problem,
        insert: InsertStatement<T, U, Op, ReturningClause<Ret>>,
    ) -> Self {
        let problem_exists = TrueOrCastError::new(
            diesel::dsl::exists(
                problem_dsl::problem
                    .filter(
                        problem_dsl::id
                            .eq(authz_problem.id().into_untyped_uuid()),
                    )
                    .filter(problem_dsl::time_deleted.is_null())
                    .select(problem_dsl::id),
            ),
            PROBLEM_NOT_FOUND,
        );
        Self {
            authz_problem: authz_problem.clone(),
            problem_exists: Box::new(problem_exists),
            insert,
        }
    }
}

impl<I> InsertProblemChild<I>
where
    I: 'static,
    Self: Send
        + diesel::query_dsl::methods::LoadQuery<'static, DbConnection, i64>,
{
    /// Executes the insert, returning the number of rows inserted.
    ///
    /// # Errors
    ///
    /// Returns a not-found error if the problem does not exist or has been
    /// soft-deleted. In that case, nothing was inserted.
    pub(in crate::db::datastore) async fn execute_async(
        self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
    ) -> CreateResult<usize> {
        let authz_problem = self.authz_problem.clone();
        let inserted =
            self.get_result_async::<i64>(conn).await.map_err(|e| {
                if matches_sentinel(&e, &[PROBLEM_NOT_FOUND]).is_some() {
                    authz_problem.not_found()
                } else {
                    public_error_from_diesel(e, ErrorHandler::Server)
                }
            })?;
        Ok(usize::try_from(inserted).expect("`count(*)` is never negative"))
    }
}

impl<I> QueryId for InsertProblemChild<I> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<I> Query for InsertProblemChild<I> {
    type SqlType = sql_types::BigInt;
}

impl<I> diesel::RunQueryDsl<DbConnection> for InsertProblemChild<I> {}

impl<I> QueryFragment<Pg> for InsertProblemChild<I>
where
    I: QueryFragment<Pg>,
{
    fn walk_ast<'b>(&'b self, mut out: AstPass<'_, 'b, Pg>) -> QueryResult<()> {
        // Note that `MATERIALIZED` is required here to avoid CRDB optimizing
        // out the `SELECT`, since the inserted rows don't actually use anything
        // returned by the `SELECT`.
        out.push_sql("WITH problem_exists AS MATERIALIZED (SELECT ");
        self.problem_exists.walk_ast(out.reborrow())?;
        out.push_sql("), inserted AS (");
        self.insert.walk_ast(out.reborrow())?;
        out.push_sql(") SELECT count(*) FROM inserted");
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::problem::count_alert_attachments;
    use crate::db::pub_test_utils::problem::count_support_bundle_attachments;
    use crate::db::pub_test_utils::problem::create_alert;
    use crate::db::pub_test_utils::problem::create_published;
    use crate::db::pub_test_utils::problem::create_support_bundle;
    use crate::db::pub_test_utils::problem::create_with_revisions;
    use crate::db::pub_test_utils::problem::hard_delete;
    use crate::db::pub_test_utils::problem::insert_current_sitrep;
    use crate::db::pub_test_utils::problem::list_attached_alerts;
    use crate::db::pub_test_utils::problem::list_attached_support_bundles;
    use crate::db::pub_test_utils::problem::load_problem;
    use crate::db::pub_test_utils::problem::make_revision;
    use crate::db::pub_test_utils::problem::rev;
    use crate::db::raw_query_builder::expectorate_query_contents;
    use assert_matches::assert_matches;
    use dropshot::PaginationOrder;
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::fm::RendezvousProblemCreated;
    use nexus_db_schema::schema::rendezvous_problem_created::dsl as marker_dsl;
    use nexus_types::fm::problem::AlertLink;
    use nexus_types::fm::problem::ProblemCode;
    use nexus_types::fm::problem::ProblemState;
    use nexus_types::fm::problem::Resolution;
    use nexus_types::fm::problem::SupportBundleLink;
    use nexus_types::identity::Asset;
    use omicron_common::api::external::LookupType;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::SitrepUuid;
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;

    /// Returns the `created_at_generation` of the creation marker for the
    /// problem `id`, or `None` if there is no marker.
    async fn load_marker_generation(
        datastore: &DataStore,
        id: ProblemUuid,
    ) -> Option<SitrepProblemGeneration> {
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        marker_dsl::rendezvous_problem_created
            .filter(marker_dsl::problem_id.eq(id.into_untyped_uuid()))
            .select(RendezvousProblemCreated::as_select())
            .first_async::<RendezvousProblemCreated>(&*conn)
            .await
            .optional()
            .expect("loading the creation marker should succeed")
            .map(|marker| marker.created_at_generation())
    }

    /// Looks up a problem and fetches a view of it at its current revision,
    /// the same way the external API does.
    async fn fetch_current(
        opctx: &OpContext,
        datastore: &DataStore,
        id: ProblemUuid,
    ) -> LookupResult<ProblemView> {
        let (authz_problem, problem) =
            LookupPath::new(opctx, datastore).problem_id(id).fetch().await?;
        datastore
            .problem_fetch_current_revision(opctx, &authz_problem, problem)
            .await
    }

    /// Loads every revision of a problem, in revision order.
    ///
    /// This reads the `problem_revision` table directly, without checking the
    /// problem record, so it also loads the revisions of a deleted problem,
    /// which the datastore treats as deleted along with it.
    // TODO(eliza): this should eventually grow into a real API when we want to
    // start exposing the revision history for export...
    async fn load_revisions(
        datastore: &DataStore,
        authz_problem: &authz::Problem,
    ) -> Vec<ProblemRevision> {
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        rev_dsl::problem_revision
            .filter(
                rev_dsl::problem_id.eq(authz_problem.id().into_untyped_uuid()),
            )
            .order_by(rev_dsl::revision.asc())
            .select(ProblemRevision::as_select())
            .load_async(&*conn)
            .await
            .expect("loading revisions should succeed")
    }

    #[tokio::test]
    async fn expectorate_problem_revision_insert() {
        let id = "e2c7ba5e-2b1d-4c62-9d0b-6a2f8f4c1e01".parse().unwrap();
        let revision = make_revision(
            id,
            2,
            DateTime::UNIX_EPOCH,
            ProblemCode::UnhealthyZpool,
            ProblemState::Active,
        );
        let authz_problem =
            authz::Problem::new(authz::FLEET, id, LookupType::by_id(id));
        let query =
            DataStore::problem_revision_insert_query(&authz_problem, revision);
        expectorate_query_contents(
            &query,
            "tests/output/problem_revision_insert.sql",
        )
        .await;
    }

    #[tokio::test]
    async fn expectorate_problem_set_current_revision() {
        let id = "e2c7ba5e-2b1d-4c62-9d0b-6a2f8f4c1e01".parse().unwrap();
        let query = DataStore::problem_set_current_revision_query(id, rev(2));
        expectorate_query_contents(
            &query,
            "tests/output/problem_set_current_revision.sql",
        )
        .await;
    }

    /// Returns a live problem record at revision 2, for tests that need a
    /// fetched `Problem` but don't run queries against it.
    fn example_problem() -> Problem {
        let id: ProblemUuid =
            "e2c7ba5e-2b1d-4c62-9d0b-6a2f8f4c1e01".parse().unwrap();
        Problem {
            identity: ProblemIdentity {
                id: id.into(),
                time_created: DateTime::UNIX_EPOCH,
                time_modified: DateTime::UNIX_EPOCH,
            },
            time_deleted: None,
            current_revision: rev(2).into(),
        }
    }

    fn first_page() -> DataPageParams<'static, Uuid> {
        DataPageParams {
            marker: None,
            direction: PaginationOrder::Ascending,
            limit: NonZeroU32::new(100).unwrap(),
        }
    }

    /// Checks the SQL for listing causes with the given `state` filter
    /// against the contents of `path`.
    async fn expectorate_causes_list(
        state: Option<api::ProblemState>,
        path: &str,
    ) {
        let query = DataStore::problem_causes_list_query(
            &example_problem(),
            &api::ProblemListParams { state },
            &first_page(),
        );
        expectorate_query_contents(&query, path).await;
    }

    #[tokio::test]
    async fn expectorate_problem_causes_list() {
        expectorate_causes_list(None, "tests/output/problem_causes_list.sql")
            .await;
    }

    #[tokio::test]
    async fn expectorate_problem_causes_list_active() {
        expectorate_causes_list(
            Some(api::ProblemState::Active),
            "tests/output/problem_causes_list_active.sql",
        )
        .await;
    }

    #[tokio::test]
    async fn expectorate_problem_causes_list_resolved() {
        expectorate_causes_list(
            Some(api::ProblemState::Resolved),
            "tests/output/problem_causes_list_resolved.sql",
        )
        .await;
    }

    /// Asserts that `EXPLAIN`ing `query` finds no full table scans.
    async fn assert_no_full_scan(
        test_name: &str,
        query: impl RunnableQuery<RelatedProblemRow> + Send + 'static,
    ) {
        use crate::db::explain::ExplainableAsync;

        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_pool(&logctx.log).await;
        let conn = db.pool().claim().await.unwrap();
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

    /// Explains the query for listing causes with the given `state` filter.
    async fn explain_causes_list(
        test_name: &str,
        state: Option<api::ProblemState>,
    ) {
        let query = DataStore::problem_causes_list_query(
            &example_problem(),
            &api::ProblemListParams { state },
            &first_page(),
        );
        assert_no_full_scan(test_name, query).await;
    }

    #[tokio::test]
    async fn explain_problem_causes_list() {
        explain_causes_list("explain_problem_causes_list", None).await;
    }

    #[tokio::test]
    async fn explain_problem_causes_list_active() {
        explain_causes_list(
            "explain_problem_causes_list_active",
            Some(api::ProblemState::Active),
        )
        .await;
    }

    #[tokio::test]
    async fn explain_problem_causes_list_resolved() {
        explain_causes_list(
            "explain_problem_causes_list_resolved",
            Some(api::ProblemState::Resolved),
        )
        .await;
    }

    /// Inserts a `problem_causality` record directly, since nothing in the
    /// datastore creates them yet.
    async fn insert_causality(
        datastore: &DataStore,
        cause_id: ProblemUuid,
        cause_revision: u32,
        consequence_id: ProblemUuid,
        consequence_revision: u32,
    ) {
        use nexus_db_schema::schema::problem_causality::dsl;
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        diesel::insert_into(dsl::problem_causality)
            .values(ProblemCausality {
                cause_id: cause_id.into(),
                cause_revision: rev(cause_revision).into(),
                consequence_id: consequence_id.into(),
                consequence_revision: rev(consequence_revision).into(),
                reason: format!("{cause_id} caused {consequence_id}"),
            })
            .execute_async(&*conn)
            .await
            .expect("inserting a causality record should succeed");
    }

    #[tokio::test]
    async fn test_problem_causes_list() {
        run_problem_causes_list_test("test_problem_causes_list", None).await;
    }

    #[tokio::test]
    async fn test_problem_causes_list_active() {
        run_problem_causes_list_test(
            "test_problem_causes_list_active",
            Some(api::ProblemState::Active),
        )
        .await;
    }

    #[tokio::test]
    async fn test_problem_causes_list_resolved() {
        run_problem_causes_list_test(
            "test_problem_causes_list_resolved",
            Some(api::ProblemState::Resolved),
        )
        .await;
    }

    /// Listing a problem's causes returns only the causes where both the cause
    /// and consequence revisions have been published. Soft-deleted causes are
    /// still listed as resolved, but causes with no `problem` record (not yet
    /// created, or hard-deleted) are not. If `state` is `Some`, this test
    /// asserts that only the problems in the requested state are listed.
    async fn run_problem_causes_list_test(
        test_name: &str,
        state: Option<api::ProblemState>,
    ) {
        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let now = omicron_common::now_db_precision();
        let resolution = Resolution {
            time_resolved: now,
            message: "the zpool is healthy again".to_string(),
        };

        // The consequence is at revision 2.
        let (authz_consequence, _) =
            create_with_revisions(opctx, datastore, 2).await;
        datastore
            .problem_set_current_revision(opctx, &authz_consequence, rev(2))
            .await
            .expect("making a revision current should succeed");
        let consequence_id = authz_consequence.id();
        let mut expected = Vec::new();

        // Listed: an active cause, linked at the consequence's revision 1.
        let active =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, active, 1, consequence_id, 1).await;
        expected.push(ExpectedRelatedProblem {
            id: active,
            rev: 1,
            state: api::ProblemState::Active,
            deleted: false,
        });
        // Listed: a resolved cause, linked at the consequence's revision 2.
        let resolved =
            create_published(opctx, datastore, now, resolution.clone())
                .await
                .id();
        insert_causality(datastore, resolved, 1, consequence_id, 2).await;
        expected.push(ExpectedRelatedProblem {
            id: resolved,
            rev: 2,
            state: api::ProblemState::Resolved,
            deleted: false,
        });
        // Listed: a soft-deleted cause.
        let soft_deleted =
            create_published(opctx, datastore, now, resolution.clone()).await;
        insert_causality(datastore, soft_deleted.id(), 1, consequence_id, 1)
            .await;
        datastore
            .problem_soft_delete(opctx, &soft_deleted)
            .await
            .expect("deleting a resolved problem should succeed");
        expected.push(ExpectedRelatedProblem {
            id: soft_deleted.id(),
            rev: 1,
            state: api::ProblemState::Resolved,
            deleted: true,
        });
        // Not listed: a hard-deleted cause.
        let hard_deleted =
            create_published(opctx, datastore, now, resolution.clone()).await;
        insert_causality(datastore, hard_deleted.id(), 1, consequence_id, 1)
            .await;
        hard_delete(datastore, &hard_deleted).await;
        // Not listed: the link was added at a revision of the consequence
        // that hasn't been published.
        let consequence_unpublished =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(
            datastore,
            consequence_unpublished,
            1,
            consequence_id,
            3,
        )
        .await;
        // Not listed: the link was added at a revision of the cause that
        // hasn't been published.
        let cause_unpublished =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, cause_unpublished, 2, consequence_id, 1)
            .await;
        // Not listed: a cause that hasn't been created yet.
        insert_causality(
            datastore,
            ProblemUuid::new_v4(),
            1,
            consequence_id,
            1,
        )
        .await;
        // Not listed: a cause of some other problem.
        let other_consequence =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, active, 1, other_consequence, 1).await;

        // Causes are listed in ID order.
        expected.sort_by_key(|e| e.id.into_untyped_uuid());
        if let Some(state) = &state {
            expected.retain(|e| &e.state == state);
        }

        let consequence = load_problem(datastore, consequence_id).await;
        let causes = datastore
            .problem_causes_list(
                opctx,
                &authz_consequence,
                &consequence,
                &api::ProblemListParams { state },
                &first_page(),
            )
            .await
            .expect("listing causes should succeed");
        assert_eq!(expected, causes);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Checks the SQL for listing consequences with the given `state` filter
    /// against the contents of `path`.
    async fn expectorate_consequences_list(
        state: Option<api::ProblemState>,
        path: &str,
    ) {
        let query = DataStore::problem_consequences_list_query(
            &example_problem(),
            &api::ProblemListParams { state },
            &first_page(),
        );
        expectorate_query_contents(&query, path).await;
    }

    #[tokio::test]
    async fn expectorate_problem_consequences_list() {
        expectorate_consequences_list(
            None,
            "tests/output/problem_consequences_list.sql",
        )
        .await;
    }

    #[tokio::test]
    async fn expectorate_problem_consequences_list_active() {
        expectorate_consequences_list(
            Some(api::ProblemState::Active),
            "tests/output/problem_consequences_list_active.sql",
        )
        .await;
    }

    #[tokio::test]
    async fn expectorate_problem_consequences_list_resolved() {
        expectorate_consequences_list(
            Some(api::ProblemState::Resolved),
            "tests/output/problem_consequences_list_resolved.sql",
        )
        .await;
    }

    /// Explains the query for listing consequences with the given `state`
    /// filter.
    async fn explain_consequences_list(
        test_name: &str,
        state: Option<api::ProblemState>,
    ) {
        let query = DataStore::problem_consequences_list_query(
            &example_problem(),
            &api::ProblemListParams { state },
            &first_page(),
        );
        assert_no_full_scan(test_name, query).await;
    }

    #[tokio::test]
    async fn explain_problem_consequences_list() {
        explain_consequences_list("explain_problem_consequences_list", None)
            .await;
    }

    #[tokio::test]
    async fn explain_problem_consequences_list_active() {
        explain_consequences_list(
            "explain_problem_consequences_list_active",
            Some(api::ProblemState::Active),
        )
        .await;
    }

    #[tokio::test]
    async fn explain_problem_consequences_list_resolved() {
        explain_consequences_list(
            "explain_problem_consequences_list_resolved",
            Some(api::ProblemState::Resolved),
        )
        .await;
    }

    #[tokio::test]
    async fn test_problem_consequences_list() {
        run_problem_consequences_list_test(
            "test_problem_consequences_list",
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn test_problem_consequences_list_active() {
        run_problem_consequences_list_test(
            "test_problem_consequences_list_active",
            Some(api::ProblemState::Active),
        )
        .await;
    }

    #[tokio::test]
    async fn test_problem_consequences_list_resolved() {
        run_problem_consequences_list_test(
            "test_problem_consequences_list_resolved",
            Some(api::ProblemState::Resolved),
        )
        .await;
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ExpectedRelatedProblem {
        id: ProblemUuid,
        rev: u64,
        state: api::ProblemState,
        deleted: bool,
    }

    /// Compares the fields of a listed problem that the related problem tests
    /// care about. The `reason` isn't compared, and `time_deleted` is only
    /// compared by whether it is set.
    impl PartialEq<api::RelatedProblem> for ExpectedRelatedProblem {
        fn eq(&self, listed: &api::RelatedProblem) -> bool {
            let Self { id, rev, state, deleted } = self;
            *id == listed.id
                && *rev == listed.revision_added
                && *state == listed.state
                && *deleted == listed.time_deleted.is_some()
        }
    }

    /// Listing a problem's consequences returns only the consequences where
    /// both the cause and consequence revisions have been published.
    /// Soft-deleted consequences are still listed, and are in the resolved
    /// state, while consequences with no `problem` record (not yet created, or
    /// hard-deleted) are not. If `state` is `Some`, this test asserts that only
    /// the problems in the requested state are listed.
    async fn run_problem_consequences_list_test(
        test_name: &str,
        state: Option<api::ProblemState>,
    ) {
        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let now = omicron_common::now_db_precision();
        let resolution = Resolution {
            time_resolved: now,
            message: "the zpool is healthy again".to_string(),
        };

        // The cause is at revision 2.
        let (authz_cause, _) = create_with_revisions(opctx, datastore, 2).await;
        datastore
            .problem_set_current_revision(opctx, &authz_cause, rev(2))
            .await
            .expect("making a revision current should succeed");
        let cause_id = authz_cause.id();
        let mut expected = Vec::new();

        // Listed: an active consequence, linked to the cause's revision 1.
        let active =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, cause_id, 1, active, 1).await;
        expected.push(ExpectedRelatedProblem {
            id: active,
            rev: 1,
            state: api::ProblemState::Active,
            deleted: false,
        });
        // Listed: a resolved consequence, linked to the cause's revision 2.
        let resolved =
            create_published(opctx, datastore, now, resolution.clone())
                .await
                .id();
        insert_causality(datastore, cause_id, 2, resolved, 1).await;
        expected.push(ExpectedRelatedProblem {
            id: resolved,
            rev: 2,
            state: api::ProblemState::Resolved,
            deleted: false,
        });
        // Listed: a soft-deleted consequence.
        let soft_deleted =
            create_published(opctx, datastore, now, resolution.clone()).await;
        insert_causality(datastore, cause_id, 1, soft_deleted.id(), 1).await;
        datastore
            .problem_soft_delete(opctx, &soft_deleted)
            .await
            .expect("deleting a resolved problem should succeed");
        expected.push(ExpectedRelatedProblem {
            id: soft_deleted.id(),
            rev: 1,
            state: api::ProblemState::Resolved,
            deleted: true,
        });
        // Not listed: a hard-deleted consequence.
        let hard_deleted =
            create_published(opctx, datastore, now, resolution.clone()).await;
        insert_causality(datastore, cause_id, 1, hard_deleted.id(), 1).await;
        hard_delete(datastore, &hard_deleted).await;
        // Not listed: a consequence that hasn't been created.
        insert_causality(datastore, cause_id, 1, ProblemUuid::new_v4(), 1)
            .await;
        // Not listed: the link refers to a revision of the cause that hasn't
        // been published.
        let cause_unpublished =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, cause_id, 3, cause_unpublished, 1).await;
        // Not listed: the link was added at a revision of the consequence
        // that hasn't been published.
        let consequence_unpublished =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, cause_id, 1, consequence_unpublished, 2)
            .await;
        // Not listed: a consequence of some other problem.
        let other_cause =
            create_published(opctx, datastore, now, ProblemState::Active)
                .await
                .id();
        insert_causality(datastore, other_cause, 1, active, 1).await;

        // Consequences are listed in ID order.
        expected.sort_by_key(|e| e.id.into_untyped_uuid());
        if let Some(state) = &state {
            expected.retain(|e| &e.state == state);
        }

        let cause = load_problem(datastore, cause_id).await;
        let consequences = datastore
            .problem_consequences_list(
                opctx,
                &authz_cause,
                &cause,
                &api::ProblemListParams { state },
                &first_page(),
            )
            .await
            .expect("listing consequences should succeed");
        assert_eq!(expected, consequences);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Creating a problem is idempotent, and a problem with no current
    /// revision does not appear in the problem list and cannot be fetched.
    #[tokio::test]
    async fn test_problem_create() {
        let logctx = dev::test_setup_log("test_problem_create");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let id = ProblemUuid::new_v4();
        let identity = ProblemIdentity::new(id);
        let outcome = datastore
            .problem_create(
                opctx,
                identity.clone(),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a problem should succeed");
        let SitrepGuardedInsertOutcome::Created(created) = outcome else {
            panic!("expected the problem to be created, got {outcome:?}");
        };
        assert_eq!(created.identity, identity);
        assert_eq!(created.current_revision(), ProblemRevNum::ZERO);
        assert_eq!(
            load_marker_generation(datastore, id).await,
            Some(SitrepProblemGeneration::new()),
            "creating a problem should write a creation marker at the \
             expected generation"
        );

        let outcome = datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(id),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a problem again should not fail");
        assert_matches!(outcome, SitrepGuardedInsertOutcome::AlreadyCreated);

        let (authz_problem, problem) = LookupPath::new(opctx, datastore)
            .problem_id(id)
            .fetch()
            .await
            .unwrap();
        assert_eq!(
            problem.identity, identity,
            "creating a problem a second time should not overwrite the \
             existing record's `time_created`"
        );
        assert_eq!(problem.current_revision(), ProblemRevNum::ZERO);

        let err = datastore
            .problem_fetch_current_revision(opctx, &authz_problem, problem)
            .await
            .expect_err("a problem at revision zero should not be fetchable");
        assert_matches!(err, Error::ObjectNotFound { .. });

        let pagparams = DataPageParams {
            marker: None,
            direction: PaginationOrder::Ascending,
            limit: NonZeroU32::new(100).unwrap(),
        };
        let listed = datastore
            .problem_list(
                opctx,
                &api::ProblemListParams { state: None },
                &pagparams,
            )
            .await
            .expect("listing problems should succeed");
        assert!(listed.is_empty(), "listed: {listed:#?}");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// A rendezvous task executing a sitrep whose `problem_generation` is
    /// behind the current sitrep's cannot create a problem.
    #[tokio::test]
    async fn test_problem_create_stale_sitrep() {
        let logctx = dev::test_setup_log("test_problem_create_stale_sitrep");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let current_generation = SitrepProblemGeneration::new().next();
        insert_current_sitrep(opctx, datastore, current_generation).await;

        let id = ProblemUuid::new_v4();
        let outcome = datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(id),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a problem from a stale sitrep should not fail");
        assert_matches!(outcome, SitrepGuardedInsertOutcome::StaleSitrep);

        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let problems: i64 = problem_dsl::problem
            .filter(problem_dsl::id.eq(id.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .unwrap();
        assert_eq!(problems, 0, "a stale sitrep should not create a problem");
        assert_eq!(
            load_marker_generation(datastore, id).await,
            None,
            "a stale sitrep should not write a creation marker"
        );

        // At the current generation, the same problem can be created.
        let outcome = datastore
            .problem_create(opctx, ProblemIdentity::new(id), current_generation)
            .await
            .expect("creating a problem at the current generation");
        assert_matches!(outcome, SitrepGuardedInsertOutcome::Created(_));
        assert_eq!(
            load_marker_generation(datastore, id).await,
            Some(current_generation),
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Once a problem has been created and then deleted, it is not re-created
    /// by a sitrep that still requests it.
    #[tokio::test]
    async fn test_problem_create_does_not_resurrect() {
        let logctx =
            dev::test_setup_log("test_problem_create_does_not_resurrect");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let id = ProblemUuid::new_v4();
        let outcome = datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(id),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a problem should succeed");
        assert_matches!(outcome, SitrepGuardedInsertOutcome::Created(_));

        // Hard-delete the record, so that only the creation marker remains to
        // prevent the problem from being re-created.
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        diesel::delete(problem_dsl::problem)
            .filter(problem_dsl::id.eq(id.into_untyped_uuid()))
            .execute_async(&*conn)
            .await
            .expect("deleting the problem should succeed");

        let outcome = datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(id),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a deleted problem should not fail");
        assert_matches!(
            outcome,
            SitrepGuardedInsertOutcome::AlreadyCreated,
            "a deleted problem should not be re-created"
        );

        let problems: i64 = problem_dsl::problem
            .filter(problem_dsl::id.eq(id.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .unwrap();
        assert_eq!(problems, 0, "the deleted problem should not be re-created");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that making a new revision current updates the problem record,
    /// and that doing it a second time is idempotent.
    #[tokio::test]
    async fn test_problem_set_current_revision() {
        let logctx = dev::test_setup_log("test_problem_set_current_revision");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let (authz_problem, revisions) =
            create_with_revisions(opctx, datastore, 2).await;

        for revision in &revisions {
            let number = ProblemRevNum::from(revision.revision);
            let outcome = datastore
                .problem_set_current_revision(opctx, &authz_problem, number)
                .await
                .expect("making a revision current should succeed");
            assert_eq!(outcome, SetCurrentRevisionOutcome::Updated);

            let fetched = fetch_current(opctx, datastore, authz_problem.id())
                .await
                .expect("fetching the problem should succeed");
            assert_eq!(fetched.revision, number);
            assert_eq!(fetched.summary, revision.summary);
            assert_eq!(fetched.identity.time_modified, revision.time_created);

            let outcome = datastore
                .problem_set_current_revision(opctx, &authz_problem, number)
                .await
                .expect(
                    "making a revision current again should succeed \
                     idempotently",
                );
            assert_eq!(outcome, SetCurrentRevisionOutcome::AlreadyCurrent);
            let problem = load_problem(datastore, authz_problem.id()).await;
            assert_eq!(problem.current_revision(), number);
            assert_eq!(
                problem.identity.time_modified, revision.time_created,
                "a subsequent call to set current revision should not change \
                time_modified"
            );
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that trying to make an earlier revision current does not change
    /// the problem's current revision or time_modified.
    #[tokio::test]
    async fn test_problem_current_revision_monotonicity() {
        let logctx =
            dev::test_setup_log("test_problem_current_revision_monotonicity");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let (authz_problem, revisions) =
            create_with_revisions(opctx, datastore, 2).await;

        let outcome = datastore
            .problem_set_current_revision(opctx, &authz_problem, rev(2))
            .await
            .expect("making revision 2 current should succeed");
        assert_eq!(outcome, SetCurrentRevisionOutcome::Updated);

        let outcome = datastore
            .problem_set_current_revision(opctx, &authz_problem, rev(1))
            .await
            .expect("making an earlier revision current should succeed");
        assert_eq!(
            outcome,
            SetCurrentRevisionOutcome::Superseded { current_revision: rev(2) }
        );

        let problem = load_problem(datastore, authz_problem.id()).await;
        assert_eq!(problem.current_revision().as_u64(), 2);
        assert_eq!(problem.identity.time_modified, revisions[1].time_created);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// A revision that has not been inserted cannot be made current.
    #[tokio::test]
    async fn test_problem_set_current_revision_requires_revision() {
        let logctx = dev::test_setup_log(
            "test_problem_set_current_revision_requires_revision",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let (authz_problem, _) =
            create_with_revisions(opctx, datastore, 1).await;
        let err = datastore
            .problem_set_current_revision(opctx, &authz_problem, rev(2))
            .await
            .expect_err("making a missing revision current should fail");
        assert_matches!(err, Error::InternalError { .. });

        let problem = load_problem(datastore, authz_problem.id()).await;
        assert_eq!(problem.current_revision(), ProblemRevNum::ZERO);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Making a revision current fails if the problem does not exist or has
    /// been deleted.
    #[tokio::test]
    async fn test_problem_set_current_revision_deleted_or_missing() {
        let logctx = dev::test_setup_log(
            "test_problem_set_current_revision_deleted_or_missing",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let authz_problem = {
            // Cheat a little bit here: `LookupPath` would return `NotFound` for
            // a problem that doesn't actually exist, so (in order to simulate a
            // situation where the problem has been hard-deleted) we shall
            // construct one by hand.
            let id = ProblemUuid::new_v4();
            authz::Problem::new(authz::FLEET, id, LookupType::by_id(id))
        };
        let err = datastore
            .problem_set_current_revision(opctx, &authz_problem, rev(1))
            .await
            .expect_err("updating a nonexistent problem should fail");
        assert_matches!(err, Error::ObjectNotFound { .. });

        let now = omicron_common::now_db_precision();
        let authz_problem = create_published(
            opctx,
            datastore,
            now,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        )
        .await;
        datastore
            .problem_soft_delete(opctx, &authz_problem)
            .await
            .expect("deleting a resolved problem should succeed");
        // Even though revision 1 is already current, the problem is reported
        // as not found, rather than as already current.
        let err = datastore
            .problem_set_current_revision(opctx, &authz_problem, rev(1))
            .await
            .expect_err("updating a deleted problem should fail");
        assert_matches!(err, Error::ObjectNotFound { .. });
        assert_eq!(
            load_problem(datastore, authz_problem.id())
                .await
                .current_revision(),
            rev(1),
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Inserting a revision that already exists leaves the existing revision
    /// unchanged.
    #[tokio::test]
    async fn test_problem_revision_insert_is_idempotent() {
        let logctx =
            dev::test_setup_log("test_problem_revision_insert_is_idempotent");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let (authz_problem, revisions) =
            create_with_revisions(opctx, datastore, 1).await;

        let mut different = revisions[0].clone();
        different.summary = "a different revision 1".to_string();
        let inserted = datastore
            .problem_revision_insert(opctx, different)
            .await
            .expect("inserting an existing revision should succeed");
        assert!(!inserted);
        assert_eq!(load_revisions(datastore, &authz_problem).await, revisions);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// A revision cannot be inserted for a problem that was never created,
    /// has been soft-deleted, or has been hard-deleted.
    #[tokio::test]
    async fn test_problem_revision_insert_deleted_or_missing() {
        let logctx = dev::test_setup_log(
            "test_problem_revision_insert_deleted_or_missing",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let now = omicron_common::now_db_precision();

        // A problem that was never created.
        let missing = ProblemUuid::new_v4();
        let err = datastore
            .problem_revision_insert(
                opctx,
                make_revision(
                    missing,
                    1,
                    now,
                    ProblemCode::UnhealthyZpool,
                    ProblemState::Active,
                ),
            )
            .await
            .expect_err(
                "inserting a revision of a nonexistent problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        let revisions: i64 = rev_dsl::problem_revision
            .filter(rev_dsl::problem_id.eq(missing.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .unwrap();
        assert_eq!(
            revisions, 0,
            "no revision of a non-existent problem may be created"
        );

        // A deleted problem. The existing revision is left alone, but no new
        // revision may be inserted.
        let deleted = create_published(
            opctx,
            datastore,
            now,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        )
        .await;
        let revisions = load_revisions(datastore, &deleted).await;
        datastore
            .problem_soft_delete(opctx, &deleted)
            .await
            .expect("deleting a resolved problem should succeed");
        let err = datastore
            .problem_revision_insert(
                opctx,
                make_revision(
                    deleted.id(),
                    2,
                    now,
                    ProblemCode::UnhealthyZpool,
                    ProblemState::Active,
                ),
            )
            .await
            .expect_err(
                "inserting a revision of a deleted problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        // Re-inserting a revision that already exists is also reported as
        // not-found, rather than as an idempotent success, since the problem
        // is gone.
        let err = datastore
            .problem_revision_insert(opctx, revisions[0].clone())
            .await
            .expect_err(
                "re-inserting a revision of a deleted problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        assert_eq!(load_revisions(datastore, &deleted).await, revisions);

        // A hard-deleted problem.
        let (hard_deleted, _) =
            create_with_revisions(opctx, datastore, 0).await;
        hard_delete(datastore, &hard_deleted).await;
        let err = datastore
            .problem_revision_insert(
                opctx,
                make_revision(
                    hard_deleted.id(),
                    1,
                    now,
                    ProblemCode::UnhealthyZpool,
                    ProblemState::Active,
                ),
            )
            .await
            .expect_err(
                "inserting a revision of a hard-deleted problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        assert_eq!(load_revisions(datastore, &hard_deleted).await, Vec::new());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// When several revisions are made current concurrently, the problem ends
    /// up at the latest of them.
    #[tokio::test]
    async fn test_problem_concurrent_set_current_revision() {
        const REVISIONS: u32 = 8;

        let logctx =
            dev::test_setup_log("test_problem_concurrent_set_current_revision");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        let (authz_problem, revisions) =
            create_with_revisions(opctx, datastore, REVISIONS).await;
        let results =
            futures::future::join_all((1..=REVISIONS).map(|revision| {
                datastore.problem_set_current_revision(
                    opctx,
                    &authz_problem,
                    rev(revision),
                )
            }))
            .await;
        for result in results {
            result.expect("making a revision current should succeed");
        }

        let problem = load_problem(datastore, authz_problem.id()).await;
        assert_eq!(
            problem.current_revision(),
            ProblemRevNum::from_u32(REVISIONS)
        );
        assert_eq!(
            problem.identity.time_modified,
            revisions.last().unwrap().time_created,
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Soft-deleting a resolved problem leaves the problem record, and all
    /// records owned by the problem in the database, but the datastore's
    /// public API treats them as deleted. Rendezvous can no longer create
    /// records for the problem, or re-create it.
    #[tokio::test]
    async fn test_problem_delete_resolved_problem() {
        let logctx =
            dev::test_setup_log("test_problem_delete_resolved_problem");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let now = omicron_common::now_db_precision();

        let authz_problem = create_published(
            opctx,
            datastore,
            now,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        )
        .await;
        let id = authz_problem.id();
        let alert_id = create_alert(opctx, datastore).await;
        let attached = datastore
            .problem_attach_alerts(
                opctx,
                &authz_problem,
                &[AlertLink {
                    alert_id,
                    revision: rev(1),
                    linked_sitrep_id: SitrepUuid::new_v4(),
                    comment: "test alert link".to_string(),
                }],
            )
            .await
            .expect("attaching an alert should succeed");
        assert_eq!(attached, 1);
        let support_bundle_id = create_support_bundle(datastore).await;
        let attached = datastore
            .problem_attach_support_bundles(
                opctx,
                &authz_problem,
                &[SupportBundleLink {
                    support_bundle_id,
                    revision: rev(1),
                    linked_sitrep_id: SitrepUuid::new_v4(),
                    comment: "test support bundle link".to_string(),
                }],
            )
            .await
            .expect("attaching a support bundle should succeed");
        assert_eq!(attached, 1);
        let revisions = load_revisions(datastore, &authz_problem).await;

        // Before the problem is deleted, everything is visible.
        assert!(fetch_current(opctx, datastore, id).await.is_ok());
        assert_eq!(
            list_attached_alerts(opctx, datastore, &authz_problem).await,
            BTreeSet::from([alert_id]),
        );
        assert_eq!(
            list_attached_support_bundles(opctx, datastore, &authz_problem)
                .await,
            BTreeSet::from([support_bundle_id]),
        );

        datastore
            .problem_soft_delete(opctx, &authz_problem)
            .await
            .expect("deleting a resolved problem should succeed");
        assert!(load_problem(datastore, id).await.time_deleted.is_some());

        // The records owned by the problem, and its creation marker, are left in
        // the database...
        assert_eq!(load_revisions(datastore, &authz_problem).await, revisions);
        assert_eq!(count_alert_attachments(datastore, id).await, 1);
        assert_eq!(count_support_bundle_attachments(datastore, id).await, 1);
        assert_eq!(
            load_marker_generation(datastore, id).await,
            Some(SitrepProblemGeneration::new()),
        );

        // ...but none of them are visible through the datastore's public API.
        assert_matches!(
            fetch_current(opctx, datastore, id).await,
            Err(Error::ObjectNotFound { .. })
        );
        let listed = list_all(
            opctx,
            datastore,
            api::ProblemListParams { state: None },
            PaginationOrder::Ascending,
            100,
        )
        .await;
        assert!(
            !ids(&listed).contains(&id),
            "a deleted problem should not be listed: {listed:#?}"
        );
        assert_eq!(
            list_attached_alerts(opctx, datastore, &authz_problem).await,
            BTreeSet::new(),
            "a deleted problem's alerts should not be listed",
        );
        assert_eq!(
            list_attached_support_bundles(opctx, datastore, &authz_problem)
                .await,
            BTreeSet::new(),
            "a deleted problem's support bundles should not be listed",
        );

        // Rendezvous can't create new records for a deleted problem, including
        // the problem record itself.
        let err = datastore
            .problem_revision_insert(
                opctx,
                make_revision(
                    id,
                    2,
                    now,
                    ProblemCode::UnhealthyZpool,
                    ProblemState::Active,
                ),
            )
            .await
            .expect_err(
                "inserting a revision of a deleted problem should fail",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });
        let outcome = datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(id),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a deleted problem should not fail");
        assert_matches!(outcome, SitrepGuardedInsertOutcome::AlreadyCreated);
        assert!(load_problem(datastore, id).await.time_deleted.is_some());

        // Deleting it again finds nothing to delete.
        let err = datastore
            .problem_soft_delete(opctx, &authz_problem)
            .await
            .expect_err("deleting a deleted problem should fail");
        assert_matches!(err, Error::ObjectNotFound { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// A problem can't be deleted unless its current revision is resolved,
    /// and a problem that was never created can't be deleted at all.
    #[tokio::test]
    async fn test_problem_delete_unresolved_or_missing() {
        let logctx =
            dev::test_setup_log("test_problem_delete_unresolved_or_missing");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let now = omicron_common::now_db_precision();

        let assert_not_deleted = |authz_problem: authz::Problem| async move {
            let err = datastore
                .problem_soft_delete(opctx, &authz_problem)
                .await
                .expect_err("deleting an unresolved problem should fail");
            assert_matches!(err, Error::InvalidRequest { .. });
            assert!(
                load_problem(datastore, authz_problem.id())
                    .await
                    .time_deleted
                    .is_none(),
                "an unresolved problem should not be deleted"
            );
        };

        // A problem with no current revision.
        let (no_current_revision, _) =
            create_with_revisions(opctx, datastore, 1).await;
        assert_not_deleted(no_current_revision).await;

        // A problem whose current revision is active.
        let active =
            create_published(opctx, datastore, now, ProblemState::Active).await;
        assert_not_deleted(active).await;

        // A problem whose current revision is active, but which has a later
        // resolved revision that hasn't been made current yet.
        let pending_resolution =
            create_published(opctx, datastore, now, ProblemState::Active).await;
        let resolving = make_revision(
            pending_resolution.id(),
            2,
            now,
            ProblemCode::UnhealthyZpool,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        );
        datastore
            .problem_revision_insert(opctx, resolving)
            .await
            .expect("inserting a revision should succeed");
        assert_not_deleted(pending_resolution).await;

        // A problem that was never created.
        let missing = {
            let id = ProblemUuid::new_v4();
            authz::Problem::new(authz::FLEET, id, LookupType::by_id(id))
        };
        let err = datastore
            .problem_soft_delete(opctx, &missing)
            .await
            .expect_err("deleting a nonexistent problem should fail");
        assert_matches!(err, Error::ObjectNotFound { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// `problem_existence_check` reports whether each requested problem's
    /// records exist, and uses the creation marker to tell hard-deleted
    /// problems from problems that were never created.
    #[tokio::test]
    async fn test_problem_existence_check() {
        let logctx = dev::test_setup_log("test_problem_existence_check");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let now = omicron_common::now_db_precision();
        let resolution = Resolution {
            time_resolved: now,
            message: "the zpool is healthy again".to_string(),
        };

        let mut expected = BTreeMap::new();
        // A problem that was created, but has no current revision yet.
        let (unpublished, _) = create_with_revisions(opctx, datastore, 1).await;
        expected.insert(
            unpublished.id(),
            ProblemExistence::Exists { current_revision: ProblemRevNum::ZERO },
        );

        // A published problem.
        let published =
            create_published(opctx, datastore, now, resolution.clone()).await;
        expected.insert(
            published.id(),
            ProblemExistence::Exists { current_revision: rev(1) },
        );

        // A soft-deleted problem.
        let soft_deleted =
            create_published(opctx, datastore, now, resolution.clone()).await;
        datastore
            .problem_soft_delete(opctx, &soft_deleted)
            .await
            .expect("deleting a resolved problem should succeed");
        expected.insert(soft_deleted.id(), ProblemExistence::Deleted);

        // A soft-deleted problem whose creation marker no longer exists. A
        // soft-deleted record is sufficient to know that the problem was
        // deleted, regardless of the marker.
        let soft_deleted_no_marker =
            create_published(opctx, datastore, now, resolution.clone()).await;
        datastore
            .problem_soft_delete(opctx, &soft_deleted_no_marker)
            .await
            .expect("deleting a resolved problem should succeed");
        {
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let deleted =
                diesel::delete(marker_dsl::rendezvous_problem_created)
                    .filter(
                        marker_dsl::problem_id.eq(soft_deleted_no_marker
                            .id()
                            .into_untyped_uuid()),
                    )
                    .execute_async(&*conn)
                    .await
                    .expect("deleting the creation marker should succeed");
            assert_eq!(deleted, 1, "the creation marker should have existed");
        }
        expected.insert(soft_deleted_no_marker.id(), ProblemExistence::Deleted);

        // A hard-deleted problem, which has a creation marker.
        let hard_deleted =
            create_published(opctx, datastore, now, resolution).await;
        hard_delete(datastore, &hard_deleted).await;
        expected.insert(hard_deleted.id(), ProblemExistence::Deleted);

        // A problem that was never created, and therefore has no creation
        // marker.
        let not_created = ProblemUuid::new_v4();
        expected.insert(not_created, ProblemExistence::NotCreated);

        // Check the existence of all of the above problems.
        let existence = datastore
            .problem_existence_check(
                opctx,
                [
                    unpublished.id(),
                    published.id(),
                    soft_deleted.id(),
                    soft_deleted_no_marker.id(),
                    hard_deleted.id(),
                    not_created,
                ],
            )
            .await
            .expect("loading problem record existence should succeed");
        let expected = { expected };

        assert_eq!(existence, expected);

        // The returned map should only contain the requested problem IDs.
        let existence = datastore
            .problem_existence_check(opctx, [published.id()])
            .await
            .expect("loading problem record existence should succeed");
        assert_eq!(
            existence,
            BTreeMap::from([(
                published.id(),
                ProblemExistence::Exists { current_revision: rev(1) },
            )]),
        );
        // ...and if no IDs are requested, the map is always empty.
        let existence = datastore
            .problem_existence_check(opctx, std::iter::empty())
            .await
            .expect("loading no problem record existence should succeed");
        assert!(existence.is_empty(), "{existence:?}");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Lists every problem matching `filter`, fetching `page_size`
    /// problems at a time.
    async fn list_all(
        opctx: &OpContext,
        datastore: &DataStore,
        filter: api::ProblemListParams,
        direction: PaginationOrder,
        page_size: u32,
    ) -> Vec<ProblemView> {
        // Guards against a pagination bug that never returns an empty page.
        const MAX_PAGES: usize = 100;

        let limit = NonZeroU32::new(page_size).unwrap();
        let mut marker: Option<(DateTime<Utc>, Uuid)> = None;
        let mut all = Vec::new();
        for _ in 0..MAX_PAGES {
            let pagparams =
                DataPageParams { marker: marker.as_ref(), direction, limit };
            let page = datastore
                .problem_list(opctx, &filter, &pagparams)
                .await
                .expect("listing active problems should succeed");
            assert!(page.len() <= page_size as usize, "page: {page:#?}");
            let Some(last) = page.last() else {
                return all;
            };
            marker = Some((last.time_created(), last.id().into_untyped_uuid()));
            all.extend(page);
        }
        panic!("listing active problems did not finish in {MAX_PAGES} pages");
    }

    fn ids(problems: &[ProblemView]) -> Vec<ProblemUuid> {
        problems.iter().map(|problem| problem.id()).collect()
    }

    /// The state filter selects problems by the state of their
    /// *current* revision, and problems which are deleted or have no
    /// current revision are never listed.
    #[tokio::test]
    async fn test_problem_list_state_filter() {
        let logctx = dev::test_setup_log("test_problem_list_state_filter");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;
        let now = omicron_common::now_db_precision();

        let active =
            create_published(opctx, datastore, now, ProblemState::Active).await;
        let resolved = create_published(
            opctx,
            datastore,
            now,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        )
        .await;

        // A problem whose current revision is active, but which also has a
        // later revision that is resolved and not yet current.
        let pending_resolution =
            create_published(opctx, datastore, now, ProblemState::Active).await;
        let resolving_revision = make_revision(
            pending_resolution.id(),
            2,
            now,
            ProblemCode::UnhealthyZpool,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        );
        datastore
            .problem_revision_insert(opctx, resolving_revision)
            .await
            .expect("inserting a revision should succeed");

        // A problem with no current revision.
        let outcome = datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(ProblemUuid::new_v4()),
                SitrepProblemGeneration::new(),
            )
            .await
            .expect("creating a problem should succeed");
        assert_matches!(outcome, SitrepGuardedInsertOutcome::Created(_));

        // A deleted problem. Since only resolved problems may be deleted, this
        // also checks that a deleted problem is excluded from the list of
        // resolved problems.
        let deleted = create_published(
            opctx,
            datastore,
            now,
            Resolution {
                time_resolved: now,
                message: "the zpool is healthy again".to_string(),
            },
        )
        .await;
        datastore
            .problem_soft_delete(opctx, &deleted)
            .await
            .expect("deleting a resolved problem should succeed");

        let list = |state| {
            list_all(
                opctx,
                datastore,
                api::ProblemListParams { state },
                PaginationOrder::Ascending,
                100,
            )
        };
        let sorted_ids = |problems: Vec<ProblemView>| {
            let mut ids = ids(&problems);
            ids.sort_unstable();
            ids
        };
        let sorted = |mut ids: Vec<ProblemUuid>| {
            ids.sort_unstable();
            ids
        };

        let all = list(None).await;
        let listed_pending = all
            .iter()
            .find(|problem| problem.id() == pending_resolution.id())
            .expect("the problem pending resolution should be listed");
        assert_eq!(listed_pending.revision, rev(1));
        assert!(!listed_pending.state.is_resolved());
        assert_eq!(
            sorted_ids(all),
            sorted(vec![active.id(), resolved.id(), pending_resolution.id()]),
        );

        assert_eq!(
            sorted_ids(list(Some(api::ProblemState::Active)).await),
            sorted(vec![active.id(), pending_resolution.id()]),
        );

        let listed_resolved = list(Some(api::ProblemState::Resolved)).await;
        assert_eq!(ids(&listed_resolved), vec![resolved.id()]);
        assert!(listed_resolved[0].state.is_resolved());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Paginating through the Active Problem list returns every problem
    /// exactly once, ordered by `time_created` and then by ID, in either
    /// direction and with or without a state filter.
    #[tokio::test]
    async fn test_active_problem_list_pagination() {
        let logctx = dev::test_setup_log("test_active_problem_list_pagination");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        insert_current_sitrep(opctx, datastore, SitrepProblemGeneration::new())
            .await;

        // Several problems share a `time_created`, so that their order is
        // decided by their IDs. Every third problem is resolved.
        let base = omicron_common::now_db_precision();
        let offsets = [0, 1, 2, 2, 2, 3, 4];
        let mut expected = Vec::new();
        for (i, offset) in offsets.into_iter().enumerate() {
            let time_created = base + chrono::TimeDelta::seconds(offset);
            let state = if i % 3 == 2 {
                ProblemState::Resolved(Resolution {
                    time_resolved: time_created,
                    message: "the zpool is healthy again".to_string(),
                })
            } else {
                ProblemState::Active
            };
            let resolved = state.is_resolved();
            let problem =
                create_published(opctx, datastore, time_created, state).await;
            expected.push((time_created, problem.id(), resolved));
        }
        expected.sort_by_key(|&(time_created, id, _)| {
            (time_created, id.into_untyped_uuid())
        });
        let expected_all: Vec<_> =
            expected.iter().map(|&(_, id, _)| id).collect();
        let expected_active: Vec<_> = expected
            .iter()
            .filter(|&&(_, _, resolved)| !resolved)
            .map(|&(_, id, _)| id)
            .collect();

        for page_size in [1, 2, 100] {
            let ascending = list_all(
                opctx,
                datastore,
                api::ProblemListParams { state: None },
                PaginationOrder::Ascending,
                page_size,
            )
            .await;
            assert_eq!(ids(&ascending), expected_all, "page size {page_size}");

            let descending = list_all(
                opctx,
                datastore,
                api::ProblemListParams { state: None },
                PaginationOrder::Descending,
                page_size,
            )
            .await;
            let mut expected_descending = expected_all.clone();
            expected_descending.reverse();
            assert_eq!(
                ids(&descending),
                expected_descending,
                "page size {page_size}"
            );

            let active = list_all(
                opctx,
                datastore,
                api::ProblemListParams {
                    state: Some(api::ProblemState::Active),
                },
                PaginationOrder::Ascending,
                page_size,
            )
            .await;
            assert_eq!(ids(&active), expected_active, "page size {page_size}");
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
