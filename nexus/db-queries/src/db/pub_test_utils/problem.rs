// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Helpers for creating and inspecting problems in tests.
//!
//! These are shared by tests of problems, of the resources that may be
//! attached to them, and of the fault management rendezvous task in Nexus,
//! which creates problems from sitreps.

use crate::authz;
use crate::context::OpContext;
use crate::db::DataStore;
use crate::db::model::Problem;
use crate::db::sitrep_guard::SitrepGuardedInsertOutcome;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::DateTime;
use chrono::Utc;
use diesel::prelude::*;
use nexus_db_lookup::LookupPath;
use nexus_db_model::ProblemIdentity;
use nexus_db_model::ProblemRevision;
use nexus_db_model::SqlU32;
use nexus_db_schema::schema::problem::dsl as problem_dsl;
use nexus_db_schema::schema::problem_alert::dsl as problem_alert_dsl;
use nexus_db_schema::schema::problem_support_bundle::dsl as problem_bundle_dsl;
use nexus_types::fm::Sitrep;
use nexus_types::fm::SitrepMetadata;
use nexus_types::fm::problem::ProblemCode;
use nexus_types::fm::problem::ProblemState;
use nexus_types::fm::problem::Resolution;
use omicron_generation_kinds::ProblemRevNum;
use omicron_generation_kinds::SitrepAlertGeneration;
use omicron_generation_kinds::SitrepProblemGeneration;
use omicron_generation_kinds::SitrepSupportBundleGeneration;
use omicron_uuid_kinds::CollectionUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::ProblemUuid;
use omicron_uuid_kinds::SitrepUuid;

/// Returns the problem revision number `revision`.
///
/// This is shorthand for tests that refer to many revisions by number.
pub fn rev(revision: u32) -> ProblemRevNum {
    ProblemRevNum::from_u32(revision)
}

/// Inserts a parentless sitrep with the given `problem_generation`, which
/// becomes the current sitrep if no sitrep is current yet.
///
/// Creating a problem requires a current sitrep whose `problem_generation`
/// matches the one the creator expects.
pub async fn insert_current_sitrep(
    opctx: &OpContext,
    datastore: &DataStore,
    problem_generation: SitrepProblemGeneration,
) {
    let sitrep = Sitrep {
        metadata: SitrepMetadata {
            id: SitrepUuid::new_v4(),
            parent_sitrep_id: None,
            inv_collection_id: CollectionUuid::new_v4(),
            next_inv_min_time_started: Utc::now(),
            creator_id: OmicronZoneUuid::new_v4(),
            comment: "problem test sitrep".to_string(),
            time_created: Utc::now(),
            alert_generation: SitrepAlertGeneration::new(),
            support_bundle_generation: SitrepSupportBundleGeneration::new(),
            problem_generation,
        },
        cases: Default::default(),
        ereports_by_id: Default::default(),
        problems: Default::default(),
    };
    datastore
        .fm_sitrep_insert(opctx, sitrep, None)
        .await
        .expect("inserting a sitrep should succeed");
}

/// Returns revision `revision` of the problem `id`, in the given `state`.
///
/// Each revision's `time_created` is `revision` seconds after `time_base`, so
/// that revisions are distinguishable by timestamp.
pub fn make_revision(
    id: ProblemUuid,
    revision: u32,
    time_base: DateTime<Utc>,
    code: ProblemCode,
    state: impl Into<ProblemState>,
) -> ProblemRevision {
    let (time_resolved, resolution) = match state.into() {
        ProblemState::Active => (None, None),
        ProblemState::Resolved(Resolution { time_resolved, message }) => {
            (Some(time_resolved), Some(message))
        }
    };
    ProblemRevision {
        problem_id: id.into(),
        revision: rev(revision).into(),
        time_created: time_base
            + chrono::TimeDelta::seconds(i64::from(revision)),
        time_resolved,
        resolution,
        code: SqlU32::new(code.into()),
        summary: format!("My Cool Problem (rev {revision})"),
        description: format!(
            "This is a bunch of interesting information about revision \
             {revision} of my super cool and interesting problem. The \
             problem is definitely real and exists."
        ),
        action_required: format!("fix the problem (rev {revision})"),
    }
}

/// Creates a problem and inserts `revisions` new revisions of it (starting at
/// revision 1), without making any of them current.
pub async fn create_with_revisions(
    opctx: &OpContext,
    datastore: &DataStore,
    revisions: u32,
) -> (authz::Problem, Vec<ProblemRevision>) {
    let id = ProblemUuid::new_v4();
    let outcome = datastore
        .problem_create(
            opctx,
            ProblemIdentity::new(id),
            SitrepProblemGeneration::new(),
        )
        .await
        .expect("creating a problem should succeed");
    assert!(
        matches!(outcome, SitrepGuardedInsertOutcome::Created(_)),
        "expected the problem to be created, got {outcome:?}"
    );

    let time_base = omicron_common::now_db_precision();
    let (authz_problem,) = LookupPath::new(opctx, datastore)
        .problem_id(id)
        .lookup_for(authz::Action::Modify)
        .await
        .unwrap();
    let mut inserted = Vec::new();
    for revision in 1..=revisions {
        let revision = make_revision(
            id,
            revision,
            time_base,
            ProblemCode::UnhealthyZpool,
            ProblemState::Active,
        );
        let was_inserted = datastore
            .problem_revision_insert(opctx, revision.clone())
            .await
            .expect("inserting a revision should succeed");
        assert!(was_inserted, "a new revision should be inserted");
        inserted.push(revision);
    }
    (authz_problem, inserted)
}

/// Soft-deletes a problem by setting its `time_deleted`, so that a test can
/// check how a deleted problem is treated.
///
/// Panics if the problem record doesn't exist.
pub async fn soft_delete(
    datastore: &DataStore,
    authz_problem: &authz::Problem,
) {
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    let deleted = diesel::update(problem_dsl::problem)
        .filter(problem_dsl::id.eq(authz_problem.id().into_untyped_uuid()))
        .set(problem_dsl::time_deleted.eq(Utc::now()))
        .execute_async(&*conn)
        .await
        .expect("soft-deleting the problem should succeed");
    assert_eq!(deleted, 1, "the problem should have been soft-deleted");
}

/// Hard-deletes a problem's record, leaving any records it owns (and its
/// creation marker) in place.
///
/// Nothing in Nexus hard-deletes problems; this lets a test check how queries
/// behave when a problem's record is missing but records that refer to it
/// remain.
pub async fn hard_delete(
    datastore: &DataStore,
    authz_problem: &authz::Problem,
) {
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    let deleted = diesel::delete(problem_dsl::problem)
        .filter(problem_dsl::id.eq(authz_problem.id().into_untyped_uuid()))
        .execute_async(&*conn)
        .await
        .expect("hard-deleting the problem should succeed");
    assert_eq!(deleted, 1, "the problem should have been hard-deleted");
}

/// Loads the `problem` record for the problem `id`, including if it is
/// deleted or still at revision zero.
///
/// The datastore's lookups skip deleted problems, so tests use this to check a
/// problem's record directly.
pub async fn load_problem(datastore: &DataStore, id: ProblemUuid) -> Problem {
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    problem_dsl::problem
        .filter(problem_dsl::id.eq(id.into_untyped_uuid()))
        .select(Problem::as_select())
        .get_result_async(&*conn)
        .await
        .expect("problem record should exist")
}

/// Counts every `problem_alert` record for the problem `id`.
///
/// Unlike the datastore's queries for a problem's attached alerts, this does
/// not go through the problem record, so it also counts records that would be
/// orphaned if the problem were deleted.
pub async fn count_alert_attachments(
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

/// Counts every `problem_support_bundle` record for the problem `id`.
///
/// Unlike the datastore's queries for a problem's attached support bundles,
/// this does not go through the problem record, so it also counts records that
/// would be orphaned if the problem were deleted.
pub async fn count_support_bundle_attachments(
    datastore: &DataStore,
    id: ProblemUuid,
) -> i64 {
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    problem_bundle_dsl::problem_support_bundle
        .filter(problem_bundle_dsl::problem_id.eq(id.into_untyped_uuid()))
        .count()
        .get_result_async(&*conn)
        .await
        .expect("counting support bundle attachments should succeed")
}
