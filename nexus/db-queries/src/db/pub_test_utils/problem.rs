// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Helpers for creating and inspecting problems in tests.
//!
//! These are shared by tests of problems, of the resources that may be
//! attached to them, and of the fault management rendezvous task in Nexus,
//! which creates problems from sitreps.
//!
//! Note that problem records are soft-deleted, and the child records associated
//! with a soft-deleted problem are left intact. Test helpers in this module
//! here whose names start with `load_` or `count_` read the tables directly, so
//! they *do* see records for soft-deleted problems. These are intended to be
//! used to check what's in the database. In contrast, helpers whose names start
//! with `list_` go through the datastore's public API (like the external API
//! endpoints) as the external API does, so they *don't* return records
//! associated with soft-deleted problems. These helpers should be used to check
//! what's visible externally.

use crate::authz;
use crate::context::OpContext;
use crate::db::DataStore;
use crate::db::datastore::AlertFilters;
use crate::db::model::Alert;
use crate::db::model::Problem;
use crate::db::model::SupportBundle;
use crate::db::pagination::Paginator;
use crate::db::sitrep_guard::SitrepGuardedInsertOutcome;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::DateTime;
use chrono::Utc;
use diesel::prelude::*;
use dropshot::PaginationOrder;
use nexus_db_lookup::LookupPath;
use nexus_db_model::ProblemIdentity;
use nexus_db_model::ProblemRevision;
use nexus_db_model::SqlU32;
use nexus_db_schema::schema::problem::dsl as problem_dsl;
use nexus_db_schema::schema::problem_alert::dsl as problem_alert_dsl;
use nexus_db_schema::schema::problem_support_bundle::dsl as problem_bundle_dsl;
use nexus_db_schema::schema::support_bundle::dsl as support_bundle_dsl;
use nexus_types::alert::test_alerts;
use nexus_types::fm::Sitrep;
use nexus_types::fm::SitrepMetadata;
use nexus_types::fm::problem::ProblemCode;
use nexus_types::fm::problem::ProblemState;
use nexus_types::fm::problem::Resolution;
use nexus_types::identity::Asset;
use omicron_generation_kinds::ProblemRevNum;
use omicron_generation_kinds::SitrepAlertGeneration;
use omicron_generation_kinds::SitrepProblemGeneration;
use omicron_generation_kinds::SitrepSupportBundleGeneration;
use omicron_uuid_kinds::AlertUuid;
use omicron_uuid_kinds::CollectionUuid;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::ProblemUuid;
use omicron_uuid_kinds::SitrepUuid;
use omicron_uuid_kinds::SupportBundleUuid;
use omicron_uuid_kinds::ZpoolUuid;
use std::collections::BTreeSet;
use std::num::NonZeroU32;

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

/// Creates a problem with the provided `time_created`, and inserts and makes
/// current its first revision, so that the problem is published.
///
/// If `resolved` is true, the first revision is resolved, so the problem may
/// be deleted with [`DataStore::problem_delete`].
pub async fn create_published(
    opctx: &OpContext,
    datastore: &DataStore,
    time_created: DateTime<Utc>,
    resolved: bool,
) -> authz::Problem {
    let id = ProblemUuid::new_v4();
    let identity = ProblemIdentity {
        id: id.into(),
        time_created,
        time_modified: time_created,
    };
    let outcome = datastore
        .problem_create(opctx, identity, SitrepProblemGeneration::new())
        .await
        .expect("creating a problem should succeed");
    assert!(
        matches!(outcome, SitrepGuardedInsertOutcome::Created(_)),
        "expected the problem to be created, got {outcome:?}"
    );
    let (authz_problem,) = LookupPath::new(opctx, datastore)
        .problem_id(id)
        .lookup_for(authz::Action::Modify)
        .await
        .unwrap();

    let state = if resolved {
        ProblemState::Resolved(Resolution {
            time_resolved: time_created,
            message: "the zpool is healthy again".to_string(),
        })
    } else {
        ProblemState::Active
    };
    let revision =
        make_revision(id, 1, time_created, ProblemCode::UnhealthyZpool, state);
    datastore
        .problem_revision_insert(opctx, revision)
        .await
        .expect("inserting a revision should succeed");
    datastore
        .problem_set_current_revision(opctx, &authz_problem, rev(1))
        .await
        .expect("making a revision current should succeed");
    authz_problem
}

/// Creates an alert that is not associated with any FM case, which a test may
/// attach to a problem.
pub async fn create_alert(
    opctx: &OpContext,
    datastore: &DataStore,
) -> AlertUuid {
    let alert = Alert::new(
        AlertUuid::new_v4(),
        &test_alerts::Foo(serde_json::json!({})),
    )
    .unwrap();
    datastore
        .alert_create(opctx, alert)
        .await
        .expect("creating an alert should succeed")
        .id()
}

/// Creates a support bundle record that is not associated with any FM case,
/// which a test may attach to a problem.
///
/// This inserts the record directly, rather than using
/// `support_bundle_create`, which requires a debug dataset to allocate the
/// bundle in.
pub async fn create_support_bundle(datastore: &DataStore) -> SupportBundleUuid {
    let bundle = SupportBundle::new(
        SupportBundleUuid::new_v4(),
        "test support bundle".to_string(),
        ZpoolUuid::new_v4(),
        // Each bundle gets its own dataset ID, since the
        // `one_bundle_per_dataset` index permits only one bundle per dataset.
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

/// Lists the alerts attached to a problem as of its current revision, through
/// the datastore's public API, as the external API does.
///
/// This fetches one alert per page, so that listing more than one alert also
/// exercises pagination. Because this uses the public API, it returns an empty
/// list if the problem has been soft-deleted.
pub async fn list_attached_alerts(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_problem: &authz::Problem,
) -> BTreeSet<AlertUuid> {
    let filters = AlertFilters::new().for_problem(authz_problem);
    let mut alerts = BTreeSet::new();
    let mut paginator =
        Paginator::new(NonZeroU32::new(1).unwrap(), PaginationOrder::Ascending);
    while let Some(p) = paginator.next() {
        let page = datastore
            .alert_list_matching(opctx, &filters, &p.current_pagparams())
            .await
            .expect("listing alerts should succeed");
        paginator = p.found_batch(&page, &|(alert, _)| {
            (alert.time_created(), alert.id().into_untyped_uuid())
        });
        // This also ensures that the loop terminates if the query ignores the
        // pagination marker and returns the same page again.
        for (alert, _) in page {
            let id = alert.id();
            assert!(
                alerts.insert(id),
                "alert {id} was returned on more than one page (already \
                 listed: {alerts:?})",
            );
        }
    }
    alerts
}

/// Lists the support bundles attached to a problem as of its current
/// revision, through the datastore's public API, as the external API does.
///
/// This fetches one support bundle per page, so that listing more than one
/// support bundle also exercises pagination. Like the external API, it lists
/// nothing for a deleted problem.
pub async fn list_attached_support_bundles(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_problem: &authz::Problem,
) -> BTreeSet<SupportBundleUuid> {
    let mut bundles = BTreeSet::new();
    let mut paginator =
        Paginator::new(NonZeroU32::new(1).unwrap(), PaginationOrder::Ascending);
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
        // This also ensures that the loop terminates if the query ignores the
        // pagination marker and returns the same page again.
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

/// Hard-deletes a problem's record, leaving any records it owns (and its
/// creation marker) in place.
///
/// Nothing in Nexus currently hard-deletes problems
/// ([`DataStore::problem_delete`] soft-deletes them). This helper is intended
/// to be used to test how queries behave when a problem's record is missing but
/// records that refer to it remain.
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
/// Unlike the datastore's lookups, which skip soft-deleted problems, this reads
/// the table directly, so tests can use it to check a problem's record, even if
/// it has been soft-deleted.
pub async fn load_problem(datastore: &DataStore, id: ProblemUuid) -> Problem {
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    problem_dsl::problem
        .filter(problem_dsl::id.eq(id.into_untyped_uuid()))
        .select(Problem::as_select())
        .get_result_async(&*conn)
        .await
        .expect("problem record should exist")
}

/// Counts every `problem_alert` record for the problem `id`, at any revision.
///
/// Unlike the public API queries for a problem's attached alerts (see
/// [`list_attached_alerts`]), this reads the table directly, without checking
/// the problem record. Therefore, it also counts alerts attached to
/// soft-deleted problems, which the public API methods do not include.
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

/// Counts every `problem_support_bundle` record for the problem `id`, at any
/// revision.
///
/// Unlike the public API queries for a problem's attached support bundles (see
/// [`list_attached_support_bundles`]), this reads the table directly, without
/// checking the problem record. Therefore, it also counts support bundles
/// attached to soft-deleted problems, which the public API methods do not
/// include.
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
