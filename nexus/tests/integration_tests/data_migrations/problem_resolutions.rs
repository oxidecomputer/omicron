// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validates the `problem-resolutions` migration, which adds a `resolution`
//! column to `problem_revision` and `fm_problem_revision_request`, backfills
//! it for revisions that were already resolved, and adds a constraint
//! requiring it to be set if and only if the revision is resolved.

use super::super::schema::{DataMigrationFns, MigrationContext};
use futures::future::BoxFuture;
use pretty_assertions::assert_eq;
use uuid::Uuid;

const PROBLEM_ID: Uuid =
    Uuid::from_u128(0x33800001_0000_0000_0000_000000000001);
const SITREP_ID: Uuid = Uuid::from_u128(0x33800002_0000_0000_0000_000000000001);

const BACKFILLED_RESOLUTION: &str = "This problem was resolved before the \
    system began recording resolution reasons.";

pub(crate) fn checks() -> DataMigrationFns {
    DataMigrationFns::new().before(before).after(after)
}

async fn before_impl(ctx: &MigrationContext<'_>) {
    // Insert an active revision (1) and a resolved revision (2) of the same
    // problem into both the public and sitrep revision tables.
    ctx.client
        .batch_execute(&format!(
            "
                INSERT INTO omicron.public.problem_revision (
                    problem_id, revision, time_created, time_resolved, code,
                    summary, description, action_required
                ) VALUES
                    ('{PROBLEM_ID}', 1, now(), NULL, 1,
                     'summary', 'description', 'action'),
                    ('{PROBLEM_ID}', 2, now(), now(), 1,
                     'summary', 'description', 'action');

                INSERT INTO omicron.public.fm_problem_revision_request (
                    problem_id, revision, sitrep_id, requested_sitrep_id,
                    time_resolved, code, summary, description, action_required
                ) VALUES
                    ('{PROBLEM_ID}', 1, '{SITREP_ID}', '{SITREP_ID}', NULL, 1,
                     'summary', 'description', 'action'),
                    ('{PROBLEM_ID}', 2, '{SITREP_ID}', '{SITREP_ID}', now(), 1,
                     'summary', 'description', 'action');
            "
        ))
        .await
        .expect("problem-resolutions test data insertion should succeed");
}

async fn after_impl(ctx: &MigrationContext<'_>) {
    let backfilled = Some(BACKFILLED_RESOLUTION.to_string());
    for table in ["problem_revision", "fm_problem_revision_request"] {
        // Resolved revisions are backfilled with a resolution; active ones
        // are left without one.
        let actual: Vec<_> = ctx
            .client
            .query(
                &format!(
                    "
                    SELECT revision, resolution
                    FROM omicron.public.{table}
                    WHERE problem_id = $1
                    ORDER BY revision
                    "
                ),
                &[&PROBLEM_ID],
            )
            .await
            .unwrap_or_else(|e| panic!("queried {table}: {e}"))
            .into_iter()
            .map(|row| {
                (
                    row.get::<_, i64>("revision"),
                    row.get::<_, Option<String>>("resolution"),
                )
            })
            .collect();
        assert_eq!(
            actual,
            vec![(1, None), (2, backfilled.clone())],
            "resolutions in {table}"
        );

        // The new constraint rejects clearing the resolution of a resolved
        // revision...
        let err = ctx
            .client
            .batch_execute(&format!(
                "
                UPDATE omicron.public.{table}
                SET resolution = NULL
                WHERE problem_id = '{PROBLEM_ID}' AND revision = 2;
                "
            ))
            .await
            .expect_err("a resolved revision without a resolution violates the constraint");
        assert_eq!(
            err.as_db_error()
                .expect("error came from the database")
                .constraint(),
            Some("resolution_iff_resolved"),
            "constraint violated in {table}",
        );

        // ...and adding one to an active revision.
        let err = ctx
            .client
            .batch_execute(&format!(
                "
                UPDATE omicron.public.{table}
                SET resolution = 'it got better'
                WHERE problem_id = '{PROBLEM_ID}' AND revision = 1;
                "
            ))
            .await
            .expect_err(
                "an active revision with a resolution violates the constraint",
            );
        assert_eq!(
            err.as_db_error()
                .expect("error came from the database")
                .constraint(),
            Some("resolution_iff_resolved"),
            "constraint violated in {table}",
        );
    }

    // Clean up after ourselves.
    ctx.client
        .batch_execute(&format!(
            "
            DELETE FROM omicron.public.problem_revision
                WHERE problem_id = '{PROBLEM_ID}';
            DELETE FROM omicron.public.fm_problem_revision_request
                WHERE problem_id = '{PROBLEM_ID}';
            "
        ))
        .await
        .expect("problem-resolutions test data cleanup should succeed");
}

fn before<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(before_impl(ctx))
}

fn after<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(after_impl(ctx))
}
