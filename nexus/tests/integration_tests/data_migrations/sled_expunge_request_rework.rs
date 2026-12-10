// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validates the `sled-expunge-request-rework` migration's backfill of
//! `trust_quorum_configuration.abort_kind`.

use super::super::schema::{DataMigrationFns, MigrationContext};
use futures::future::BoxFuture;
use pretty_assertions::assert_eq;
use uuid::Uuid;

const RACK_ID: Uuid = Uuid::from_u128(0x33200001_0000_0000_0000_000000000001);
const COORDINATOR_ID: Uuid =
    Uuid::from_u128(0x33200002_0000_0000_0000_000000000001);

async fn before_impl(ctx: &MigrationContext<'_>) {
    ctx.client
        .batch_execute(&format!(
            "
            INSERT INTO omicron.public.trust_quorum_configuration (
                rack_id, epoch, last_committed_epoch, state, threshold,
                commit_crash_tolerance, coordinator, time_created,
                time_committing, time_committed, time_aborted, abort_reason
            ) VALUES
                (
                    '{RACK_ID}', 1, NULL, 'committed', 2, 0,
                    '{COORDINATOR_ID}', now(), now(), now(), NULL, NULL
                ),
                (
                    '{RACK_ID}', 2, 1, 'aborted', 2, 0,
                    '{COORDINATOR_ID}', now(), NULL, NULL, now(),
                    'aborted before the migration'
                ),
                (
                    '{RACK_ID}', 3, 1, 'preparing', 2, 0,
                    '{COORDINATOR_ID}', now(), NULL, NULL, NULL, NULL
                );
            "
        ))
        .await
        .expect("inserted pre-migration trust quorum configurations");
}

async fn after_impl(ctx: &MigrationContext<'_>) {
    let rows = ctx
        .client
        .query(
            &format!(
                "SELECT epoch, state::text AS state, \
                        abort_kind::text AS abort_kind \
                 FROM omicron.public.trust_quorum_configuration \
                 WHERE rack_id = '{RACK_ID}' \
                 ORDER BY epoch"
            ),
            &[],
        )
        .await
        .expect("queried trust quorum configurations");
    let observed: Vec<(i64, &str, Option<&str>)> = rows
        .iter()
        .map(|row| (row.get("epoch"), row.get("state"), row.get("abort_kind")))
        .collect();
    assert_eq!(
        observed,
        vec![
            (1, "committed", None),
            (2, "aborted", Some("prehistoric")),
            (3, "preparing", None),
        ],
    );
}

pub(crate) fn checks() -> DataMigrationFns {
    DataMigrationFns::new().before(before).after(after)
}

fn before<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(before_impl(ctx))
}

fn after<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(after_impl(ctx))
}
