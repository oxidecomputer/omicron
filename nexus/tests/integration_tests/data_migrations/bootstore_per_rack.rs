// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validates the `bootstore-per-rack` migration, with checks for the backfill
//! of the newly added `rack_id` columns.

use super::super::schema::{DataMigrationFns, MigrationContext};
use futures::future::BoxFuture;
use pretty_assertions::assert_eq;
use uuid::Uuid;

// The single rack that all pre-existing bootstore rows should be backfilled
// to. The migration relies on there being exactly one rack present when it
// runs.
const RACK_ID: Uuid = Uuid::from_u128(0x33000001_0000_0000_0000_000000000001);

pub(crate) fn checks() -> DataMigrationFns {
    DataMigrationFns::new().before(before).after(after)
}

async fn before_impl(ctx: &MigrationContext<'_>) {
    // Insert exactly one rack. The migration's backfill selects the single
    // rack ID via a scalar subquery, which would fail if more than one rack
    // were present. Insert bootstore rows that predate the `rack_id` column so
    // that the migration must backfill them.
    ctx.client
        .batch_execute(&format!(
            "
                INSERT INTO omicron.public.rack (
                    id, time_created, time_modified, initialized
                ) VALUES
                    ('{RACK_ID}', now(), now(), true);

                INSERT INTO omicron.public.bootstore_keys (key, generation)
                VALUES ('network_key', 5);

                INSERT INTO omicron.public.bootstore_config (
                    key, generation, data, time_created
                ) VALUES
                    ('network_key', 4, '{{}}', now()),
                    ('network_key', 5, '{{}}', now());
            "
        ))
        .await
        .expect("bootstore-per-rack test data insertion should succeed");
}

async fn after_impl(ctx: &MigrationContext<'_>) {
    let keys: Vec<_> = ctx
        .client
        .query(
            "SELECT rack_id, key, generation FROM omicron.public.bootstore_keys
             ORDER BY rack_id, key",
            &[],
        )
        .await
        .expect("bootstore_keys query should succeed")
        .into_iter()
        .map(|row| {
            (
                row.get::<_, Uuid>("rack_id"),
                row.get::<_, String>("key"),
                row.get::<_, i64>("generation"),
            )
        })
        .collect();
    // The pre-existing bootstore generation should still be present, and
    // backfilled with the only rack's ID.
    assert_eq!(keys, vec![(RACK_ID, "network_key".to_string(), 5)]);

    let configs: Vec<_> = ctx
        .client
        .query(
            "SELECT rack_id, key, generation
             FROM omicron.public.bootstore_config
             ORDER BY rack_id, key, generation",
            &[],
        )
        .await
        .expect("bootstore_config query should succeed")
        .into_iter()
        .map(|row| {
            (
                row.get::<_, Uuid>("rack_id"),
                row.get::<_, String>("key"),
                row.get::<_, i64>("generation"),
            )
        })
        .collect();
    // Both pre-existing bootstore configs should still be present, and
    // backfilled with the only rack's ID.
    assert_eq!(
        configs,
        vec![
            (RACK_ID, "network_key".to_string(), 4),
            (RACK_ID, "network_key".to_string(), 5),
        ]
    );

    // Clean up test data so it doesn't interfere with later checks.
    ctx.client
        .batch_execute(&format!(
            "
                DELETE FROM omicron.public.rack WHERE id = '{RACK_ID}';

                DELETE FROM omicron.public.bootstore_keys
                WHERE rack_id = '{RACK_ID}';

                DELETE FROM omicron.public.bootstore_config
                WHERE rack_id = '{RACK_ID}';
            "
        ))
        .await
        .expect("bootstore-per-rack test data cleanup should succeed");
}

fn before<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(before_impl(ctx))
}

fn after<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(after_impl(ctx))
}
