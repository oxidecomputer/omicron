// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validates the `bootstore-initial-generation` migration, with checks for
//! racks with and without a bootstore generation.

use super::super::schema::{DataMigrationFns, MigrationContext};
use futures::future::BoxFuture;
use pretty_assertions::assert_eq;
use uuid::Uuid;

// A rack that already has a bootstore generation.
const RACK_WITH_GENERATION: Uuid =
    Uuid::from_u128(0x33100001_0000_0000_0000_000000000001);

// A rack that doesn't have one yet.
const RACK_WITHOUT_GENERATION: Uuid =
    Uuid::from_u128(0x33100001_0000_0000_0000_000000000002);

pub(crate) fn checks() -> DataMigrationFns {
    DataMigrationFns::new().before(before).after(after)
}

async fn before_impl(ctx: &MigrationContext<'_>) {
    ctx.client
        .batch_execute(&format!(
            "
                INSERT INTO omicron.public.rack (
                    id, time_created, time_modified, initialized
                ) VALUES
                    ('{RACK_WITH_GENERATION}', now(), now(), true),
                    ('{RACK_WITHOUT_GENERATION}', now(), now(), true);

                INSERT INTO omicron.public.bootstore_keys (
                    rack_id, key, generation
                ) VALUES
                    ('{RACK_WITH_GENERATION}', 'network_key', 5);
            "
        ))
        .await
        .expect(
            "bootstore-initial-generation test data insertion should succeed",
        );
}

async fn after_impl(ctx: &MigrationContext<'_>) {
    let actual: Vec<_> = ctx
        .client
        .query(
            "SELECT rack_id, key, generation FROM omicron.public.bootstore_keys
             ORDER BY rack_id",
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

    // The pre-existing bootstore generation should not change, and the rack
    // without one should get the last generation written by RSS.
    let expected = vec![
        (RACK_WITH_GENERATION, "network_key".to_string(), 5),
        (RACK_WITHOUT_GENERATION, "network_key".to_string(), 2),
    ];
    assert_eq!(expected, actual);

    // Clean up test data so it doesn't interfere with later checks.
    ctx.client
        .batch_execute(&format!(
            "
                DELETE FROM omicron.public.rack
                WHERE id IN (
                    '{RACK_WITH_GENERATION}', '{RACK_WITHOUT_GENERATION}'
                );

                DELETE FROM omicron.public.bootstore_keys
                WHERE rack_id IN (
                    '{RACK_WITH_GENERATION}', '{RACK_WITHOUT_GENERATION}'
                );
            "
        ))
        .await
        .expect(
            "bootstore-initial-generation test data cleanup should succeed",
        );
}

fn before<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(before_impl(ctx))
}

fn after<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(after_impl(ctx))
}
