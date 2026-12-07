// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::super::schema::{DataMigrationFns, MigrationContext};
use futures::future::BoxFuture;
use pretty_assertions::assert_eq;
use uuid::Uuid;

const INV_COLLECTION_ID: Uuid =
    Uuid::from_u128(0xd15c10c0_0000_0000_0000_000000000001);
const SLED_ID: Uuid = Uuid::from_u128(0xd15c10c0_0000_0000_0000_000000000002);

const SLOT_WITHOUT_LOCATION: i64 = 0;
const SLOT_WITH_LOCATION: i64 = 1;

pub(crate) fn checks() -> DataMigrationFns {
    DataMigrationFns::new().before(before).after(after)
}

fn before<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        ctx.client
            .batch_execute(&format!(
                "
                INSERT INTO omicron.public.inv_physical_disk
                    (inv_collection_id, sled_id, slot, vendor, model, serial,
                     variant, location)
                VALUES
                    ('{INV_COLLECTION_ID}', '{SLED_ID}',
                     {SLOT_WITHOUT_LOCATION}, 'fake-vendor', 'fake-model',
                     'fake-serial-0', 'u2', NULL),
                    ('{INV_COLLECTION_ID}', '{SLED_ID}',
                     {SLOT_WITH_LOCATION}, 'fake-vendor', 'fake-model',
                     'fake-serial-1', 'u2', 'fake-bay');
                "
            ))
            .await
            .expect("failed to insert pre-migration inv_physical_disk rows");
    })
}

fn after<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let rows = ctx
            .client
            .query(
                &format!(
                    "SELECT slot, location \
                     FROM omicron.public.inv_physical_disk \
                     WHERE inv_collection_id = '{INV_COLLECTION_ID}' \
                     ORDER BY slot"
                ),
                &[],
            )
            .await
            .expect("failed to query inv_physical_disk rows");
        let observed: Vec<(i64, &str)> = rows
            .iter()
            .map(|r| (r.get::<_, i64>("slot"), r.get::<_, &str>("location")))
            .collect();
        assert_eq!(
            observed,
            vec![
                (SLOT_WITHOUT_LOCATION, "unknown"),
                (SLOT_WITH_LOCATION, "fake-bay"),
            ],
        );

        let err = ctx
            .client
            .batch_execute(&format!(
                "INSERT INTO omicron.public.inv_physical_disk \
                     (inv_collection_id, sled_id, slot, vendor, model, \
                      serial, variant, location) \
                 VALUES \
                     ('{INV_COLLECTION_ID}', '{SLED_ID}', 2, 'fake-vendor', \
                      'fake-model', 'fake-serial-2', 'u2', NULL);"
            ))
            .await
            .expect_err("a NULL location should be rejected");
        let message = err.as_db_error().unwrap().message();
        assert!(
            message.contains("null value in column \"location\""),
            "unexpected error message: {message}",
        );

        ctx.client
            .batch_execute(&format!(
                "DELETE FROM omicron.public.inv_physical_disk \
                 WHERE inv_collection_id = '{INV_COLLECTION_ID}';"
            ))
            .await
            .expect("failed to clean up inv_physical_disk rows");
    })
}
