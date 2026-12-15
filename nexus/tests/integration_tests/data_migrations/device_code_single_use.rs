// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validates that existing device token rows survive the single-use-code
//! migration with an unused marker.

use super::super::schema::{DataMigrationFns, MigrationContext};
use futures::future::BoxFuture;
use uuid::Uuid;

const TOKEN_ID: Uuid = Uuid::from_u128(0x11873001_0000_0000_0000_000000000001);
const CLIENT_ID: Uuid = Uuid::from_u128(0x11873002_0000_0000_0000_000000000002);
const SILO_USER_ID: Uuid =
    Uuid::from_u128(0x11873003_0000_0000_0000_000000000003);

pub(crate) fn checks() -> DataMigrationFns {
    DataMigrationFns::new().before(before).after(after)
}

async fn before_impl(ctx: &MigrationContext<'_>) {
    // Insert a row using the pre-migration column set. The new nullable field
    // should be populated as NULL when the migration adds it.
    ctx.client
        .execute(
            "INSERT INTO omicron.public.device_access_token (
                id, token, client_id, device_code, silo_user_id,
                time_requested, time_created, time_expires
            ) VALUES ($1, $2, $3, $4, $5, now(), now(), NULL)",
            &[
                &TOKEN_ID,
                &"1187300000000000000000000000000000000000",
                &CLIENT_ID,
                &"1187300000000000000000000000000000000000",
                &SILO_USER_ID,
            ],
        )
        .await
        .expect("legacy device access token insertion should succeed");
}

async fn after_impl(ctx: &MigrationContext<'_>) {
    let row = ctx
        .client
        .query_one(
            "SELECT time_device_code_used IS NULL AS unused
             FROM omicron.public.device_access_token WHERE id = $1",
            &[&TOKEN_ID],
        )
        .await
        .expect("legacy device access token should survive migration");
    assert!(row.get::<_, bool>("unused"));

    ctx.client
        .execute(
            "DELETE FROM omicron.public.device_access_token WHERE id = $1",
            &[&TOKEN_ID],
        )
        .await
        .expect("legacy device access token cleanup should succeed");
}

fn before<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(before_impl(ctx))
}

fn after<'a>(ctx: &'a MigrationContext<'a>) -> BoxFuture<'a, ()> {
    Box::pin(after_impl(ctx))
}
