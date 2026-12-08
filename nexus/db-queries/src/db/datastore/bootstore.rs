// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::DataStore;
use crate::context::OpContext;
use crate::db::model::to_db_typed_uuid;
use async_bb8_diesel::AsyncRunQueryDsl;
use diesel::ExpressionMethods;
use diesel::SelectableHelper;
use diesel::prelude::*;
use futures::FutureExt;
use nexus_db_errors::{ErrorHandler, public_error_from_diesel};
use nexus_db_lookup::DbConnection;
use nexus_db_model::{BootstoreConfig, BootstoreKeys};
use omicron_common::api::external::{CreateResult, Error, LookupResult};
use omicron_uuid_kinds::BlueprintUuid;
use omicron_uuid_kinds::RackUuid;

/// Outcome of [`DataStore::try_bump_bootstore_generation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstoreGenerationBump {
    /// The generation was bumped to this value.
    Bumped(i64),
    /// The generation did not match `expected`. Nothing changed.
    UnexpectedGeneration,
}

impl DataStore {
    /// Bump `rack_id`'s bootstore generation for `key` conditionally on the
    /// current gen number being `expected`. Fails if `blueprint_id` isn't the
    /// target blueprint.
    ///
    /// Returns [`BootstoreGenerationBump::Bumped`] with the new generation, or
    /// [`BootstoreGenerationBump::UnexpectedGeneration`] if the generation
    /// wasn't `expected`. This is a "compare-and-swap" approach to help
    /// synchronize writes to sled agent's bootstore. This guarantees that only
    /// one caller writes for each gen number and will prevent dueling if the
    /// following is guaranteed:
    /// - Writers read the gen number before or in the same transaction that
    /// they use to read the config from the DB they wish to write.
    /// - Writers only write if they receive the new gen from calling this
    /// function.
    /// - Writers pass the blueprint they used for the config they wish to
    /// write.
    ///
    /// This also relies on sled agent's bootstore rejecting writes with a lower
    /// generation (`StaleNetworkConfig`), so a really slow write with a lower
    /// generation can't overwrite a newer one.
    pub async fn try_bump_bootstore_generation(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
        key: String,
        expected: i64,
        blueprint_id: BlueprintUuid,
    ) -> Result<BootstoreGenerationBump, Error> {
        use nexus_db_schema::schema::bootstore_keys::dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        self.transaction_if_current_blueprint_is(
            &conn,
            "try_bump_bootstore_generation",
            opctx,
            blueprint_id,
            |conn| {
                let key = key.clone();
                async move {
                    let new_generation = diesel::update(dsl::bootstore_keys)
                        .filter(dsl::rack_id.eq(to_db_typed_uuid(rack_id)))
                        .filter(dsl::key.eq(key))
                        // Only bump if the generation is still `expected`.
                        .filter(dsl::generation.eq(expected))
                        .set(dsl::generation.eq(dsl::generation + 1))
                        .returning(dsl::generation)
                        .get_result_async::<i64>(conn)
                        .await
                        .optional()?;

                    Ok(match new_generation {
                        Some(generation) => {
                            BootstoreGenerationBump::Bumped(generation)
                        }
                        None => BootstoreGenerationBump::UnexpectedGeneration,
                    })
                }
                .boxed()
            },
        )
        .await
    }

    /// Inserts `rack_id`'s bootstore `generation` for `key`, unless it already
    /// has one.
    pub(crate) async fn bootstore_keys_insert_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        rack_id: RackUuid,
        key: String,
        generation: i64,
    ) -> Result<(), diesel::result::Error> {
        use nexus_db_schema::schema::bootstore_keys::dsl;

        diesel::insert_into(dsl::bootstore_keys)
            .values(BootstoreKeys {
                key,
                generation,
                rack_id: to_db_typed_uuid(rack_id),
            })
            .on_conflict((dsl::rack_id, dsl::key))
            .do_nothing()
            .execute_async(conn)
            .await?;

        Ok(())
    }

    pub async fn ensure_bootstore_config(
        &self,
        opctx: &OpContext,
        config: BootstoreConfig,
    ) -> CreateResult<()> {
        use nexus_db_schema::schema::bootstore_config::dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        diesel::insert_into(dsl::bootstore_config)
            .values(config)
            .on_conflict((dsl::rack_id, dsl::key, dsl::generation))
            .do_nothing()
            .execute_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    pub async fn get_latest_bootstore_config(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
        key: String,
    ) -> LookupResult<Option<BootstoreConfig>> {
        use nexus_db_schema::schema::bootstore_config::dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        let result = dsl::bootstore_config
            .filter(dsl::rack_id.eq(to_db_typed_uuid(rack_id)))
            .filter(dsl::key.eq(key))
            .select(BootstoreConfig::as_select())
            .order(dsl::generation.desc())
            .limit(1)
            .load_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        if let Some(nat_entry) = result.first() {
            Ok(Some(nat_entry.clone()))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod test {
    use super::BootstoreGenerationBump::{Bumped, UnexpectedGeneration};
    use crate::db::datastore::DataStore;
    use crate::db::datastore::test::bp_insert_and_make_target;
    use crate::db::pub_test_utils::TestDatabase;
    use nexus_db_model::NETWORK_KEY;
    use nexus_reconfigurator_planning::blueprint_builder::BlueprintBuilder;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::RackUuid;

    #[tokio::test]
    async fn test_try_bump_bootstore_generation() {
        let logctx = dev::test_setup_log("test_try_bump_bootstore_generation");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let blueprint = BlueprintBuilder::build_empty("test");
        bp_insert_and_make_target(opctx, datastore, &blueprint).await;

        let bump = |rack_id, expected| {
            datastore.try_bump_bootstore_generation(
                opctx,
                rack_id,
                NETWORK_KEY.into(),
                expected,
                blueprint.id,
            )
        };
        let insert = |rack_id, generation| {
            DataStore::bootstore_keys_insert_conn(
                &conn,
                rack_id,
                NETWORK_KEY.into(),
                generation,
            )
        };
        let rack1 = RackUuid::new_v4();
        let rack2 = RackUuid::new_v4();

        // Without a generation, there's nothing to bump.
        assert_eq!(bump(rack1, 2).await.unwrap(), UnexpectedGeneration);
        insert(rack1, 2).await.unwrap();
        insert(rack2, 2).await.unwrap();
        assert_eq!(bump(rack1, 2).await.unwrap(), Bumped(3));

        // After that, only a caller expecting the current generation can bump.
        assert_eq!(bump(rack1, 2).await.unwrap(), UnexpectedGeneration);
        assert_eq!(bump(rack1, 3).await.unwrap(), Bumped(4));
        assert_eq!(bump(rack1, 3).await.unwrap(), UnexpectedGeneration);

        // Inserting again doesn't change the generation.
        insert(rack1, 2).await.unwrap();
        assert_eq!(bump(rack1, 4).await.unwrap(), Bumped(5));

        // The other rack's generation didn't change.
        assert_eq!(bump(rack2, 2).await.unwrap(), Bumped(3));

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_try_bump_bootstore_generation_blueprint_not_target() {
        let logctx = dev::test_setup_log(
            "test_try_bump_bootstore_generation_blueprint_not_target",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let rack_id = RackUuid::new_v4();
        DataStore::bootstore_keys_insert_conn(
            &conn,
            rack_id,
            NETWORK_KEY.into(),
            2,
        )
        .await
        .unwrap();

        let former = BlueprintBuilder::build_empty("test");
        bp_insert_and_make_target(opctx, datastore, &former).await;
        let mut current = BlueprintBuilder::build_empty("test");
        current.parent_blueprint_id = Some(former.id);
        bp_insert_and_make_target(opctx, datastore, &current).await;

        let bump = |blueprint_id| {
            datastore.try_bump_bootstore_generation(
                opctx,
                rack_id,
                NETWORK_KEY.into(),
                2,
                blueprint_id,
            )
        };

        // Only a caller with the current blueprint can bump.
        assert!(bump(former.id).await.is_err());
        assert_eq!(bump(current.id).await.unwrap(), Bumped(3));

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
