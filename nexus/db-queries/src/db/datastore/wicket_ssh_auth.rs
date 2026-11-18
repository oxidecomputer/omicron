// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Datastore methods for the operator-controlled wicket SSH auth settings.

use crate::authz;
use crate::context::OpContext;
use crate::db::DataStore;
use crate::db::datastore::SQL_BATCH_SIZE;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use async_bb8_diesel::AsyncRunQueryDsl;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::expression::SelectableHelper;
use diesel::result::Error as DieselError;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_model::DbTypedGeneration;
use nexus_db_model::WicketSshAuth as DbWicketSshAuth;
use nexus_db_model::WicketSshAuthKey as DbWicketSshAuthKey;
use nexus_db_model::to_db_typed_generation;
use nexus_types::deployment::Blueprint;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuth;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthCreate;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthKind;
use nexus_types::inventory::Collection;
use omicron_common::api::external::Error;
use omicron_generation_kinds::WicketSshAuthGeneration;
use omicron_generation_kinds::WicketSshAuthGenerationKind;
use omicron_uuid_kinds::SledUuid;
use sled_agent_types::inventory::ConfigReconcilerInventoryStatus;
use sled_agent_types::inventory::WicketSshAuth as SaWicketSshAuth;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::btree_map;

/// Selector for a wicket SSH auth generation, used by
/// [`DataStore::wicket_ssh_auth_read()`].
#[derive(Debug, Clone, Copy)]
pub enum WicketSshAuthGenerationDescription {
    /// Read whatever the current latest generation is.
    ///
    /// This is inherently racy with any query that inserts a new generation.
    Latest,
    /// Read a specific generation.
    Specific(WicketSshAuthGeneration),
}

/// The set of distinct wicket SSH auth settings referenced by something about
/// to be inserted (a blueprint or an inventory collection).
#[derive(Debug)]
pub(crate) struct WicketSshAuthRefs {
    by_generation: BTreeMap<WicketSshAuthGeneration, WicketSshAuthRef>,
}

#[derive(Debug)]
struct WicketSshAuthRef {
    auth: SaWicketSshAuth,
    referenced_by: SledUuid,
}

impl WicketSshAuthRefs {
    /// Construct the set of wicket SSH auth settings referenced by `blueprint`.
    ///
    /// # Errors
    ///
    /// Fails if `blueprint` is self-inconsistent (i.e., contains two sleds with
    /// the same wicket SSH auth generation but different contents). This should
    /// be impossible.
    pub(crate) fn from_blueprint(
        blueprint: &Blueprint,
    ) -> Result<Self, WicketSshAuthRefError> {
        let mut by_generation = BTreeMap::new();
        for (sled_id, sled) in &blueprint.sleds {
            Self::insert(&mut by_generation, &sled.wicket_ssh_auth, *sled_id)?;
        }
        Ok(Self { by_generation })
    }

    /// Construct the set of wicket SSH auth settings referenced by
    /// `collection`.
    ///
    /// # Errors
    ///
    /// Fails if `collection` is self-inconsistent (i.e., contains two sled
    /// configs with the same wicket SSH auth generation but different
    /// contents). This should be impossible.
    pub(crate) fn from_inventory_collection(
        collection: &Collection,
    ) -> Result<Self, WicketSshAuthRefError> {
        let mut by_generation = BTreeMap::new();
        for sled in &collection.sled_agents {
            // Each sled-agent can report up to three `OmicronSledConfig`s;
            // check each of them.
            if let Some(config) = &sled.ledgered_sled_config {
                Self::insert(
                    &mut by_generation,
                    &config.wicket_ssh_auth,
                    sled.sled_id,
                )?;
            }
            if let Some(config) = sled
                .last_reconciliation
                .as_ref()
                .map(|inv| &inv.last_reconciled_config)
            {
                Self::insert(
                    &mut by_generation,
                    &config.wicket_ssh_auth,
                    sled.sled_id,
                )?;
            }
            match &sled.reconciler_status {
                ConfigReconcilerInventoryStatus::NotYetRun
                | ConfigReconcilerInventoryStatus::Idle {
                    completed_at: _,
                    ran_for: _,
                } => (),
                ConfigReconcilerInventoryStatus::Running {
                    config,
                    started_at: _,
                    running_for: _,
                } => {
                    Self::insert(
                        &mut by_generation,
                        &config.wicket_ssh_auth,
                        sled.sled_id,
                    )?;
                }
            }
        }
        Ok(Self { by_generation })
    }

    fn insert(
        by_generation: &mut BTreeMap<WicketSshAuthGeneration, WicketSshAuthRef>,
        auth: &SaWicketSshAuth,
        referenced_by: SledUuid,
    ) -> Result<(), WicketSshAuthRefError> {
        match by_generation.entry(auth.generation) {
            btree_map::Entry::Vacant(entry) => {
                entry.insert(WicketSshAuthRef {
                    auth: auth.clone(),
                    referenced_by,
                });
                Ok(())
            }
            btree_map::Entry::Occupied(entry) => {
                if entry.get().auth == *auth {
                    Ok(())
                } else {
                    Err(WicketSshAuthRefError::Inconsistent {
                        generation: auth.generation,
                        first: entry.get().referenced_by,
                        second: referenced_by,
                    })
                }
            }
        }
    }
}

// None of these errors should be reachable in practice, unless something has
// gone very far off the rails: wicket SSH auth generations are immutable (which
// should eliminate `ContentsDiffer` and `Inconsistent`), and
// blueprints/inventory collections can only report generations they've been
// told about (which should eliminate `Missing`).
#[derive(Debug, thiserror::Error)]
pub(crate) enum WicketSshAuthRefError {
    #[error(
        "wicket SSH auth generation {generation} (referenced by sled \
         {referenced_by}) does not exist"
    )]
    Missing { generation: WicketSshAuthGeneration, referenced_by: SledUuid },

    #[error(
        "wicket SSH auth generation {generation} (referenced by sled \
         {referenced_by}) has different contents than the stored setting \
         for that generation"
    )]
    ContentsDiffer {
        generation: WicketSshAuthGeneration,
        referenced_by: SledUuid,
    },

    #[error(
        "wicket SSH auth generation {generation} has different contents as \
         referenced by sleds {first} and {second}"
    )]
    Inconsistent {
        generation: WicketSshAuthGeneration,
        first: SledUuid,
        second: SledUuid,
    },
}

impl From<WicketSshAuthRefError> for Error {
    fn from(err: WicketSshAuthRefError) -> Self {
        Error::internal_error(InlineErrorChain::new(&err).to_string())
    }
}

impl DataStore {
    /// Insert the initial wicket SSH auth setting (generation 1,
    /// unauthenticated) if it does not already exist.
    ///
    /// RSS initializes every sled to "generation 1, unauthenticated", and this
    /// method is called by Nexus's startup db population code to ensure it
    /// always exists. Subsequent generations are written in response to
    /// operator requests to apply new settings.
    pub async fn load_builtin_wicket_ssh_auth(
        &self,
        opctx: &OpContext,
    ) -> Result<(), Error> {
        use nexus_db_schema::schema::wicket_ssh_auth::dsl;

        opctx.authorize(authz::Action::Modify, &authz::DATABASE).await?;

        let row = DbWicketSshAuth::initial();
        diesel::insert_into(dsl::wicket_ssh_auth)
            .values(row)
            .on_conflict(dsl::generation)
            .do_nothing()
            .execute_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    /// Insert the operator-provided wicket SSH auth setting, choosing the next
    /// available generation number.
    ///
    /// This API does not guard against dueling operators; multiple concurrent
    /// calls to this function may all succeed, each picking a distinct
    /// generation number, with the highest-valued generation ending up as the
    /// latest setting.
    pub async fn wicket_ssh_auth_insert(
        &self,
        opctx: &OpContext,
        params: WicketSshAuthCreate,
    ) -> Result<WicketSshAuth, Error> {
        use nexus_db_schema::schema::wicket_ssh_auth::dsl as auth_dsl;
        use nexus_db_schema::schema::wicket_ssh_auth_key::dsl as key_dsl;

        opctx.authorize(authz::Action::Modify, &authz::WICKET_SSH_AUTH).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        let err = OptionalError::new();
        self.transaction_retry_wrapper("wicket_ssh_auth_insert")
            .transaction(&conn, |conn| {
                let params = params.clone();
                let err = err.clone();
                async move {
                    // Read the latest generation present in the table; we'll
                    // create the new record at that generation plus 1. (This
                    // doesn't prevent dueling administrators, but it doesn't
                    // seem worth it to complicate the API to deal with that for
                    // something so rarely-used.)
                    let latest_gen =
                        Self::wicket_ssh_auth_latest_generation_on_connection(
                            &conn,
                        )
                        .await?;
                    let generation = latest_gen.next();

                    let (auth_to_insert, keys_to_insert) =
                        DbWicketSshAuth::new(params, generation);

                    // Insert all the keys...
                    if !keys_to_insert.is_empty() {
                        diesel::insert_into(key_dsl::wicket_ssh_auth_key)
                            .values(keys_to_insert)
                            .execute_async(&conn)
                            .await?;
                    }

                    // ... and the top-level metadata row.
                    diesel::insert_into(auth_dsl::wicket_ssh_auth)
                        .values(auth_to_insert)
                        .execute_async(&conn)
                        .await?;

                    // Read back the settings we just wrote; this ensures we
                    // return the same thing a caller trying to read this same
                    // generation would see (e.g., key ordering).
                    match self
                        .wicket_ssh_auth_read_optional_on_connection(
                            &conn, generation,
                        )
                        .await?
                    {
                        Some(inserted) => Ok(inserted),
                        None => Err(err.bail(Error::internal_error(format!(
                            "failed to read back wicket SSH auth setting we \
                             just inserted (generation {generation})"
                        )))),
                    }
                }
            })
            .await
            .map_err(|e| match err.take() {
                Some(err) => err,
                None => public_error_from_diesel(e, ErrorHandler::Server),
            })
    }

    // Helper to read the latest generation recorded in `wicket_ssh_auth`.
    async fn wicket_ssh_auth_latest_generation_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
    ) -> Result<WicketSshAuthGeneration, DieselError> {
        use nexus_db_schema::schema::wicket_ssh_auth::dsl;

        let latest_gen: DbTypedGeneration<WicketSshAuthGenerationKind> =
            dsl::wicket_ssh_auth
                .select(dsl::generation)
                .order_by(dsl::generation.desc())
                .limit(1)
                .first_async(conn)
                .await?;
        Ok(latest_gen.into())
    }

    /// Check that every generation in `refs` exists in the database with
    /// exactly the contents recorded in `refs`.
    ///
    /// Blueprints and inventory collections do not store wicket SSH auth
    /// settings themselves; they store only a generation number and rely on the
    /// `wicket_ssh_auth*` tables to rehydrate the full setting on read. To
    /// avoid inserting a collection/blueprint that can't be read back, the
    /// inserts must call this method (inside the transaction performing the
    /// insert) to ensure they're storing references to a wicket SSH auth
    /// generation that actually exists with the expected contents.
    pub(crate) async fn wicket_ssh_auth_validate_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        refs: &WicketSshAuthRefs,
    ) -> Result<(), TransactionError<WicketSshAuthRefError>> {
        for (&generation, expected) in &refs.by_generation {
            let Some(stored) = self
                .wicket_ssh_auth_read_optional_on_connection(conn, generation)
                .await?
            else {
                return Err(TransactionError::CustomError(
                    WicketSshAuthRefError::Missing {
                        generation,
                        referenced_by: expected.referenced_by,
                    },
                ));
            };
            if SaWicketSshAuth::from(stored) != expected.auth {
                return Err(TransactionError::CustomError(
                    WicketSshAuthRefError::ContentsDiffer {
                        generation,
                        referenced_by: expected.referenced_by,
                    },
                ));
            }
        }
        Ok(())
    }

    /// Read the full wicket SSH auth setting for `generation`.
    ///
    /// Fails if `generation` refers to a generation that doesn't exist.
    pub async fn wicket_ssh_auth_read(
        &self,
        opctx: &OpContext,
        generation: WicketSshAuthGenerationDescription,
    ) -> Result<WicketSshAuth, Error> {
        opctx.authorize(authz::Action::Read, &authz::WICKET_SSH_AUTH).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        // Read the latest generation, then we'll use that to look up the full
        // setting. These do not need to be in the same transaction: wicket SSH
        // auth settings are immutable, so once we've read the latest
        // generation, we can (separately) read the setting associated with it.
        let generation = match generation {
            WicketSshAuthGenerationDescription::Latest => {
                Self::wicket_ssh_auth_latest_generation_on_connection(&conn)
                    .await
                    .map_err(|e| {
                        public_error_from_diesel(e, ErrorHandler::Server)
                    })?
            }
            WicketSshAuthGenerationDescription::Specific(generation) => {
                generation
            }
        };

        self.wicket_ssh_auth_read_on_connection(&conn, generation).await
    }

    // Helper that calls `wicket_ssh_auth_read_optional_on_connection()` and
    // converts `None` to an error. Assumes the caller has already performed the
    // necessary authz check to acquire `conn`.
    async fn wicket_ssh_auth_read_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        generation: WicketSshAuthGeneration,
    ) -> Result<WicketSshAuth, Error> {
        self.wicket_ssh_auth_read_optional_on_connection(&conn, generation)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?
            .ok_or_else(|| {
                Error::non_resourcetype_not_found(&format!(
                    "wicket SSH auth generation {generation} does not exist"
                ))
            })
    }

    /// Read the full wicket SSH auth setting for `generation`, or `None` if
    /// that generation does not exist.
    pub(crate) async fn wicket_ssh_auth_read_optional_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        generation: WicketSshAuthGeneration,
    ) -> Result<Option<WicketSshAuth>, DieselError> {
        use nexus_db_schema::schema::wicket_ssh_auth::dsl as auth_dsl;
        use nexus_db_schema::schema::wicket_ssh_auth_key::dsl as key_dsl;

        let generation = to_db_typed_generation(generation);
        let Some(db_auth) = auth_dsl::wicket_ssh_auth
            .filter(auth_dsl::generation.eq(generation))
            .select(DbWicketSshAuth::as_select())
            .first_async(conn)
            .await
            .optional()?
        else {
            return Ok(None);
        };

        let mut wicket_ssh_auth =
            db_auth.to_wicket_ssh_auth_without_operator_keys();
        match &mut wicket_ssh_auth.kind {
            WicketSshAuthKind::Unauthenticated => {
                // nothing to do - fall through and return as-is
            }
            WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys: _,
            } => {
                // We need to query the `wicket_ssh_auth_key` table to fill in
                // `authorized_keys`.
                //
                // Pagination here is a little silly; we never expect to need to
                // fetch more than one batch. But it's easy enough to do
                // defensively anyway.
                let mut paginator = Paginator::new(
                    SQL_BATCH_SIZE,
                    dropshot::PaginationOrder::Ascending,
                );
                while let Some(p) = paginator.next() {
                    let batch = paginated(
                        key_dsl::wicket_ssh_auth_key,
                        key_dsl::authorized_key,
                        &p.current_pagparams(),
                    )
                    .filter(key_dsl::generation.eq(generation))
                    .select(DbWicketSshAuthKey::as_select())
                    .load_async(conn)
                    .await?;
                    paginator = p
                        .found_batch(&batch, &|row: &DbWicketSshAuthKey| {
                            row.authorized_key.clone()
                        });
                    for row in batch {
                        authorized_keys.push(row.into());
                    }
                }
            }
        }

        Ok(Some(wicket_ssh_auth))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::pub_test_utils::TestDatabase;
    use assert_matches::assert_matches;
    use nexus_auth::authn;
    use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthKindCreate;
    use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthorizedKey;
    use nexus_types::external_api::wicket_ssh_auth::WicketSshKey;
    use nexus_types::external_api::wicket_ssh_auth::WicketSshKeyCreate;
    use omicron_test_utils::dev;
    use std::sync::Arc;
    use std::sync::LazyLock;

    // The Nexus API type `WicketSshAuthorizedKey` used for inserting wicket SSH
    // auth settings requires keys to be parseable and valid algorithms. These
    // public keys were generated via `ssh-keygen -t ed25519 -N '' -C ''` and
    // the private keys were discarded.
    static TEST_KEY_1: LazyLock<WicketSshAuthorizedKey> = LazyLock::new(|| {
        "ssh-ed25519 \
         AAAAC3NzaC1lZDI1NTE5AAAAICwsTCxE5MlxdZcgkvr5J18hQ7ZYIp8UXyozCdsmT9aV"
            .to_string()
            .try_into()
            .expect("public key is valid")
    });
    static TEST_KEY_2: LazyLock<WicketSshAuthorizedKey> = LazyLock::new(|| {
        "ssh-ed25519 \
         AAAAC3NzaC1lZDI1NTE5AAAAIDGiUgLjX0nF+WGTZ/gR7yvKe2k6TMYLhOoIISEPBRtm"
            .to_string()
            .try_into()
            .expect("public key is valid")
    });
    static TEST_KEY_3: LazyLock<WicketSshAuthorizedKey> = LazyLock::new(|| {
        "ssh-ed25519 \
         AAAAC3NzaC1lZDI1NTE5AAAAINRjOlJBw//Dck47U6EBzmX6rmayvZFuxVeT/Xh7k3zx"
            .to_string()
            .try_into()
            .expect("public key is valid")
    });

    fn public_keys(
        keys: &[&WicketSshAuthorizedKey],
        allow_support_keys: bool,
    ) -> WicketSshAuthCreate {
        WicketSshAuthCreate {
            description: "test keys".into(),
            kind: WicketSshAuthKindCreate::PublicKeys {
                authorized_keys: keys
                    .iter()
                    .enumerate()
                    .map(|(i, &k)| WicketSshKeyCreate {
                        key: k.clone(),
                        description: format!("test key {i}"),
                    })
                    .collect::<Vec<_>>()
                    .try_into()
                    .expect("test key set is valid"),
                allow_support_keys,
            },
        }
    }

    #[tokio::test]
    async fn test_wicket_ssh_auth_read() {
        let logctx = dev::test_setup_log("test_wicket_ssh_auth_read");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let read = |generation| async move {
            datastore.wicket_ssh_auth_read(opctx, generation).await
        };
        let write = |params| async move {
            datastore.wicket_ssh_auth_insert(opctx, params).await.unwrap()
        };

        // Before we add anything, the only setting is the initial one; we can
        // read it either via `Latest` or `Specific(1)`.
        assert_eq!(
            SaWicketSshAuth::from(
                read(WicketSshAuthGenerationDescription::Latest).await.unwrap()
            ),
            SaWicketSshAuth::initial(),
        );
        assert_eq!(
            SaWicketSshAuth::from(
                read(WicketSshAuthGenerationDescription::Specific(
                    WicketSshAuthGeneration::new()
                ))
                .await
                .unwrap()
            ),
            SaWicketSshAuth::initial(),
        );

        // Insert three more settings; they'll be assigned subsequent
        // generations.
        let gen2 = write(public_keys(&[&TEST_KEY_1, &TEST_KEY_2], false)).await;
        let gen3 = write(public_keys(&[], true)).await;
        let gen4 = write(public_keys(&[&TEST_KEY_3], true)).await;

        assert_eq!(gen2.generation, WicketSshAuthGeneration::new().next());
        assert_eq!(gen3.generation, gen2.generation.next());
        assert_eq!(gen4.generation, gen3.generation.next());

        for expected in [&gen2, &gen3, &gen4] {
            let found = read(WicketSshAuthGenerationDescription::Specific(
                expected.generation,
            ))
            .await
            .unwrap();
            assert_eq!(found, *expected);
        }
        assert_eq!(
            read(WicketSshAuthGenerationDescription::Latest).await.unwrap(),
            gen4,
        );

        // A generation that doesn't exist produces a "not found".
        let err = read(WicketSshAuthGenerationDescription::Specific(5.into()))
            .await
            .unwrap_err();
        assert_matches!(err, Error::NotFound { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // This is a silly amount of keys (and Nexus will presumably put a cap on it
    // much lower than `SQL_BATCH_SIZE`). But it costs us very little to
    // paginate, so smoke test that we've done that correctly.
    #[tokio::test]
    async fn test_wicket_ssh_auth_read_paginates_keys() {
        let logctx =
            dev::test_setup_log("test_wicket_ssh_auth_read_paginates_keys");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let key_with_comment =
            |i: usize| format!("{} testkey-{i:05}", TEST_KEY_1.as_str());

        let nkeys = usize::try_from(SQL_BATCH_SIZE.get()).unwrap() + 1;

        // Start with a small set of keys (which is allowed by the Nexus API
        // type)...
        let authorized_keys: Vec<WicketSshAuthorizedKey> = (0..5)
            .map(|i| {
                key_with_comment(i)
                    .try_into()
                    .expect("public key is still valid after appending comment")
            })
            .collect();
        let authorized_keys: Vec<&WicketSshAuthorizedKey> =
            authorized_keys.iter().collect();
        let mut auth = datastore
            .wicket_ssh_auth_insert(opctx, public_keys(&authorized_keys, false))
            .await
            .unwrap();

        // ... then append a bunch more keys directly to the db, bypassing the
        // Nexus type's limit enforcement.
        let mut more_db_keys: Vec<DbWicketSshAuthKey> = Vec::new();
        for i in 5..nkeys {
            let key = key_with_comment(i);
            let description = format!("test key {i}");
            match &mut auth.kind {
                WicketSshAuthKind::Unauthenticated => unreachable!(),
                WicketSshAuthKind::PublicKeys { authorized_keys, .. } => {
                    authorized_keys.push(WicketSshKey {
                        key: key.clone(),
                        description: description.clone(),
                    });
                }
            }
            more_db_keys.push(DbWicketSshAuthKey {
                generation: auth.generation.into(),
                authorized_key: key,
                description,
            });
        }
        {
            use nexus_db_schema::schema::wicket_ssh_auth_key::dsl as key_dsl;
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            diesel::insert_into(key_dsl::wicket_ssh_auth_key)
                .values(more_db_keys)
                .execute_async(&*conn)
                .await
                .expect("inserting more keys should succeed");
        }

        // Read the entire set back from the db; we should get the complete set
        // (ordered by key string, which in this case is the same order in which
        // we constructed them).
        let found = datastore
            .wicket_ssh_auth_read(
                opctx,
                WicketSshAuthGenerationDescription::Specific(auth.generation),
            )
            .await
            .unwrap();
        assert_eq!(found, auth);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_wicket_ssh_auth_validate_contents() {
        let logctx =
            dev::test_setup_log("test_wicket_ssh_auth_validate_contents");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let stored = datastore
            .wicket_ssh_auth_insert(opctx, public_keys(&[&TEST_KEY_1], false))
            .await
            .expect("inserted test setting");

        let validate = |auths: Vec<SaWicketSshAuth>| {
            let conn = &conn;
            async move {
                let mut by_generation = BTreeMap::new();
                for auth in &auths {
                    WicketSshAuthRefs::insert(
                        &mut by_generation,
                        auth,
                        SledUuid::new_v4(),
                    )
                    .expect("refs are self-consistent");
                }
                datastore
                    .wicket_ssh_auth_validate_on_connection(
                        conn,
                        &WicketSshAuthRefs { by_generation },
                    )
                    .await
            }
        };

        validate(vec![SaWicketSshAuth::initial(), stored.clone().into()])
            .await
            .expect("matching contents should validate");

        // Same generation but a different `kind` (either a different variant
        // entirely, or the same variant but different `keys` or
        // `allow_support_keys`) should fail validation.
        for bad_kind in [
            public_keys(&[&TEST_KEY_1, &TEST_KEY_2], false).kind,
            public_keys(&[&TEST_KEY_2], false).kind,
            public_keys(&[], false).kind,
            public_keys(&[&TEST_KEY_1], true).kind,
            WicketSshAuthKindCreate::Unauthenticated,
        ] {
            let mut bad = stored.clone();
            bad.kind = bad_kind.into();
            let err =
                validate(vec![SaWicketSshAuth::initial(), bad.clone().into()])
                    .await
                    .expect_err("differing contents should not validate");
            assert_matches!(
                err,
                TransactionError::CustomError(
                    WicketSshAuthRefError::ContentsDiffer { generation, .. }
                ) if generation == bad.generation,
                "unexpected error for {bad:?}"
            );
        }

        // A generation that doesn't exist in the db should also fail validation.
        let mut missing = stored.clone();
        missing.generation = 9.into();
        let err = validate(vec![stored.clone().into(), missing.clone().into()])
            .await
            .expect_err("missing generation should not validate");
        assert_matches!(
            err,
            TransactionError::CustomError(WicketSshAuthRefError::Missing {
                generation,
                ..
            }) if generation == missing.generation
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_load_builtin_wicket_ssh_auth_idempotent() {
        let logctx =
            dev::test_setup_log("test_load_builtin_wicket_ssh_auth_idempotent");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // new_with_datastore() populates the datastore just like Nexus, so
        // `load_builtin_wicket_ssh_auth()` has already run; the initial setting
        // should already exist.
        let latest = datastore
            .wicket_ssh_auth_read(
                opctx,
                WicketSshAuthGenerationDescription::Latest,
            )
            .await
            .unwrap();
        assert_eq!(SaWicketSshAuth::from(latest), SaWicketSshAuth::initial());

        // Confirm we can run it again without error, and that it doesn't insert
        // any new generations. (We have to construct an opctx that's valid; the
        // default test opctx won't pass `load_builtin_wicket_ssh_auth()`'s
        // authz check.)
        let populate_opctx = OpContext::for_background(
            logctx.log.clone(),
            Arc::new(authz::Authz::new(&logctx.log)),
            authn::Context::internal_db_init(),
            Arc::clone(datastore) as Arc<_>,
        );
        for _ in 0..2 {
            datastore
                .load_builtin_wicket_ssh_auth(&populate_opctx)
                .await
                .expect("loaded builtin wicket SSH auth");
        }

        let latest = datastore
            .wicket_ssh_auth_read(
                opctx,
                WicketSshAuthGenerationDescription::Latest,
            )
            .await
            .unwrap();
        assert_eq!(SaWicketSshAuth::from(latest), SaWicketSshAuth::initial());
        let err = datastore
            .wicket_ssh_auth_read(
                opctx,
                WicketSshAuthGenerationDescription::Specific(2.into()),
            )
            .await
            .unwrap_err();
        assert_matches!(err, Error::NotFound { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
