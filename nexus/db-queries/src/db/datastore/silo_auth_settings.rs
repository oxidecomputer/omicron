// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::DataStore;
use crate::authz;
use crate::context::OpContext;
use crate::db::identity::Resource;
use crate::db::model::to_db_typed_uuid;
use crate::db::pagination::paginated;
use async_bb8_diesel::AsyncRunQueryDsl;
use diesel::prelude::*;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_fixed_data::silo::INTERNAL_SILO;
use nexus_db_lookup::DbConnection;
use nexus_db_model::SiloAuthSettings;
use nexus_db_model::SiloAuthSettingsUpdate;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::UpdateResult;
use uuid::Uuid;

// Directly modeled on settings query functions.

impl DataStore {
    /// Creates new settings for a silo. This is grouped with silo creation
    /// and shouldn't be called outside of that flow.
    ///
    /// An authz check _cannot_ be performed here because the authz initialization
    /// isn't complete and will lead to a db deadlock.
    ///
    /// See <https://github.com/oxidecomputer/omicron/blob/07eb7dafc20e35e44edf429fcbb759cbb33edd5f/nexus/db-queries/src/db/datastore/rack.rs#L407-L410>
    pub async fn silo_auth_settings_create(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        authz_silo: &authz::Silo,
        settings: SiloAuthSettings,
    ) -> Result<(), Error> {
        let silo_id = authz_silo.id();
        use nexus_db_schema::schema::silo_auth_settings;

        diesel::insert_into(silo_auth_settings::table)
            .values(settings)
            .execute_async(conn)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::Conflict(
                        ResourceType::SiloAuthSettings,
                        &silo_id.to_string(),
                    ),
                )
            })
            .map(|_| ())
    }

    pub(crate) async fn silo_auth_settings_delete(
        &self,
        opctx: &OpContext,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        authz_silo: &authz::Silo,
    ) -> DeleteResult {
        // Given that the settings right now are somewhat of an extension of the
        // Silo we just check for delete permission on the silo itself.
        opctx.authorize(authz::Action::Delete, authz_silo).await?;

        use nexus_db_schema::schema::silo_auth_settings;
        diesel::delete(silo_auth_settings::table)
            .filter(
                silo_auth_settings::silo_id
                    .eq(to_db_typed_uuid(authz_silo.id())),
            )
            .execute_async(conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    pub async fn silo_auth_settings_update(
        &self,
        opctx: &OpContext,
        authz_silo: &authz::Silo,
        updates: SiloAuthSettingsUpdate,
    ) -> UpdateResult<SiloAuthSettings> {
        opctx.authorize(authz::Action::Modify, authz_silo).await?;
        use nexus_db_schema::schema::silo_auth_settings::dsl;
        let silo_id = authz_silo.id();
        diesel::update(dsl::silo_auth_settings)
            .filter(dsl::silo_id.eq(to_db_typed_uuid(silo_id)))
            .set(updates)
            .returning(SiloAuthSettings::as_returning())
            .get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::Conflict(
                        ResourceType::SiloAuthSettings,
                        &silo_id.to_string(),
                    ),
                )
            })
    }

    pub async fn silo_auth_settings_list_by_id(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> Result<Vec<SiloAuthSettings>, Error> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;

        use nexus_db_schema::schema::silo_auth_settings::dsl;
        paginated(dsl::silo_auth_settings, dsl::silo_id, pagparams)
            .filter(dsl::silo_id.ne(to_db_typed_uuid(INTERNAL_SILO.id())))
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    pub async fn silo_auth_settings_view(
        &self,
        opctx: &OpContext,
        authz_silo: &authz::Silo,
    ) -> Result<SiloAuthSettings, Error> {
        // Works for everyone when making a token because everyone can read
        // their own silo. Operators looking at silo settings will have silo
        // read on all silos.
        opctx.authorize(authz::Action::Read, authz_silo).await?;

        use nexus_db_schema::schema::silo_auth_settings::dsl;
        dsl::silo_auth_settings
            .filter(dsl::silo_id.eq(to_db_typed_uuid(authz_silo.id())))
            .first_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }
}
