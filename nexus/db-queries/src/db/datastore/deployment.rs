// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::DataStore;
use crate::authz;
use crate::authz::ApiResource;
use crate::context::OpContext;
use crate::db::datastore::SQL_BATCH_SIZE;
use crate::db::datastore::wicket_ssh_auth::WicketSshAuthRefError;
use crate::db::datastore::wicket_ssh_auth::WicketSshAuthRefs;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use crate::db::pagination::paginated_multicolumn;
use crate::db::queries::ALLOW_FULL_TABLE_SCAN_SQL;
use crate::db::raw_query_builder::QueryBuilder;
use crate::db::raw_query_builder::TypedSqlQuery;
use anyhow::Context;
use async_bb8_diesel::AsyncRunQueryDsl;
use async_bb8_diesel::AsyncSimpleConnection;
use chrono::DateTime;
use chrono::Utc;
use clickhouse_admin_types::keeper::KeeperId;
use clickhouse_admin_types::server::ServerId;
use core::future::Future;
use core::pin::Pin;
use diesel::ExpressionMethods;
use diesel::Insertable;
use diesel::IntoSql;
use diesel::JoinOnDsl;
use diesel::NullableExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::Table;
use diesel::expression::SelectableHelper;
use diesel::result::DatabaseErrorKind;
use diesel::result::Error as DieselError;
use diesel::sql_types;
use diesel::sql_types::Nullable;
use futures::FutureExt;
use iddqd::IdOrdMap;
use ipnetwork::Ipv6Network;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_model::ArtifactHash;
use nexus_db_model::Blueprint as DbBlueprint;
use nexus_db_model::BpClickhouseClusterConfig;
use nexus_db_model::BpClickhouseKeeperZoneIdToNodeId;
use nexus_db_model::BpClickhouseServerZoneIdToNodeId;
use nexus_db_model::BpOmicronDataset;
use nexus_db_model::BpOmicronPhysicalDisk;
use nexus_db_model::BpOmicronZone;
use nexus_db_model::BpOmicronZoneExternalIp;
use nexus_db_model::BpOmicronZoneNic;
use nexus_db_model::BpOximeterReadPolicy;
use nexus_db_model::BpPendingMgsUpdateComponent;
use nexus_db_model::BpPendingMgsUpdateHostPhase1;
use nexus_db_model::BpPendingMgsUpdateRot;
use nexus_db_model::BpPendingMgsUpdateRotBootloader;
use nexus_db_model::BpPendingMgsUpdateSp;
use nexus_db_model::BpSingleMeasurement;
use nexus_db_model::BpSledMetadata;
use nexus_db_model::BpTarget;
use nexus_db_model::DbArtifactVersion;
use nexus_db_model::DbBpSledMeasurements;
use nexus_db_model::DbTypedUuid;
use nexus_db_model::DebugLogBlueprintPlanning;
use nexus_db_model::HwBaseboardId;
use nexus_db_model::HwM2Slot;
use nexus_db_model::HwRotSlot;
use nexus_db_model::Ipv6Addr;
use nexus_db_model::SpMgsSlot;
use nexus_db_model::SpType;
use nexus_db_model::SqlU16;
use nexus_db_model::SqlU32;
use nexus_db_model::TufArtifactFile;
use nexus_db_model::to_db_typed_uuid;
use nexus_db_schema::enums::HwM2SlotEnum;
use nexus_db_schema::enums::HwRotSlotEnum;
use nexus_db_schema::enums::SpTypeEnum;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::BlueprintArtifactMeasurements;
use nexus_types::deployment::BlueprintExpungedZoneAccessReason;
use nexus_types::deployment::BlueprintMeasurements;
use nexus_types::deployment::BlueprintMetadata;
use nexus_types::deployment::BlueprintSingleMeasurement;
use nexus_types::deployment::BlueprintSledConfig;
use nexus_types::deployment::BlueprintSource;
use nexus_types::deployment::BlueprintTarget;
use nexus_types::deployment::ClickhouseClusterConfig;
use nexus_types::deployment::CockroachDbPreserveDowngrade;
use nexus_types::deployment::ExpectedVersion;
use nexus_types::deployment::LastAllocatedSubnetIpOffset;
use nexus_types::deployment::OximeterReadMode;
use nexus_types::deployment::PendingMgsUpdate;
use nexus_types::deployment::PendingMgsUpdateDetails;
use nexus_types::deployment::PendingMgsUpdateHostPhase1Details;
use nexus_types::deployment::PendingMgsUpdateRotBootloaderDetails;
use nexus_types::deployment::PendingMgsUpdateRotDetails;
use nexus_types::deployment::PendingMgsUpdateSpDetails;
use nexus_types::deployment::PendingMgsUpdates;
use nexus_types::deployment::ZoneRunningStatus;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::Error;
use omicron_common::api::external::InternalContext;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::ResourceType;
use omicron_common::bail_unless;
use omicron_generation_kinds::Generation;
use omicron_generation_kinds::WicketSshAuthGeneration;
use omicron_uuid_kinds::BlueprintKind;
use omicron_uuid_kinds::BlueprintUuid;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::TypedUuid;
use sled_agent_types::inventory::WicketSshAuth;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::btree_map;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

mod external_networking;

pub use external_networking::ExternalServiceNetworkingConfig;

impl DataStore {
    /// List blueprints
    pub async fn blueprints_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<BlueprintMetadata> {
        use nexus_db_schema::schema::blueprint;

        opctx
            .authorize(authz::Action::ListChildren, &authz::BLUEPRINT_CONFIG)
            .await?;

        let blueprints = paginated(blueprint::table, blueprint::id, pagparams)
            .select(DbBlueprint::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        blueprints.into_iter().map(BlueprintMetadata::try_from).collect()
    }

    /// Store a complete blueprint into the database
    pub async fn blueprint_insert(
        &self,
        opctx: &OpContext,
        blueprint: &Blueprint,
    ) -> Result<(), Error> {
        let conn = self.pool_connection_authorized(opctx).await?;
        self.blueprint_insert_on_connection(&conn, opctx, blueprint).await
    }

    /// Creates a transaction iff the current blueprint is "bp_id".
    ///
    /// - The transaction is retryable and named "name"
    /// - The "bp_id" value is checked as the first operation within the
    /// transaction.
    /// - If "bp_id" is still the current target, then "f" is called,
    /// within a transactional context.
    pub async fn transaction_if_current_blueprint_is<Func, R>(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        name: &'static str,
        opctx: &OpContext,
        bp_id: BlueprintUuid,
        f: Func,
    ) -> Result<R, Error>
    where
        Func: for<'t> Fn(
                &'t async_bb8_diesel::Connection<DbConnection>,
            ) -> Pin<
                Box<
                    dyn Future<Output = Result<R, TransactionError<Error>>>
                        + Send
                        + 't,
                >,
            > + Send
            + Sync
            + Clone,
        R: Send + 'static,
    {
        let err = OptionalError::new();
        let r = self
            .transaction_retry_wrapper(name)
            .transaction(&conn, |conn| {
                let err = err.clone();
                let f = f.clone();
                async move {
                    // Bail if `bp_id` is no longer the target
                    let target =
                        Self::blueprint_target_get_current_on_connection(
                            &conn, opctx,
                        )
                        .await
                        .map_err(|txn_error| txn_error.into_diesel(&err))?;
                    if target.target_id != bp_id {
                        return Err(err.bail(
                            Error::invalid_request(format!(
                                "blueprint target has changed from {} -> {}",
                                bp_id, target.target_id
                            ))
                            .into(),
                        ));
                    }

                    // Otherwise, perform our actual operation
                    f(&conn)
                        .await
                        .map_err(|txn_error| txn_error.into_diesel(&err))
                }
                .boxed()
            })
            .await
            .map_err(|e| match err.take() {
                Some(txn_error) => txn_error.into_public_ignore_retries(),
                None => public_error_from_diesel(e, ErrorHandler::Server),
            })?;
        Ok(r)
    }

    /// Variant of [Self::blueprint_insert] which may be called from a
    /// transaction context.
    pub(crate) async fn blueprint_insert_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
        blueprint: &Blueprint,
    ) -> Result<(), Error> {
        opctx
            .authorize(authz::Action::Modify, &authz::BLUEPRINT_CONFIG)
            .await?;

        // In the database, the blueprint is represented essentially as a tree
        // rooted at a `blueprint` row.  Other nodes in the tree point
        // back at the `blueprint` via `blueprint_id`.
        //
        // It's helpful to assemble some values before entering the transaction
        // so that we can produce the `Error` type that we want here.
        let row_blueprint = DbBlueprint::from(blueprint);
        let blueprint_id = BlueprintUuid::from(row_blueprint.id);

        // We only store the generation of each sled's wicket SSH auth setting;
        // reading the blueprint back rehydrates it from the `wicket_ssh_auth*`
        // tables. Collect the distinct settings this blueprint references so
        // we can confirm (via `wicket_ssh_auth_validate_on_connection()` inside
        // the transaction below) that each one exists with exactly these
        // contents.
        let wicket_ssh_auth_refs =
            WicketSshAuthRefs::from_blueprint(&blueprint).map_err(|e| {
                Error::from(e).internal_context(format!(
                    "inserting blueprint {blueprint_id}"
                ))
            })?;

        let sled_metadatas = blueprint
            .sleds
            .iter()
            .map(|(&sled_id, sled)| {
                let BlueprintSledConfig {
                    state,
                    subnet,
                    last_allocated_ip_subnet_offset,
                    sled_agent_generation,
                    remove_mupdate_override,
                    host_phase_2,
                    measurements,
                    update_disposition,
                    wicket_ssh_auth,
                    // These are not part of `BpSledMetadata`; we peel them out
                    // and store them in separate tables below.
                    disks: _,
                    datasets: _,
                    zones: _,
                } = sled;

                let (
                    update_disposition_generation,
                    update_availability,
                    update_disruption_policy,
                ) = BpSledMetadata::update_disposition_columns(
                    *update_disposition,
                );
                BpSledMetadata {
                    blueprint_id: blueprint_id.into(),
                    sled_id: sled_id.into(),
                    sled_state: (*state).into(),
                    update_disposition_generation,
                    update_availability,
                    update_disruption_policy,
                    sled_agent_generation: (*sled_agent_generation).into(),
                    remove_mupdate_override: remove_mupdate_override
                        .map(|id| id.into()),
                    host_phase_2_desired_slot_a: host_phase_2
                        .slot_a
                        .artifact_hash()
                        .map(ArtifactHash),
                    host_phase_2_desired_slot_b: host_phase_2
                        .slot_b
                        .artifact_hash()
                        .map(ArtifactHash),
                    subnet: Ipv6Network::from(*subnet).into(),
                    last_allocated_ip_subnet_offset:
                        last_allocated_ip_subnet_offset.into_u16().into(),
                    measurements: measurements.into(),
                    wicket_ssh_auth_generation: wicket_ssh_auth
                        .generation
                        .into(),
                }
            })
            .collect::<Vec<_>>();

        let measurements = blueprint
            .sleds
            .iter()
            .flat_map(|(sled_id, sled)| {
                sled.measurements.iter().map(move |measurement| {
                    BpSingleMeasurement::new(
                        blueprint_id,
                        *sled_id,
                        measurement,
                    )
                })
            })
            .collect::<Vec<_>>();

        let omicron_physical_disks = blueprint
            .sleds
            .iter()
            .flat_map(|(sled_id, sled)| {
                sled.disks.iter().map(move |disk| {
                    BpOmicronPhysicalDisk::new(blueprint_id, *sled_id, disk)
                })
            })
            .collect::<Vec<_>>();

        let omicron_datasets = blueprint
            .sleds
            .iter()
            .flat_map(|(sled_id, sled)| {
                sled.datasets.iter().map(move |dataset| {
                    BpOmicronDataset::new(blueprint_id, *sled_id, dataset)
                })
            })
            .collect::<Vec<_>>();

        let omicron_zones = blueprint
            .sleds
            .iter()
            .flat_map(|(sled_id, sled)| {
                sled.zones.iter().map(move |zone| {
                    BpOmicronZone::new(blueprint_id, *sled_id, zone)
                        .map_err(|e| Error::internal_error(&format!("{:#}", e)))
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let omicron_zone_nics = blueprint
            .sleds
            .values()
            .flat_map(|sled| {
                sled.zones.iter().filter_map(|zone| {
                    BpOmicronZoneNic::new(blueprint_id, zone)
                        .with_context(|| format!("zone {}", zone.id))
                        .map_err(|e| Error::internal_error(&format!("{:#}", e)))
                        .transpose()
                })
            })
            .collect::<Result<Vec<BpOmicronZoneNic>, _>>()?;
        let omicron_zone_external_ips = blueprint
            .sleds
            .values()
            .flat_map(|sled| {
                sled.zones.iter().flat_map(|zone| {
                    BpOmicronZoneExternalIp::for_zone(blueprint_id, zone)
                })
            })
            .collect::<Vec<BpOmicronZoneExternalIp>>();

        let clickhouse_tables: Option<(_, _, _)> = if let Some(config) =
            &blueprint.clickhouse_cluster_config
        {
            let mut keepers = vec![];
            for (zone_id, keeper_id) in &config.keepers {
                let keeper = BpClickhouseKeeperZoneIdToNodeId::new(
                    blueprint_id,
                    *zone_id,
                    *keeper_id,
                )
                .with_context(|| format!("zone {zone_id}, keeper {keeper_id}"))
                .map_err(|e| Error::internal_error(&format!("{:#}", e)))?;
                keepers.push(keeper)
            }

            let mut servers = vec![];
            for (zone_id, server_id) in &config.servers {
                let server = BpClickhouseServerZoneIdToNodeId::new(
                    blueprint_id,
                    *zone_id,
                    *server_id,
                )
                .with_context(|| format!("zone {zone_id}, server {server_id}"))
                .map_err(|e| Error::internal_error(&format!("{:#}", e)))?;
                servers.push(server);
            }

            let cluster_config =
                BpClickhouseClusterConfig::new(blueprint_id, config)
                    .map_err(|e| Error::internal_error(&format!("{:#}", e)))?;

            Some((cluster_config, keepers, servers))
        } else {
            None
        };

        let oximeter_read_policy = BpOximeterReadPolicy::new(
            blueprint_id,
            nexus_db_model::Generation(blueprint.oximeter_read_version),
            &blueprint.oximeter_read_mode,
        );

        // This implementation inserts all records associated with the
        // blueprint in one transaction.  This is required: we don't want
        // any planner or executor to see a half-inserted blueprint, nor do we
        // want to leave a partial blueprint around if we crash. However, it
        // does mean this is likely to be a big transaction and if that becomes
        // a problem we could break this up as long as we address those
        // problems.
        //
        // The SQL here is written so that it doesn't have to be an
        // *interactive* transaction.  That is, it should in principle be
        // possible to generate all this SQL up front and send it as one big
        // batch rather than making a bunch of round-trips to the database.
        // We'd do that if we had an interface for doing that with bound
        // parameters, etc.  See oxidecomputer/omicron#973.

        // The risk of a serialization error is possible here, but low,
        // as most of the operations should be insertions rather than in-place
        // modifications of existing tables.
        #[allow(clippy::disallowed_methods)]
        self.transaction_non_retry_wrapper("blueprint_insert")
            .transaction(&conn, |conn| async move {
                // Check that every wicket SSH auth generation we reference
                // is valid (see above).
                self.wicket_ssh_auth_validate_on_connection(
                    &conn,
                    &wicket_ssh_auth_refs,
                )
                .await?;

                // Insert the row for the blueprint.
                {
                    use nexus_db_schema::schema::blueprint::dsl;
                    let _: usize = diesel::insert_into(dsl::blueprint)
                        .values(row_blueprint)
                        .execute_async(&conn)
                        .await?;
                }

                // Insert all the sled states for this blueprint.
                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::bp_sled_metadata::dsl
                        as sled_metadata;

                    let _ =
                        diesel::insert_into(sled_metadata::bp_sled_metadata)
                            .values(sled_metadatas)
                            .execute_async(&conn)
                            .await?;
                }

                // Insert all measurements for this blueprint.
                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::bp_single_measurements::dsl
                        as single_measurement;
                    let _ = diesel::insert_into(
                        single_measurement::bp_single_measurements,
                    )
                    .values(measurements)
                    .execute_async(&conn)
                    .await?;
                }


                // Insert all physical disks for this blueprint.
                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::bp_omicron_physical_disk::dsl
                        as omicron_disk;
                    let _ = diesel::insert_into(
                        omicron_disk::bp_omicron_physical_disk,
                    )
                    .values(omicron_physical_disks)
                    .execute_async(&conn)
                    .await?;
                }

                // Insert all datasets for this blueprint.
                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::bp_omicron_dataset::dsl
                        as omicron_dataset;
                    let _ = diesel::insert_into(
                        omicron_dataset::bp_omicron_dataset,
                    )
                    .values(omicron_datasets)
                    .execute_async(&conn)
                    .await?;
                }

                // Insert all the Omicron zones for this blueprint.
                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::bp_omicron_zone::dsl
                        as omicron_zone;
                    let _ = diesel::insert_into(omicron_zone::bp_omicron_zone)
                        .values(omicron_zones)
                        .execute_async(&conn)
                        .await?;
                }

                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::bp_omicron_zone_nic::dsl
                        as omicron_zone_nic;
                    let _ = diesel::insert_into(
                        omicron_zone_nic::bp_omicron_zone_nic,
                    )
                    .values(omicron_zone_nics)
                    .execute_async(&conn)
                    .await?;
                }

                {
                    // Skip formatting this line to prevent rustfmt bailing out.
                    #[rustfmt::skip]
                    use nexus_db_schema::schema::
                        bp_omicron_zone_external_ip::dsl
                        as omicron_zone_external_ip;
                    let _ = diesel::insert_into(
                        omicron_zone_external_ip::bp_omicron_zone_external_ip,
                    )
                    .values(omicron_zone_external_ips)
                    .execute_async(&conn)
                    .await?;
                }

                // Insert all clickhouse cluster related tables if necessary
                if let Some((clickhouse_cluster_config, keepers, servers)) =
                    clickhouse_tables
                {
                    {
                        // Skip formatting this line to prevent rustfmt bailing
                        // out.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_clickhouse_cluster_config::dsl;
                        let _ = diesel::insert_into(
                            dsl::bp_clickhouse_cluster_config,
                        )
                        .values(clickhouse_cluster_config)
                        .execute_async(&conn)
                        .await?;
                    }
                    {
                        // Skip formatting this line to prevent rustfmt bailing
                        // out.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_clickhouse_keeper_zone_id_to_node_id::dsl;
                        let _ = diesel::insert_into(
                            dsl::bp_clickhouse_keeper_zone_id_to_node_id,
                        )
                        .values(keepers)
                        .execute_async(&conn)
                        .await?;
                    }
                    {
                        // Skip formatting this line to prevent rustfmt bailing
                        // out.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_clickhouse_server_zone_id_to_node_id::dsl;
                        let _ = diesel::insert_into(
                            dsl::bp_clickhouse_server_zone_id_to_node_id,
                        )
                        .values(servers)
                        .execute_async(&conn)
                        .await?;
                    }
                }

                // Insert oximeter read policy for this blueprint
                {
                    use nexus_db_schema::schema::bp_oximeter_read_policy::dsl;
                    let _ = diesel::insert_into(dsl::bp_oximeter_read_policy)
                        .values(oximeter_read_policy)
                        .execute_async(&conn)
                        .await?;
                }

                // Insert pending MGS updates for this blueprint.
                for update in &blueprint.pending_mgs_updates {
                    insert_pending_mgs_update(
                        &conn,
                        update,
                        blueprint_id,
                        &opctx.log,
                    )
                    .await?;
                }

                // Serialize and insert a debug log for the planning report
                // created with this blueprint, if we have one.
                if let BlueprintSource::Planner(report) = &blueprint.source {
                    match DebugLogBlueprintPlanning::new(
                        blueprint_id,
                        report.clone(),
                        &self.git_version,
                    ) {
                        Ok(debug_log) => {
                            use nexus_db_schema::schema::debug_log_blueprint_planning::dsl;
                            let _ = diesel::insert_into(
                                dsl::debug_log_blueprint_planning
                            )
                                .values(debug_log)
                                .execute_async(&conn)
                                .await?;
                        }
                        Err(err) => {
                            // This isn't a fatal error - we've already inserted
                            // the production-meaningful blueprint content. Not
                            // being able to log the debug version of the report
                            // isn't great, but blocking real blueprint
                            // insertion on debug logging issues seems worse.
                            error!(
                                self.log,
                                "could not serialize blueprint planning report";
                                InlineErrorChain::new(&err),
                            );
                        }

                    }
                }

                Ok(())
            })
            .await
            .map_err(|e| match e {
                InsertTxnError::Diesel(e) => {
                    public_error_from_diesel(e, ErrorHandler::Server)
                }
                e @ InsertTxnError::BadInsertCount { .. } => {
                    // This variant is always an internal error and has no
                    // causes so we don't need to use InlineErrorChain here.
                    Error::internal_error(&e.to_string())
                }
                InsertTxnError::WicketSshAuth(e) => {
                    Error::from(e).internal_context(format!(
                        "inserting blueprint {blueprint_id}"
                    ))
                }
            })?;

        info!(
            &opctx.log,
            "inserted blueprint";
            "blueprint_id" => %blueprint.id,
        );

        Ok(())
    }

    /// Check whether the given blueprint limit has been reached.
    ///
    /// This (necessarily) does a full table scan on the blueprint table up to
    /// the limit, so `limit` must be relatively small to avoid performance
    /// issues. Experimentally, on a Gimlet, a limit of a few thousand takes
    /// under 20ms.
    pub async fn check_blueprint_limit_reached(
        &self,
        opctx: &OpContext,
        limit: u64,
    ) -> Result<crate::db::IsLimitReached, Error> {
        use nexus_db_schema::schema::blueprint::dsl;

        // The "full" table scan below is treated as a complex operation. (This
        // should only be called from the blueprint planner background task,
        // for which complex operations are allowed.)
        opctx.check_complex_operations_allowed()?;
        opctx.authorize(authz::Action::Read, &authz::BLUEPRINT_CONFIG).await?;
        let limit_query = crate::db::check_if_limit_reached::LimitQuery::new(
            dsl::blueprint,
            limit,
        )?;
        let conn = self.pool_connection_authorized(opctx).await?;

        let err = OptionalError::new();

        self.transaction_retry_wrapper("blueprint_count")
            .transaction(&conn, |conn| {
                let err = err.clone();
                let limit_query = limit_query.clone();
                async move {
                    // We need this to call the COUNT(*) query below. But note
                    // that this isn't really a "full" table scan; the number of
                    // rows scanned is limited by the LIMIT clause.
                    conn.batch_execute_async(ALLOW_FULL_TABLE_SCAN_SQL).await?;

                    // Rather than doing a full table scan, we use a LIMIT
                    // clause to limit the number of rows returned.
                    let result = limit_query
                        .check_if_limit_reached_async(&conn)
                        .await
                        .map_err(|e| e.into_diesel(&err))?;

                    Ok(result)
                }
            })
            .await
            .map_err(|e| match err.take() {
                Some(err) => err.into_public_ignore_retries(),
                None => public_error_from_diesel(e, ErrorHandler::Server),
            })
    }

    /// Read a complete blueprint from the database
    pub async fn blueprint_read(
        &self,
        opctx: &OpContext,
        authz_blueprint: &authz::Blueprint,
    ) -> Result<Blueprint, Error> {
        self.blueprint_read_batched(opctx, authz_blueprint, SQL_BATCH_SIZE)
            .await
    }

    async fn blueprint_read_batched(
        &self,
        opctx: &OpContext,
        authz_blueprint: &authz::Blueprint,
        batch_size: NonZeroU32,
    ) -> Result<Blueprint, Error> {
        opctx.authorize(authz::Action::Read, authz_blueprint).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let blueprint_id =
            BlueprintUuid::from_untyped_uuid(authz_blueprint.id());

        // ================================================================
        // STAGE 1: Load all raw database rows
        //
        // In this stage, we load data from the database but defer all parsing
        // and validation. This is critical for handling concurrent deletes
        // correctly: if we validate as we load, we may encounter validation
        // errors when reading a partially deleted blueprint.
        //
        // By deferring validation until after we confirm the blueprint exists,
        // we can return "not found" instead of any parsing errors from
        // reading a torn blueprint.
        // ================================================================

        // Load sled metadata rows
        //
        // (sled metadata, slot A version, slot B version)
        let raw_sled_metadata: Vec<(
            BpSledMetadata,
            Option<DbArtifactVersion>,
            Option<DbArtifactVersion>,
        )> = {
            use nexus_db_schema::schema::bp_sled_metadata::dsl;
            use nexus_db_schema::schema::tuf_artifact_file::dsl as tuf_artifact_file_dsl;

            let (tuf1, tuf2) = diesel::alias!(
                nexus_db_schema::schema::tuf_artifact_file
                    as tuf_artifact_file_1,
                nexus_db_schema::schema::tuf_artifact_file
                    as tuf_artifact_file_2,
            );

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_sled_metadata,
                    dsl::sled_id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                // Left join against the tuf_artifact table twice (once for each
                // host slot) in case the artifact is missing from the table,
                // which is non-fatal.
                .left_join(
                    tuf1.on(tuf1
                        .field(tuf_artifact_file_dsl::sha256)
                        .nullable()
                        .eq(dsl::host_phase_2_desired_slot_a)),
                )
                .left_join(
                    tuf2.on(tuf2
                        .field(tuf_artifact_file_dsl::sha256)
                        .nullable()
                        .eq(dsl::host_phase_2_desired_slot_b)),
                )
                .select((
                    BpSledMetadata::as_select(),
                    tuf1.fields(tuf_artifact_file_dsl::version).nullable(),
                    tuf2.fields(tuf_artifact_file_dsl::version).nullable(),
                ))
                .load_async::<(
                    BpSledMetadata,
                    Option<DbArtifactVersion>,
                    Option<DbArtifactVersion>,
                )>(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|(s, _, _)| s.sled_id);
                rows.extend(batch);
            }
            rows
        };

        // Load wicket SSH auth settings referenced by sled rows
        let wicket_ssh_auth: BTreeMap<WicketSshAuthGeneration, WicketSshAuth> = {
            let mut wicket_ssh_auth = BTreeMap::new();
            for (sled, _, _) in &raw_sled_metadata {
                let wicket_gen = sled.wicket_ssh_auth_generation.into();
                match wicket_ssh_auth.entry(wicket_gen) {
                    btree_map::Entry::Occupied(_) => {
                        // nothing to do - we already loaded this generation
                    }
                    btree_map::Entry::Vacant(entry) => {
                        let setting_for_gen = self
                            .wicket_ssh_auth_read_optional_on_connection(
                                &conn, wicket_gen,
                            )
                            .await
                            .map_err(|e| {
                                public_error_from_diesel(
                                    e,
                                    ErrorHandler::Server,
                                )
                            })?
                            .ok_or_else(|| {
                                Error::internal_error(format!(
                                    "blueprint {blueprint_id} refers \
                                     to nonexistent wicket SSH auth \
                                     generation {wicket_gen}"
                                ))
                            })?;
                        entry.insert(setting_for_gen.into());
                    }
                }
            }
            wicket_ssh_auth
        };

        // Load zone NIC rows
        let raw_zone_nics: Vec<BpOmicronZoneNic> = {
            use nexus_db_schema::schema::bp_omicron_zone_nic::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_omicron_zone_nic,
                    dsl::id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpOmicronZoneNic::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|n| n.id);
                rows.extend(batch);
            }
            rows
        };

        // Load zone external IP rows
        let raw_zone_external_ips: Vec<BpOmicronZoneExternalIp> = {
            use nexus_db_schema::schema::bp_omicron_zone_external_ip::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_omicron_zone_external_ip,
                    dsl::external_ip_id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpOmicronZoneExternalIp::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|r| r.external_ip_id);
                rows.extend(batch);
            }
            rows
        };

        // Load zone rows
        let raw_zones: Vec<(BpOmicronZone, Option<TufArtifactFile>)> = {
            use nexus_db_schema::schema::bp_omicron_zone::dsl;
            use nexus_db_schema::schema::tuf_artifact_file::dsl as tuf_artifact_file_dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                // `paginated` implicitly orders by our `id`, which is also
                // handy for testing: the zones are always consistently ordered
                let batch = paginated(
                    dsl::bp_omicron_zone,
                    dsl::id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                // Left join in case the artifact is missing from the
                // tuf_artifact_file table, which is non-fatal.
                .left_join(
                    tuf_artifact_file_dsl::tuf_artifact_file.on(
                        tuf_artifact_file_dsl::sha256
                            .nullable()
                            .eq(dsl::image_artifact_sha256),
                    ),
                )
                .select((
                    BpOmicronZone::as_select(),
                    Option::<TufArtifactFile>::as_select(),
                ))
                .load_async::<(BpOmicronZone, Option<TufArtifactFile>)>(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|(z, _)| z.id);
                rows.extend(batch);
            }
            rows
        };

        // Load all the physical disks for each sled.
        let raw_disks: Vec<BpOmicronPhysicalDisk> = {
            use nexus_db_schema::schema::bp_omicron_physical_disk::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                // `paginated` implicitly orders by our `id`, which is also
                // handy for testing: the physical disks are always consistently ordered
                let batch = paginated(
                    dsl::bp_omicron_physical_disk,
                    dsl::id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpOmicronPhysicalDisk::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|d| d.id);
                rows.extend(batch);
            }
            rows
        };

        // Load all the datasets for each sled
        let raw_datasets: Vec<BpOmicronDataset> = {
            use nexus_db_schema::schema::bp_omicron_dataset::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                // `paginated` implicitly orders by our `id`, which is also
                // handy for testing: the datasets are always consistently ordered
                let batch = paginated(
                    dsl::bp_omicron_dataset,
                    dsl::id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpOmicronDataset::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|d| d.id);
                rows.extend(batch);
            }
            rows
        };

        // Load our `ClickhouseClusterConfig` if it exists
        let raw_clickhouse_config: Option<BpClickhouseClusterConfig> = {
            use nexus_db_schema::schema::bp_clickhouse_cluster_config::dsl;

            dsl::bp_clickhouse_cluster_config
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpClickhouseClusterConfig::as_select())
                .get_result_async(&*conn)
                .await
                .optional()
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?
        };

        // Load clickhouse keepers and servers if config exists
        let (raw_clickhouse_keepers, raw_clickhouse_servers) =
            if raw_clickhouse_config.is_some() {
                let keepers: Vec<BpClickhouseKeeperZoneIdToNodeId> = {
                    use nexus_db_schema::schema::bp_clickhouse_keeper_zone_id_to_node_id::dsl;
                    let mut rows = Vec::new();
                    let mut paginator = Paginator::new(
                        batch_size,
                        dropshot::PaginationOrder::Ascending,
                    );
                    while let Some(p) = paginator.next() {
                        let batch = paginated_multicolumn(
                            dsl::bp_clickhouse_keeper_zone_id_to_node_id,
                            (dsl::omicron_zone_id, dsl::keeper_id),
                            &p.current_pagparams(),
                        )
                        .filter(
                            dsl::blueprint_id
                                .eq(to_db_typed_uuid(blueprint_id)),
                        )
                        .select(BpClickhouseKeeperZoneIdToNodeId::as_select())
                        .load_async(&*conn)
                        .await
                        .map_err(|e| {
                            public_error_from_diesel(e, ErrorHandler::Server)
                        })?;

                        paginator = p.found_batch(&batch, &|k| {
                            (k.omicron_zone_id, k.keeper_id)
                        });
                        rows.extend(batch);
                    }
                    rows
                };

                let servers: Vec<BpClickhouseServerZoneIdToNodeId> = {
                    use nexus_db_schema::schema::bp_clickhouse_server_zone_id_to_node_id::dsl;
                    let mut rows = Vec::new();
                    let mut paginator = Paginator::new(
                        batch_size,
                        dropshot::PaginationOrder::Ascending,
                    );
                    while let Some(p) = paginator.next() {
                        let batch = paginated_multicolumn(
                            dsl::bp_clickhouse_server_zone_id_to_node_id,
                            (dsl::omicron_zone_id, dsl::server_id),
                            &p.current_pagparams(),
                        )
                        .filter(
                            dsl::blueprint_id
                                .eq(to_db_typed_uuid(blueprint_id)),
                        )
                        .select(BpClickhouseServerZoneIdToNodeId::as_select())
                        .load_async(&*conn)
                        .await
                        .map_err(|e| {
                            public_error_from_diesel(e, ErrorHandler::Server)
                        })?;

                        paginator = p.found_batch(&batch, &|s| {
                            (s.omicron_zone_id, s.server_id)
                        });
                        rows.extend(batch);
                    }
                    rows
                };

                (keepers, servers)
            } else {
                (Vec::new(), Vec::new())
            };

        // Load oximeter read policy
        let raw_oximeter_policy: Option<BpOximeterReadPolicy> = {
            use nexus_db_schema::schema::bp_oximeter_read_policy::dsl;

            dsl::bp_oximeter_read_policy
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpOximeterReadPolicy::as_select())
                .get_result_async(&*conn)
                .await
                .optional()
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?
        };

        // Load all pending MGS update rows
        let raw_pending_rot_bootloader: Vec<BpPendingMgsUpdateRotBootloader> = {
            use nexus_db_schema::schema::bp_pending_mgs_update_rot_bootloader::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_pending_mgs_update_rot_bootloader,
                    dsl::hw_baseboard_id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpPendingMgsUpdateRotBootloader::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|d| d.hw_baseboard_id);
                rows.extend(batch);
            }
            rows
        };

        // Load all pending RoT updates.
        let raw_pending_rot: Vec<BpPendingMgsUpdateRot> = {
            use nexus_db_schema::schema::bp_pending_mgs_update_rot::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_pending_mgs_update_rot,
                    dsl::hw_baseboard_id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpPendingMgsUpdateRot::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|d| d.hw_baseboard_id);
                rows.extend(batch);
            }
            rows
        };

        // Load all pending SP updates.
        let raw_pending_sp: Vec<BpPendingMgsUpdateSp> = {
            use nexus_db_schema::schema::bp_pending_mgs_update_sp::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_pending_mgs_update_sp,
                    dsl::hw_baseboard_id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpPendingMgsUpdateSp::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|d| d.hw_baseboard_id);
                rows.extend(batch);
            }
            rows
        };

        // Load all pending host_phase_1 updates.
        let raw_pending_host_phase_1: Vec<BpPendingMgsUpdateHostPhase1> = {
            #[rustfmt::skip]
            use nexus_db_schema::schema::bp_pending_mgs_update_host_phase_1::dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::bp_pending_mgs_update_host_phase_1,
                    dsl::hw_baseboard_id,
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .select(BpPendingMgsUpdateHostPhase1::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

                paginator = p.found_batch(&batch, &|d| d.hw_baseboard_id);
                rows.extend(batch);
            }
            rows
        };

        // Collect the unique baseboard ids referenced by pending updates.
        let baseboard_id_ids: BTreeSet<_> = raw_pending_sp
            .iter()
            .map(|s| s.hw_baseboard_id)
            .chain(raw_pending_rot.iter().map(|s| s.hw_baseboard_id))
            .chain(raw_pending_rot_bootloader.iter().map(|s| s.hw_baseboard_id))
            .chain(raw_pending_host_phase_1.iter().map(|s| s.hw_baseboard_id))
            .collect();

        // Fetch the corresponding baseboard records.
        let baseboards_by_id: BTreeMap<_, _> = {
            use nexus_db_schema::schema::hw_baseboard_id::dsl;

            let mut bbs = BTreeMap::new();

            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated(
                    dsl::hw_baseboard_id,
                    dsl::id,
                    &p.current_pagparams(),
                )
                .filter(dsl::id.eq_any(baseboard_id_ids.clone()))
                .select(HwBaseboardId::as_select())
                .load_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;
                paginator = p.found_batch(&batch, &|row| row.id);
                bbs.extend(
                    batch
                        .into_iter()
                        .map(|bb| (bb.id(), Arc::new(BaseboardId::from(bb)))),
                );
            }

            bbs
        };

        let raw_measurements: Vec<(
            BpSingleMeasurement,
            Option<TufArtifactFile>,
        )> = {
            use nexus_db_schema::schema::bp_single_measurements::dsl;
            use nexus_db_schema::schema::tuf_artifact_file::dsl as tuf_artifact_file_dsl;

            let mut rows = Vec::new();
            let mut paginator = Paginator::new(
                batch_size,
                dropshot::PaginationOrder::Ascending,
            );
            while let Some(p) = paginator.next() {
                let batch = paginated_multicolumn(
                    dsl::bp_single_measurements,
                    (dsl::sled_id, dsl::image_artifact_sha256),
                    &p.current_pagparams(),
                )
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                // Left join in case the artifact is missing from the
                // tuf_artifact table, which is non-fatal.
                .left_join(
                    tuf_artifact_file_dsl::tuf_artifact_file
                        .on(tuf_artifact_file_dsl::sha256
                            .eq(dsl::image_artifact_sha256)),
                )
                .select((
                    BpSingleMeasurement::as_select(),
                    Option::<TufArtifactFile>::as_select(),
                ))
                .load_async::<(BpSingleMeasurement, Option<TufArtifactFile>)>(
                    &*conn,
                )
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;
                paginator = p.found_batch(&batch, &|(m, _)| {
                    (m.sled_id, m.image_artifact_sha256)
                });
                rows.extend(batch);
            }
            rows
        };

        // ================================================================
        // STAGE 2: Check if blueprint exists
        //
        // We read the blueprint metadata row AFTER loading all child data
        // but BEFORE validation. If the blueprint has been concurrently
        // deleted, the top-level row will be missing.
        //
        // In this case, we return "not found" rather than proceeding with
        // validation that would fail on incomplete data.
        // ================================================================

        let blueprint_row: DbBlueprint = {
            use nexus_db_schema::schema::blueprint::dsl;

            let Some(blueprint) = dsl::blueprint
                .filter(dsl::id.eq(to_db_typed_uuid(blueprint_id)))
                .select(DbBlueprint::as_select())
                .get_result_async(&*conn)
                .await
                .optional()
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?
            else {
                return Err(authz_blueprint.not_found());
            };

            blueprint
        };

        // ================================================================
        // STAGE 3: Parse and validate all loaded data
        //
        // At this point, we know the blueprint exists (wasn't deleted).
        // Any validation errors from here indicate real database
        // corruption, not a torn read from concurrent deletion.
        // ================================================================

        let mut omicron_measurements: BTreeMap<
            SledUuid,
            BTreeSet<BlueprintSingleMeasurement>,
        > = BTreeMap::new();
        for (m, artifact) in raw_measurements {
            omicron_measurements
                .entry(m.sled_id.into())
                .or_default()
                .insert(m.to_measurement(artifact));
        }

        // Parse sled metadata into BlueprintSledConfig map
        let mut sled_configs: BTreeMap<SledUuid, BlueprintSledConfig> =
            BTreeMap::new();
        for (s, slot_a_version, slot_b_version) in raw_sled_metadata {
            let subnet = s.subnet().map_err(|e| {
                Error::internal_error(InlineErrorChain::new(&*e).to_string())
            })?;
            let last_allocated_ip_subnet_offset =
                LastAllocatedSubnetIpOffset::new(
                    *s.last_allocated_ip_subnet_offset,
                );
            let measurements = match (
                omicron_measurements.remove(&s.sled_id.into()),
                s.measurements,
            ) {
                // There were measurements in the database and we expect this
                (Some(m), DbBpSledMeasurements::Artifacts) => {
                    BlueprintMeasurements::Artifacts {
                        artifacts: BlueprintArtifactMeasurements::new(m)
                            .ok_or(Error::internal_error(&format!(
                                "sled {} has an empty measurement set",
                                s.sled_id
                            )))?,
                    }
                }
                // There were no measurements, we expect this for both these cases
                (None, DbBpSledMeasurements::InstallDataset) => {
                    BlueprintMeasurements::InstallDataset
                }
                (None, DbBpSledMeasurements::Unknown) => {
                    BlueprintMeasurements::Unknown
                }
                // The rest of these are inconsistent and we have a bug somewhere
                (Some(_), DbBpSledMeasurements::InstallDataset)
                | (Some(_), DbBpSledMeasurements::Unknown) => {
                    return Err(Error::internal_error(&format!(
                        "Found entries for sled {} when there should be none",
                        s.sled_id
                    )));
                }
                (None, DbBpSledMeasurements::Artifacts) => {
                    return Err(Error::internal_error(&format!(
                        "Missing measurements for sled {}",
                        s.sled_id
                    )));
                }
            };
            let update_disposition = s.update_disposition().map_err(|e| {
                Error::internal_error(InlineErrorChain::new(&*e).to_string())
            })?;
            let wicket_ssh_auth = {
                let wicket_gen = s.wicket_ssh_auth_generation.into();
                wicket_ssh_auth
                    .get(&wicket_gen)
                    .ok_or_else(|| {
                        Error::internal_error(&format!(
                            "Missing wicket SSH auth generation {} for sled {}",
                            wicket_gen, s.sled_id
                        ))
                    })?
                    .clone()
            };
            let config = BlueprintSledConfig {
                state: s.sled_state.into(),
                update_disposition,
                subnet,
                sled_agent_generation: s.sled_agent_generation.into(),
                last_allocated_ip_subnet_offset,
                disks: IdOrdMap::new(),
                datasets: IdOrdMap::new(),
                zones: IdOrdMap::new(),
                remove_mupdate_override: s
                    .remove_mupdate_override
                    .map(|id| id.into()),
                host_phase_2: s.host_phase_2(slot_a_version, slot_b_version),
                measurements,
                wicket_ssh_auth,
            };
            let old = sled_configs.insert(s.sled_id.into(), config);
            bail_unless!(
                old.is_none(),
                "found duplicate sled ID in bp_sled_metadata: {}",
                s.sled_id
            );
        }

        // Assemble a mutable map of all the NICs found, by NIC id.  As we
        // match these up with the corresponding zone below, we'll remove items
        // from this set.  That way we can tell if the same NIC was used twice
        // or not used at all.
        let mut omicron_zone_nics: BTreeMap<_, _> = BTreeMap::new();
        for n in raw_zone_nics {
            let nic_id = n.id;
            let old = omicron_zone_nics.insert(nic_id, n);
            bail_unless!(
                old.is_none(),
                "found duplicate NIC ID in bp_omicron_zone_nic: {}",
                nic_id,
            );
        }

        // Assemble a mutable map of all the external IPs found, grouped by zone
        // id.  A zone may have more than one, so we collect them into a `Vec`.
        // As we match these up with each zone below, we remove entries, so we
        // can tell if any external IP references a zone that doesn't exist.
        let mut omicron_zone_external_ips: BTreeMap<_, Vec<_>> =
            BTreeMap::new();
        for ip in raw_zone_external_ips {
            omicron_zone_external_ips.entry(ip.zone_id).or_default().push(ip);
        }

        // Process zones: match NICs, validate sled references, parse
        for (z, artifact) in raw_zones {
            let nic_row = z
                .bp_nic_id
                .map(|id| {
                    // This error means that we found a row in
                    // bp_omicron_zone that references a NIC by id but
                    // there's no corresponding row in
                    // bp_omicron_zone_nic with that id.  This should be
                    // impossible and reflects either a bug or database
                    // corruption.
                    omicron_zone_nics.remove(&id).ok_or_else(|| {
                        Error::internal_error(&format!(
                            "zone {:?}: expected to find NIC {:?}, \
                             but didn't",
                            z.id, z.bp_nic_id
                        ))
                    })
                })
                .transpose()?;
            let sled_id = SledUuid::from(z.sled_id);
            let zone_id = z.id;
            let external_ip_rows =
                omicron_zone_external_ips.remove(&zone_id).unwrap_or_default();
            let sled_config =
                sled_configs.get_mut(&sled_id).ok_or_else(|| {
                    // This error means that we found a row in
                    // bp_omicron_zone with no associated record in
                    // bp_sled_omicron_zones.  This should be
                    // impossible and reflects either a bug or database
                    // corruption.
                    Error::internal_error(&format!(
                        "zone {zone_id}: unknown sled: {sled_id}",
                    ))
                })?;
            let zone = z
                .into_blueprint_zone_config(nic_row, artifact, external_ip_rows)
                .with_context(|| format!("zone {zone_id}: parse from database"))
                .map_err(|e| Error::internal_error(&format!("{e:#}")))?;
            sled_config.zones.insert_unique(zone).map_err(|e| {
                Error::internal_error(&format!(
                    "duplicate zone ID found, but \
                     database guarantees uniqueness: {}",
                    InlineErrorChain::new(&e),
                ))
            })?;
        }

        // Validate no extra NICs remain
        bail_unless!(
            omicron_zone_nics.is_empty(),
            "found extra Omicron zone NICs: {:?}",
            omicron_zone_nics.keys()
        );

        // Validate no external IPs remain
        bail_unless!(
            omicron_zone_external_ips.is_empty(),
            "found external IPs for unknown Omicron zones: {:?}",
            omicron_zone_external_ips.keys()
        );

        // Process disks: validate sled references, parse
        for d in raw_disks {
            let sled_config =
                sled_configs.get_mut(&d.sled_id.into()).ok_or_else(|| {
                    // This error means that we found a row in
                    // bp_omicron_physical_disk with no associated
                    // record in bp_sled_omicron_physical_disks.  This
                    // should be impossible and reflects either a bug or
                    // database corruption.
                    Error::internal_error(&format!(
                        "disk {}: unknown sled: {}",
                        d.id, d.sled_id
                    ))
                })?;
            let disk_id = d.id;
            let disk = d.try_into().map_err(|e| {
                Error::internal_error(&format!(
                    "Cannot convert BpOmicronPhysicalDisk {}: {e}",
                    disk_id
                ))
            })?;
            sled_config.disks.insert_unique(disk).map_err(|e| {
                Error::internal_error(&format!(
                    "duplicate disk ID found, but \
                     database guarantees uniqueness: {}",
                    InlineErrorChain::new(&e),
                ))
            })?;
        }

        // Process datasets: validate sled references, parse
        for d in raw_datasets {
            let sled_config =
                sled_configs.get_mut(&d.sled_id.into()).ok_or_else(|| {
                    // This error means that we found a row in
                    // bp_omicron_dataset with no associated record in
                    // bp_sled_omicron_datasets.  This should be
                    // impossible and reflects either a bug or database
                    // corruption.
                    Error::internal_error(&format!(
                        "dataset {}: unknown sled: {}",
                        d.id, d.sled_id
                    ))
                })?;

            let dataset_id = d.id;
            let dataset = d.try_into().map_err(|e| {
                Error::internal_error(&format!(
                    "Cannot parse dataset {}: {e}",
                    dataset_id
                ))
            })?;
            sled_config.datasets.insert_unique(dataset).map_err(|e| {
                Error::internal_error(&format!(
                    "duplicate dataset ID found, but \
                     database guarantees uniqueness: {}",
                    InlineErrorChain::new(&e),
                ))
            })?;
        }

        // Process clickhouse cluster config
        let clickhouse_cluster_config: Option<ClickhouseClusterConfig> =
            match raw_clickhouse_config {
                None => None,
                Some(bp_config) => {
                    // Parse keepers
                    let mut keepers: BTreeMap<OmicronZoneUuid, KeeperId> =
                        BTreeMap::new();
                    for k in raw_clickhouse_keepers {
                        let keeper_id = KeeperId(
                            u64::try_from(k.keeper_id).map_err(|_| {
                                Error::internal_error(&format!(
                                    "keeper id is negative: {}",
                                    k.keeper_id
                                ))
                            })?,
                        );
                        keepers.insert(k.omicron_zone_id.into(), keeper_id);
                    }

                    // Parse servers
                    let mut servers: BTreeMap<OmicronZoneUuid, ServerId> =
                        BTreeMap::new();
                    for s in raw_clickhouse_servers {
                        let server_id = ServerId(
                            u64::try_from(s.server_id).map_err(|_| {
                                Error::internal_error(&format!(
                                    "server id is negative: {}",
                                    s.server_id
                                ))
                            })?,
                        );
                        servers.insert(s.omicron_zone_id.into(), server_id);
                    }

                    Some(ClickhouseClusterConfig {
                        generation: bp_config.generation.into(),
                        max_used_server_id: ServerId(
                            u64::try_from(bp_config.max_used_server_id)
                                .map_err(|_| {
                                    Error::internal_error(&format!(
                                        "max server id is negative: {}",
                                        bp_config.max_used_server_id
                                    ))
                                })?,
                        ),
                        max_used_keeper_id: KeeperId(
                            u64::try_from(bp_config.max_used_keeper_id)
                                .map_err(|_| {
                                    Error::internal_error(&format!(
                                        "max keeper id is negative: {}",
                                        bp_config.max_used_keeper_id
                                    ))
                                })?,
                        ),
                        cluster_name: bp_config.cluster_name,
                        cluster_secret: bp_config.cluster_secret,
                        highest_seen_keeper_leader_committed_log_index:
                            u64::try_from(
                                bp_config
                                    .highest_seen_keeper_leader_committed_log_index,
                            )
                            .map_err(|_| {
                                Error::internal_error(&format!(
                                    "keeper committed log index is negative: {}",
                                    bp_config
                                        .highest_seen_keeper_leader_committed_log_index
                                ))
                            })?,
                        keepers,
                        servers,
                    })
                }
            };

        // Process oximeter read policy
        let (oximeter_read_version, oximeter_read_mode) =
            match raw_oximeter_policy {
                // If policy is empty, we can safely assume we are at version 1
                // which defaults to reading from a single node installation
                None => (Generation::new(), OximeterReadMode::SingleNode),
                Some(p) => (
                    Generation::from(p.version),
                    OximeterReadMode::from(p.oximeter_read_mode),
                ),
            };

        // Process pending MGS updates
        let mut pending_mgs_updates = PendingMgsUpdates::new();
        for row in raw_pending_rot_bootloader {
            process_update_row(
                row,
                &baseboards_by_id,
                &mut pending_mgs_updates,
                &blueprint_id,
            )?;
        }
        for row in raw_pending_rot {
            process_update_row(
                row,
                &baseboards_by_id,
                &mut pending_mgs_updates,
                &blueprint_id,
            )?;
        }
        for row in raw_pending_sp {
            process_update_row(
                row,
                &baseboards_by_id,
                &mut pending_mgs_updates,
                &blueprint_id,
            )?;
        }
        for row in raw_pending_host_phase_1 {
            process_update_row(
                row,
                &baseboards_by_id,
                &mut pending_mgs_updates,
                &blueprint_id,
            )?;
        }

        // Parse blueprint row fields
        let reflects_collection = blueprint_row.reflects_collection()?;
        let parent_blueprint_id =
            blueprint_row.parent_blueprint_id.map(From::from);
        let internal_dns_version = *blueprint_row.internal_dns_version;
        let external_dns_version = *blueprint_row.external_dns_version;
        let target_release_minimum_generation =
            blueprint_row.target_release_minimum_generation.into();
        let nexus_generation = blueprint_row.nexus_generation.into();
        let external_networking_generation =
            *blueprint_row.external_networking_generation;
        let cockroachdb_fingerprint = blueprint_row.cockroachdb_fingerprint;
        let cockroachdb_setting_preserve_downgrade =
            CockroachDbPreserveDowngrade::from_optional_string(
                &blueprint_row.cockroachdb_setting_preserve_downgrade,
            )
            .map_err(|_| {
                Error::internal_error(&format!(
                    "unrecognized cluster version {:?}",
                    blueprint_row.cockroachdb_setting_preserve_downgrade
                ))
            })?;
        let time_created = blueprint_row.time_created;
        let creator = blueprint_row.creator;
        let comment = blueprint_row.comment;
        let source = BlueprintSource::from(blueprint_row.source);

        Ok(Blueprint {
            id: blueprint_id,
            pending_mgs_updates,
            sleds: sled_configs,
            parent_blueprint_id,
            reflects_collection,
            internal_dns_version,
            external_dns_version,
            target_release_minimum_generation,
            nexus_generation,
            external_networking_generation,
            cockroachdb_fingerprint,
            cockroachdb_setting_preserve_downgrade,
            clickhouse_cluster_config,
            oximeter_read_mode,
            oximeter_read_version,
            time_created,
            creator,
            comment,
            source,
        })
    }

    /// Delete a blueprint from the database
    pub async fn blueprint_delete(
        &self,
        opctx: &OpContext,
        authz_blueprint: &authz::Blueprint,
    ) -> Result<(), Error> {
        opctx.authorize(authz::Action::Delete, authz_blueprint).await?;
        let blueprint_id =
            BlueprintUuid::from_untyped_uuid(authz_blueprint.id());

        // As with inserting a whole blueprint, we remove it in one big
        // transaction.  Similar considerations apply.  We could
        // break it up if these transactions become too big.  But we'd need a
        // way to stop other clients from discovering a collection after we
        // start removing it and we'd also need to make sure we didn't leak a
        // collection if we crash while deleting it.
        let conn = self.pool_connection_authorized(opctx).await?;
        let err = OptionalError::new();

        // Helper to pack and unpack all the counts of rows we delete in the
        // transaction below (exclusively used for logging).
        struct NumRowsDeleted {
            nblueprints: usize,
            nsled_metadata: usize,
            nphysical_disks: usize,
            ndatasets: usize,
            nzones: usize,
            nnics: usize,
            nexternal_ips: usize,
            nclickhouse_cluster_configs: usize,
            nclickhouse_keepers: usize,
            nclickhouse_servers: usize,
            noximeter_policy: usize,
            npending_mgs_updates_sp: usize,
            npending_mgs_updates_rot: usize,
            npending_mgs_updates_rot_bootloader: usize,
            npending_mgs_updates_host_phase_1: usize,
            ndebug_log_planning_report: usize,
        }

        let NumRowsDeleted {
            nblueprints,
            nsled_metadata,
            nphysical_disks,
            ndatasets,
            nzones,
            nnics,
            nexternal_ips,
            nclickhouse_cluster_configs,
            nclickhouse_keepers,
            nclickhouse_servers,
            noximeter_policy,
            npending_mgs_updates_sp,
            npending_mgs_updates_rot,
            npending_mgs_updates_rot_bootloader,
            npending_mgs_updates_host_phase_1,
            ndebug_log_planning_report,
        } = self
            .transaction_retry_wrapper("blueprint_delete")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    // Ensure that blueprint we're about to delete is not the
                    // current target.
                    let current_target =
                        Self::blueprint_current_target_only(&conn)
                            .await
                            .map_err(|txn_err| txn_err.into_diesel(&err))?;

                    if current_target.target_id == blueprint_id {
                        return Err(err.bail(TransactionError::CustomError(
                            Error::conflict(format!(
                                "blueprint {blueprint_id} is the \
                             current target and cannot be deleted",
                            )),
                        )));
                    }

                    // Remove the record describing the blueprint itself.
                    let nblueprints =
                        {
                            use nexus_db_schema::schema::blueprint::dsl;
                            diesel::delete(dsl::blueprint.filter(
                                dsl::id.eq(to_db_typed_uuid(blueprint_id)),
                            ))
                            .execute_async(&conn)
                            .await?
                        };

                    // Bail out if this blueprint didn't exist; there won't be
                    // references to it in any of the remaining tables either,
                    // since deletion always goes through this transaction.
                    if nblueprints == 0 {
                        return Err(err.bail(TransactionError::CustomError(
                            authz_blueprint.not_found(),
                        )));
                    }

                    // Remove rows associated with sled metadata.
                    let nsled_metadata = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_sled_metadata::dsl;
                        diesel::delete(
                            dsl::bp_sled_metadata.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    // Remove rows associated with Omicron physical disks
                    let nphysical_disks = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_omicron_physical_disk::dsl;
                        diesel::delete(
                            dsl::bp_omicron_physical_disk.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    // Remove rows associated with Omicron datasets
                    let ndatasets = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_omicron_dataset::dsl;
                        diesel::delete(
                            dsl::bp_omicron_dataset.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    // Remove rows associated with Omicron zones
                    let nzones = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_omicron_zone::dsl;
                        diesel::delete(
                            dsl::bp_omicron_zone.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let nnics = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_omicron_zone_nic::dsl;
                        diesel::delete(
                            dsl::bp_omicron_zone_nic.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let nexternal_ips = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_omicron_zone_external_ip::dsl;
                        diesel::delete(
                            dsl::bp_omicron_zone_external_ip.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let nclickhouse_cluster_configs = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_clickhouse_cluster_config::dsl;
                        diesel::delete(
                            dsl::bp_clickhouse_cluster_config.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let nclickhouse_keepers = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_clickhouse_keeper_zone_id_to_node_id::dsl;
                        diesel::delete(
                            dsl::bp_clickhouse_keeper_zone_id_to_node_id
                                .filter(
                                    dsl::blueprint_id
                                        .eq(to_db_typed_uuid(blueprint_id)),
                                ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let nclickhouse_servers = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_clickhouse_server_zone_id_to_node_id::dsl;
                        diesel::delete(
                            dsl::bp_clickhouse_server_zone_id_to_node_id
                                .filter(
                                    dsl::blueprint_id
                                        .eq(to_db_typed_uuid(blueprint_id)),
                                ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let noximeter_policy = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_oximeter_read_policy::dsl;
                        diesel::delete(
                            dsl::bp_oximeter_read_policy.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let npending_mgs_updates_sp = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_pending_mgs_update_sp::dsl;
                        diesel::delete(
                            dsl::bp_pending_mgs_update_sp.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let npending_mgs_updates_rot = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_pending_mgs_update_rot::dsl;
                        diesel::delete(
                            dsl::bp_pending_mgs_update_rot.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let npending_mgs_updates_rot_bootloader = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_pending_mgs_update_rot_bootloader::dsl;
                        diesel::delete(
                            dsl::bp_pending_mgs_update_rot_bootloader.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let npending_mgs_updates_host_phase_1 = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            bp_pending_mgs_update_host_phase_1::dsl;
                        diesel::delete(
                            dsl::bp_pending_mgs_update_host_phase_1.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    let ndebug_log_planning_report = {
                        // Skip rustfmt because it bails out on this long line.
                        #[rustfmt::skip]
                        use nexus_db_schema::schema::
                            debug_log_blueprint_planning::dsl;
                        diesel::delete(
                            dsl::debug_log_blueprint_planning.filter(
                                dsl::blueprint_id
                                    .eq(to_db_typed_uuid(blueprint_id)),
                            ),
                        )
                        .execute_async(&conn)
                        .await?
                    };

                    Ok(NumRowsDeleted {
                        nblueprints,
                        nsled_metadata,
                        nphysical_disks,
                        ndatasets,
                        nzones,
                        nnics,
                        nexternal_ips,
                        nclickhouse_cluster_configs,
                        nclickhouse_keepers,
                        nclickhouse_servers,
                        noximeter_policy,
                        npending_mgs_updates_sp,
                        npending_mgs_updates_rot,
                        npending_mgs_updates_rot_bootloader,
                        npending_mgs_updates_host_phase_1,
                        ndebug_log_planning_report,
                    })
                }
            })
            .await
            .map_err(|e| match err.take() {
                Some(err) => err.into_public_ignore_retries(),
                None => public_error_from_diesel(e, ErrorHandler::Server),
            })?;

        info!(&opctx.log, "removed blueprint";
            "blueprint_id" => blueprint_id.to_string(),
            "nblueprints" => nblueprints,
            "nsled_metadata" => nsled_metadata,
            "nphysical_disks" => nphysical_disks,
            "ndatasets" => ndatasets,
            "nzones" => nzones,
            "nnics" => nnics,
            "nexternal_ips" => nexternal_ips,
            "nclickhouse_cluster_configs" => nclickhouse_cluster_configs,
            "nclickhouse_keepers" => nclickhouse_keepers,
            "nclickhouse_servers" => nclickhouse_servers,
            "noximeter_policy" => noximeter_policy,
            "npending_mgs_updates_sp" => npending_mgs_updates_sp,
            "npending_mgs_updates_rot" => npending_mgs_updates_rot,
            "npending_mgs_updates_rot_bootloader" =>
            npending_mgs_updates_rot_bootloader,
            "npending_mgs_updates_host_phase_1" =>
            npending_mgs_updates_host_phase_1,
            "ndebug_log_planning_report" => ndebug_log_planning_report,
        );

        Ok(())
    }

    /// Ensure all external networking IPs and service vNICs described by
    /// `blueprint` are allocated (for in-service zones) or deallocated
    /// (otherwise), conditional on `blueprint` being the current target
    /// blueprint.
    ///
    /// This method may be safely executed from the blueprint executor RPW; the
    /// condition on the current target blueprint ensures a Nexus attempting to
    /// realize an out of date blueprint can't overwrite changes made by a Nexus
    /// that realized the current target.
    pub async fn blueprint_ensure_external_networking_resources(
        &self,
        opctx: &OpContext,
        blueprint: &Blueprint,
    ) -> Result<(), Error> {
        self.blueprint_ensure_external_networking_resources_impl(
            opctx,
            blueprint,
            #[cfg(test)]
            tests::NetworkResourceControlFlow::default(),
        )
        .await
    }

    // The third and fourth arguments to this function only exist when run under
    // test, and allows the calling test to control the general timing of the
    // transaction executed by this method:
    //
    // 1. Check that `blueprint` is the current target blueprint
    // 2. Set `target_check_done` is set to true (the test can wait on this)
    // 3. Wait until `should_write_data` is set to true (the test can wait on this).
    // 4. Run remainder of transaction to allocate/deallocate resources
    // 5. Return
    //
    // If any of the test-only control flow parameters are "None", they are skipped.
    async fn blueprint_ensure_external_networking_resources_impl(
        &self,
        opctx: &OpContext,
        blueprint: &Blueprint,
        #[cfg(test)] test_control_flow: tests::NetworkResourceControlFlow,
    ) -> Result<(), Error> {
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;

        self.transaction_retry_wrapper(
            "blueprint_ensure_external_networking_resources",
        )
        .transaction(&conn, |conn| {
            let err = err.clone();
            #[cfg(test)]
            let target_check_done = test_control_flow.target_check_done.clone();
            #[cfg(test)]
            let should_write_data = test_control_flow.should_write_data.clone();

            async move {
                // Bail out if `blueprint` isn't the current target.
                let current_target = Self::blueprint_current_target_only(&conn)
                    .await
                    .map_err(|e| err.bail(e))?;
                if current_target.target_id != blueprint.id {
                    return Err(err.bail(
                        Error::invalid_request(format!(
                        "blueprint {} is not the current target blueprint ({})",
                        blueprint.id, current_target.target_id
                    ))
                        .into(),
                    ));
                }

                // See the comment on this method; this lets us notify our test
                // caller that we've performed our target blueprint check.
                #[cfg(test)]
                {
                    use std::sync::atomic::Ordering;
                    if let Some(gate) = target_check_done {
                        gate.store(true, Ordering::SeqCst);
                    }
                }
                // See the comment on this method; this lets us wait until our
                // test caller is ready for us to write data.
                #[cfg(test)]
                {
                    use std::sync::atomic::Ordering;
                    use std::time::Duration;
                    if let Some(gate) = should_write_data {
                        while !gate.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }

                // Deallocate external networking resources for
                // non-externally-reachable zones before allocating resources
                // for reachable zones. This will allow allocation to succeed if
                // we are swapping an external IP between two zones (e.g.,
                // moving a specific external IP from an old external DNS zone
                // to a new one).
                self.ensure_zone_external_networking_deallocated_on_connection(
                    &conn,
                    &opctx.log,
                    // TODO-correctness Currently the planner _does not wait_
                    // for zones using external IPs to be ready for cleanup
                    // before reassigning the external IP to a new zone, so we
                    // have to deallocate IPs for both "ready for cleanup" and
                    // "not ready for cleanup" zones. We should fix the planner,
                    // at which point we can operate on only "ready for cleanup"
                    // zones here.
                    //
                    // <https://github.com/oxidecomputer/omicron/issues/9506>
                    blueprint
                        .expunged_zones(
                            ZoneRunningStatus::Any,
                            BlueprintExpungedZoneAccessReason
                                ::DeallocateExternalNetworkingResources
                        )
                        .map(|(_sled_id, zone)| zone),
                )
                .await
                .map_err(|e| err.bail(e))?;
                self.ensure_zone_external_networking_allocated_on_connection(
                    &conn,
                    opctx,
                    blueprint.in_service_zones().map(|(_sled_id, zone)| zone),
                )
                .await
                .map_err(|e| err.bail(e))?;

                Ok(())
            }
        })
        .await
        .map_err(|e| {
            if let Some(err) = err.take() {
                err.into_public_ignore_retries()
            } else {
                public_error_from_diesel(e, ErrorHandler::Server)
            }
        })
    }

    /// Set the current target blueprint
    ///
    /// In order to become the target blueprint, `target`'s parent blueprint
    /// must be the current target. To instead change the current target's
    /// properties (particularly whether it's enabled), use
    /// [`DataStore::blueprint_target_set_current_enabled`].
    pub async fn blueprint_target_set_current(
        &self,
        opctx: &OpContext,
        target: BlueprintTarget,
    ) -> Result<(), BlueprintTargetSetError> {
        let conn = self.pool_connection_authorized(opctx).await?;
        Self::blueprint_target_set_current_on_connection(&conn, opctx, target)
            .await
    }

    /// Variant of [Self::blueprint_target_set_current] which may be called from
    /// a transaction context.
    pub(crate) async fn blueprint_target_set_current_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
        target: BlueprintTarget,
    ) -> Result<(), BlueprintTargetSetError> {
        opctx
            .authorize(authz::Action::Modify, &authz::BLUEPRINT_CONFIG)
            .await?;

        insert_target_query(
            target.target_id,
            target.enabled,
            target.time_made_target,
        )
        .execute_async(conn)
        .await
        .map_err(|e| decode_target_insert_error(target.target_id, e))?;

        Ok(())
    }

    /// Set the current target blueprint's `enabled` field
    ///
    /// In order to change the enabled field, `target` must already be the
    /// current target blueprint. To instead set a new blueprint target, use
    /// [`DataStore::blueprint_target_set_current`].
    // Although this function is like `blueprint_target_set_current()` in that
    // both store the given `BlueprintTarget` into the table, the functions are
    // distinct because the preconditions and error cases are different. We
    // could reconsider this and make `blueprint_target_set_current` accept
    // blueprints where either their own or their parent is the current
    // blueprint, although this would require some rework in the nontrivial
    // `insert_target_query` CTE.
    pub async fn blueprint_target_set_current_enabled(
        &self,
        opctx: &OpContext,
        target: BlueprintTarget,
    ) -> Result<(), Error> {
        use nexus_db_schema::schema::bp_target::dsl;

        opctx
            .authorize(authz::Action::Modify, &authz::BLUEPRINT_CONFIG)
            .await?;

        // Diesel requires us to use an alias in order to refer to the
        // `bp_target` table twice in the same query.
        let bp_target2 =
            diesel::alias!(nexus_db_schema::schema::bp_target as bp_target1);

        // The following diesel produces this query:
        //
        // ```sql
        // INSERT INTO bp_target
        //   (SELECT
        //        version + 1,
        //        blueprint_id,
        //        <target.enabled>,
        //        <target.time_made_target>
        //    FROM bp_target
        //    WHERE
        //        -- This part of the subquery restricts us to only the
        //        -- current target (i.e., the bp_target with maximal version)
        //        version IN (SELECT version FROM bp_target
        //                    ORDER BY version DESC LIMIT 1)
        //
        //        -- ... and that current target must exactly equal the target
        //        -- blueprint on which we're trying to set `enabled`
        //        AND blueprint_id = <target.blueprint_id>
        //   );
        // ```
        //
        // This will either insert one new row (if the filters were satisified)
        // or no new rows (if the filters were not satisfied).
        let query = dsl::bp_target
            .select((
                dsl::version + 1,
                dsl::blueprint_id,
                target.enabled.into_sql::<sql_types::Bool>(),
                target.time_made_target.into_sql::<sql_types::Timestamptz>(),
            ))
            .filter(
                dsl::version.eq_any(
                    bp_target2
                        .select(bp_target2.field(dsl::version))
                        .order_by(bp_target2.field(dsl::version).desc())
                        .limit(1),
                ),
            )
            .filter(dsl::blueprint_id.eq(to_db_typed_uuid(target.target_id)))
            .insert_into(dsl::bp_target);

        let conn = self.pool_connection_authorized(opctx).await?;

        let num_inserted = query
            .execute_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        match num_inserted {
            0 => Err(Error::invalid_request(format!(
                "Blueprint {} is not the current target blueprint",
                target.target_id
            ))),
            1 => Ok(()),
            // This is impossible, not only due to the `.limit(1)` in the
            // subquery above, but also because we're inserting `version + 1`
            // which would fail with pkey conflicts if we matched more than one
            // existing row in the subquery.
            _ => unreachable!("query inserted more than one row"),
        }
    }

    /// Get the current target blueprint, if one exists
    ///
    /// Returns both the metadata about the target and the full blueprint
    /// contents. If you only need the target metadata, use
    /// `blueprint_target_get_current` instead.
    pub async fn blueprint_target_get_current_full(
        &self,
        opctx: &OpContext,
    ) -> Result<(BlueprintTarget, Blueprint), Error> {
        opctx.authorize(authz::Action::Read, &authz::BLUEPRINT_CONFIG).await?;

        let conn = self.pool_connection_authorized(opctx).await?;
        let target = Self::blueprint_current_target_only(&conn)
            .await
            .map_err(|err| err.into_public_ignore_retries())?;

        // The blueprint for the current target cannot be deleted while it is
        // the current target, but it's possible someone else (a) made a new
        // blueprint the target and (b) deleted the blueprint pointed to by our
        // `target` between the above query and the below query. In such a case,
        // this query will fail with an "unknown blueprint ID" error. This
        // should be rare in practice.
        let authz_blueprint = authz_blueprint_from_id(target.target_id);
        let blueprint = self.blueprint_read(opctx, &authz_blueprint).await?;

        Ok((target, blueprint))
    }

    /// Get the current target blueprint, if one exists
    pub async fn blueprint_target_get_current_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
    ) -> Result<BlueprintTarget, TransactionError<Error>> {
        opctx.authorize(authz::Action::Read, &authz::BLUEPRINT_CONFIG).await?;
        Self::blueprint_current_target_only(&conn).await
    }

    /// Get the current target blueprint, if one exists
    pub async fn blueprint_target_get_current(
        &self,
        opctx: &OpContext,
    ) -> Result<BlueprintTarget, Error> {
        opctx.authorize(authz::Action::Read, &authz::BLUEPRINT_CONFIG).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        Self::blueprint_current_target_only(&conn)
            .await
            .map_err(|e| e.into_public_ignore_retries())
    }

    // Helper to fetch the current blueprint target (without fetching the entire
    // blueprint for that target).
    //
    // Caller is responsible for checking authz for this operation.
    async fn blueprint_current_target_only(
        conn: &async_bb8_diesel::Connection<DbConnection>,
    ) -> Result<BlueprintTarget, TransactionError<Error>> {
        use nexus_db_schema::schema::bp_target::dsl;

        let current_target = dsl::bp_target
            .order_by(dsl::version.desc())
            .first_async::<BpTarget>(conn)
            .await
            .optional()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        // We expect a target blueprint to be set on all systems. RSS sets an
        // initial blueprint, but we shipped systems before it did so. We added
        // target blueprints to those systems via support operations, but let's
        // be careful here and return a specific error for this case.
        let current_target =
            current_target.ok_or_else(|| Error::InternalError {
                internal_message: "no target blueprint set".to_string(),
            })?;

        Ok(current_target.into())
    }

    /// List a page of rows from `bp_target`
    ///
    /// Generally, only the last `bp_target` row is meaningful.  You only want
    /// this if you're explicitly looking at history for debugging, cleanup,
    /// etc.
    pub async fn bp_target_list_page(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, SqlU32>,
    ) -> ListResultVec<BpTarget> {
        opctx.authorize(authz::Action::Read, &authz::BLUEPRINT_CONFIG).await?;

        use nexus_db_schema::schema::bp_target::dsl;
        paginated(dsl::bp_target, dsl::version, pagparams)
            .select(BpTarget::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Fetch information about most recent target blueprints to determine which
    /// former target blueprints can be deleted while keeping `nkeep` distinct
    /// blueprint ids in the database for debugging purposes
    ///
    /// In practice, pruning what this function determines to be pruneable
    /// should ensure that the database is left with the most recent `nkeep`
    /// distinct blueprints as long as it had at least `nkeep` blueprints in it
    /// to begin with.  This includes systems where the blueprint pruner has
    /// been responsible for deleting the most recent round of blueprints and
    /// `bp_target` rows.  However, if for some reason some of the `nkeep`
    /// blueprint ids correspond to blueprints that are missing but earlier ones
    /// are not, then when the caller prunes the blueprints that this function
    /// reports are pruneable, there will be fewer than `nkeep` blueprints left.
    /// This can happen if someone ran `omdb nexus blueprints delete` to delete
    /// individual blueprints that had previously been targets or if someone
    /// used `omdb reconfigurator archive` with a limit that didn't allow it to
    /// prune from the start of the table.  None of this has any impact on the
    /// system.  It just means we'd have less debugging data still in the
    /// database than we'd want in that case.  (As of recent releases, we should
    /// still have debugging data archived from the debug dropbox.)
    // This could arguably live in the pruner itself, which could build it atop
    // a public `bp_target_list_page`.  It lives here instead because it goes
    // with `bp_target_delete_up_to`, and that _can't_ be built atop a
    // comparably safe interface.
    pub async fn bp_target_determine_pruneable(
        &self,
        opctx: &OpContext,
        nkeep: NonZeroUsize,
    ) -> Result<BpTargetPruneable, Error> {
        self.bp_target_determine_pruneable_batched(opctx, nkeep, SQL_BATCH_SIZE)
            .await
    }

    /// Implementation of `bp_target_determine_pruneable()` that allows the
    /// caller to control the size of each database page
    ///
    /// This exists so that tests can exercise the paging behavior without
    /// creating thousands of rows.
    async fn bp_target_determine_pruneable_batched(
        &self,
        opctx: &OpContext,
        nkeep: NonZeroUsize,
        batch_size: NonZeroU32,
    ) -> Result<BpTargetPruneable, Error> {
        opctx.authorize(authz::Action::Read, &authz::BLUEPRINT_CONFIG).await?;
        let nkeep = nkeep.get();

        // There are lots of ways to do this.  We'll do it by paging backwards
        // through the table until we identify `nkeep` distinct blueprints.
        //
        // Alternative considered: take MAX(version) and subtract `nkeep`.  This
        // is easy to do, but might result in keeping fewer blueprints if some
        // of those rows just involve having enabled or disabled the target.
        // It's uncommon to enable/disable the target, so this matters most when
        // `nkeep` is small.  It could also be *very* wrong if for whatever
        // reason somebody has already removed rows near the end of the table.
        // This too should be impossible, but there's no need to rely on it.
        //
        // Alternative considered: have the database tell us the version that's
        // `nkeep` rows from the end.  e.g., something like
        //
        //   SELECT version FROM bp_target \
        //       ORDER BY version DESC OFFSET `nkeep`
        //
        // That query is somewhat expensive (well, proportional to `nkeep`) and
        // still has the problem of not keeping enough blueprints if some of
        // these rows correspond to just enabling/disabling the current target.
        //
        // By comparison, the approach we pick here is just a paginated scan (no
        // exotic SQL), each query's cost is proportional to the page size
        // (rather than `nkeep`), and it allows us to keep the right number of
        // distinct blueprints.

        let mut nscanned = 0;
        let mut blueprint_ids_to_keep: BTreeSet<BlueprintUuid> =
            BTreeSet::new();
        let mut paginator =
            Paginator::new(batch_size, dropshot::PaginationOrder::Descending);
        let mut last_version_seen = None;
        let mut latest_target_id = None;

        while let Some(p) = paginator.next() {
            let records_batch = self
                .bp_target_list_page(opctx, &p.current_pagparams())
                .await
                .internal_context("fetching page of bp_target rows")?;
            paginator =
                p.found_batch(&records_batch, &|m: &BpTarget| m.version);
            for row in records_batch {
                nscanned += 1;
                let blueprint_id = BlueprintUuid::from(row.blueprint_id);
                if latest_target_id.is_none() {
                    latest_target_id = Some(blueprint_id);
                }

                // This is pretty subtle: we don't want to stop as soon as we
                // find the Nth distinct blueprint id.  That's because if we
                // keep going, we might find more rows that refer to the same
                // blueprint id (if someone toggled the enabled/disabled bit).
                // If we stopped here, the caller would see those rows and
                // erroneously determine they could prune this blueprint, but we
                // were counting on it being one of the ones being kept.
                //
                // Instead, we need to go far enough back to see a different
                // blueprint id.
                if blueprint_ids_to_keep.len() >= nkeep
                    && !blueprint_ids_to_keep.contains(&row.blueprint_id.into())
                {
                    // unwrap(): `nkeep` is non-zero, so we cannot get here
                    // until we have processed at least one row, and processing
                    // a row sets both of these.
                    let version = last_version_seen.unwrap();
                    let target_id = latest_target_id.unwrap();
                    return Ok(BpTargetPruneable {
                        nscanned,
                        nfound: blueprint_ids_to_keep.len(),
                        keep: KeepWhat::StartingFromVersion(version),
                        target_id,
                    });
                }

                blueprint_ids_to_keep.insert(row.blueprint_id.into());
                last_version_seen = Some(*row.version);
            }
        }

        Ok(BpTargetPruneable {
            nscanned,
            nfound: blueprint_ids_to_keep.len(),
            keep: KeepWhat::All,
            target_id: latest_target_id.ok_or_else(|| {
                // This should be impossible since we always have a target.
                Error::internal_error("no bp_target rows found")
            })?,
        })
    }

    /// Delete `bp_target` rows not newer than the specified version
    ///
    /// The caller should have already deleted the corresponding blueprints (or
    /// they will likely be leaked, since there will be no other way to find
    /// them and know that they're pruneable).
    ///
    /// The caller must have previously used `bp_target_determine_pruneable()`
    /// to figure out what can be safely pruned and supply that here.
    pub async fn bp_target_delete_up_to(
        &self,
        opctx: &OpContext,
        pruneable: &BpTargetPruneable,
        version: u32,
    ) -> Result<usize, Error> {
        opctx
            .authorize(authz::Action::Modify, &authz::BLUEPRINT_CONFIG)
            .await?;

        match pruneable.keep {
            KeepWhat::All => {
                return Err(Error::internal_error(
                    "cannot delete from bp_targets when determination \
                     was to keep all rows",
                ));
            }
            KeepWhat::StartingFromVersion(v) => {
                if version >= v {
                    return Err(Error::internal_error(&format!(
                        "cannot delete up to bp_target version {version} \
                         when determination was to keep starting at version \
                         {v}"
                    )));
                }
            }
        }

        // Although the Rust interface makes it hard to invoke this in a way
        // that would prune the last rows in the table, since the consequences
        // would be so dire, we use a transaction to ensure that we're not
        // doing that.
        let conn = self.pool_connection_authorized(&opctx).await?;
        let err = OptionalError::new();
        let ndeleted = self
            .transaction_retry_wrapper("bp_target_delete")
            .transaction(&conn, |conn| {
                let err = err.clone();
                async move {
                    use nexus_db_schema::schema::bp_target::dsl;
                    let latest_version: SqlU32 = dsl::bp_target
                        .select(dsl::version)
                        .order_by(dsl::version.desc())
                        .limit(1)
                        .first_async(&conn)
                        .await?;

                    let err = err.clone();
                    if version >= *latest_version {
                        return Err(err.bail(Error::internal_error(
                            "cannot delete latest bp_target row",
                        )));
                    }

                    let ndeleted = diesel::delete(
                        dsl::bp_target.filter(dsl::version.le(SqlU32(version))),
                    )
                    .execute_async(&conn)
                    .await?;

                    Ok(ndeleted)
                }
            })
            .await
            .map_err(|e| match err.take() {
                Some(inside_error) => inside_error,
                None => public_error_from_diesel(e, ErrorHandler::Server),
            })?;

        Ok(ndeleted)
    }
}

/// Summarizes the most recent rows of the `bp_target` table
#[derive(Debug)]
pub struct BpTargetPruneable {
    /// how many rows we scanned (starting at the end of the table)
    pub nscanned: usize,
    /// how many distinct blueprint ids we found
    pub nfound: usize,
    /// which rows to keep
    keep: KeepWhat,
    /// id of the latest target blueprint
    target_id: BlueprintUuid,
}

impl BpTargetPruneable {
    pub fn keep(&self) -> &KeepWhat {
        &self.keep
    }

    pub fn target_id(&self) -> TypedUuid<BlueprintKind> {
        self.target_id
    }
}

/// Describes which versions in `bp_target` to keep, based on how many were
/// requested to be kept and what we actually found in the table
#[derive(Debug, Eq, PartialEq)]
pub enum KeepWhat {
    /// Keep everything because there aren't more than the requested number
    All,
    /// Keep only rows after (and including) the provided version
    StartingFromVersion(u32),
}

// Helper for reporting "should never happen" errors while inserting blueprints.
#[derive(Debug, Error)]
enum InsertTxnError {
    #[error("database error")]
    Diesel(#[from] DieselError),

    #[error(
        "aborting transaction after unexpectedly inserting {count} rows \
         for baseboard {baseboard_id:?} into {table_name}"
    )]
    BadInsertCount {
        table_name: &'static str,
        baseboard_id: Arc<BaseboardId>,
        count: usize,
    },

    #[error("invalid wicket SSH auth reference")]
    WicketSshAuth(#[from] WicketSshAuthRefError),
}

impl From<TransactionError<WicketSshAuthRefError>> for InsertTxnError {
    fn from(err: TransactionError<WicketSshAuthRefError>) -> Self {
        match err {
            TransactionError::Database(err) => Self::Diesel(err),
            TransactionError::CustomError(err) => Self::WicketSshAuth(err),
        }
    }
}

// Insert pending MGS updates for service processors for this blueprint.  These
// include foreign keys into the hw_baseboard_id table that we don't have handy.
// To achieve this, we use the same pattern used during inventory insertion:
//
//   INSERT INTO bp_pending_mgs_update_sp
//       SELECT
//           id
//           [other column values as literals]
//         FROM hw_baseboard_id
//         WHERE part_number = ... AND serial_number = ...;
//
// This way, we don't need to know the id.  The database looks it up for us as
// it does the INSERT.
//
// For each SP component (SP, RoT, RoT bootloader) we will be inserting to a
// different table: bp_pending_mgs_update_sp, bp_pending_mgs_update_rot, or
// bp_pending_mgs_update_rot_bootloader.
async fn insert_pending_mgs_update(
    conn: &async_bb8_diesel::Connection<DbConnection>,
    update: &PendingMgsUpdate,
    blueprint_id: BlueprintUuid,
    log: &Logger,
) -> Result<(), InsertTxnError> {
    match &update.details {
        PendingMgsUpdateDetails::Sp(PendingMgsUpdateSpDetails {
            expected_active_version,
            expected_inactive_version,
        }) => {
            let db_blueprint_id = DbTypedUuid::from(blueprint_id)
                .into_sql::<diesel::sql_types::Uuid>();
            let db_sp_type =
                SpType::from(update.sp_type).into_sql::<SpTypeEnum>();
            let db_slot_id = SpMgsSlot::from(SqlU16::from(update.slot_id))
                .into_sql::<diesel::sql_types::Int4>();
            let db_artifact_hash = ArtifactHash::from(update.artifact_hash)
                .into_sql::<diesel::sql_types::Text>();
            let db_artifact_version =
                DbArtifactVersion::from(update.artifact_version.clone())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_version =
                DbArtifactVersion::from(expected_active_version.clone())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_inactive_version =
                match expected_inactive_version {
                    ExpectedVersion::NoValidVersion => None,
                    ExpectedVersion::Version(v) => {
                        Some(DbArtifactVersion::from(v.clone()))
                    }
                }
                .into_sql::<Nullable<diesel::sql_types::Text>>();

            use nexus_db_schema::schema::hw_baseboard_id::dsl as baseboard_dsl;
            // Skip formatting to prevent rustfmt bailing out.
            #[rustfmt::skip]
            use nexus_db_schema::schema::bp_pending_mgs_update_sp::dsl
                as update_dsl;
            let selection = nexus_db_schema::schema::hw_baseboard_id::table
                .select((
                    db_blueprint_id,
                    baseboard_dsl::id,
                    db_sp_type,
                    db_slot_id,
                    db_artifact_hash,
                    db_artifact_version,
                    db_expected_version,
                    db_expected_inactive_version,
                ))
                .filter(
                    baseboard_dsl::part_number
                        .eq(update.baseboard_id.part_number.clone()),
                )
                .filter(
                    baseboard_dsl::serial_number
                        .eq(update.baseboard_id.serial_number.clone()),
                );
            let count =
                diesel::insert_into(update_dsl::bp_pending_mgs_update_sp)
                    .values(selection)
                    .into_columns((
                        update_dsl::blueprint_id,
                        update_dsl::hw_baseboard_id,
                        update_dsl::sp_type,
                        update_dsl::sp_slot,
                        update_dsl::artifact_sha256,
                        update_dsl::artifact_version,
                        update_dsl::expected_active_version,
                        update_dsl::expected_inactive_version,
                    ))
                    .execute_async(conn)
                    .await?;
            if count != 1 {
                // This should be impossible in practice. We will insert however
                // many rows matched the `baseboard_id` parts of the query
                // above. It can't be more than one 1 because we've filtered on
                // a pair of columns that are unique together. It could only be
                // 0 if the baseboard id had never been seen before in an
                // inventory collection.  But in that case, how did we manage to
                // construct a blueprint with it?
                //
                // This could happen in the test suite or with
                // `reconfigurator-cli`, which both let you create any blueprint
                // you like. In the test suite, the test just has to deal with
                // this behaviour (e.g., by inserting an inventory collection
                // containing this SP). With `reconfigurator-cli`, this amounts
                // to user error.
                error!(log,
                    "blueprint insertion: unexpectedly tried to insert wrong \
                     number of rows into bp_pending_mgs_update_sp \
                     (aborting transaction)";
                    "count" => count,
                    &update.baseboard_id,
                );
                return Err(InsertTxnError::BadInsertCount {
                    table_name: "bp_pending_mgs_update_sp",
                    count,
                    baseboard_id: update.baseboard_id.clone(),
                });
            }

            // This statement is just here to force a compilation error if the
            // set of columns in `bp_pending_mgs_update_sp` changes because that
            // will affect the correctness of the above statement.
            //
            // If you're here because of a compile error, you might be changing
            // the `bp_pending_mgs_update_sp` table. Update the statement below
            // and be sure to update the code above, too!
            let (
                _blueprint_id,
                _hw_baseboard_id,
                _sp_type,
                _sp_slot,
                _artifact_sha256,
                _artifact_version,
                _expected_active_version,
                _expected_inactive_version,
            ) = update_dsl::bp_pending_mgs_update_sp::all_columns();
        }
        PendingMgsUpdateDetails::Rot(PendingMgsUpdateRotDetails {
            expected_active_slot,
            expected_inactive_version,
            expected_persistent_boot_preference,
            expected_pending_persistent_boot_preference,
            expected_transient_boot_preference,
        }) => {
            let db_blueprint_id = DbTypedUuid::from(blueprint_id)
                .into_sql::<diesel::sql_types::Uuid>();
            let db_sp_type =
                SpType::from(update.sp_type).into_sql::<SpTypeEnum>();
            let db_slot_id = SpMgsSlot::from(SqlU16::from(update.slot_id))
                .into_sql::<diesel::sql_types::Int4>();
            let db_artifact_hash = ArtifactHash::from(update.artifact_hash)
                .into_sql::<diesel::sql_types::Text>();
            let db_artifact_version =
                DbArtifactVersion::from(update.artifact_version.clone())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_active_slot =
                HwRotSlot::from(*expected_active_slot.slot())
                    .into_sql::<HwRotSlotEnum>();
            let db_expected_active_version =
                DbArtifactVersion::from(expected_active_slot.version())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_inactive_version =
                match expected_inactive_version {
                    ExpectedVersion::NoValidVersion => None,
                    ExpectedVersion::Version(v) => {
                        Some(DbArtifactVersion::from(v.clone()))
                    }
                }
                .into_sql::<Nullable<diesel::sql_types::Text>>();
            let db_expected_persistent_boot_preference =
                HwRotSlot::from(*expected_persistent_boot_preference)
                    .into_sql::<HwRotSlotEnum>();
            let db_expected_pending_persistent_boot_preference =
                expected_pending_persistent_boot_preference
                    .map(|p| HwRotSlot::from(p))
                    .into_sql::<Nullable<HwRotSlotEnum>>();
            let db_expected_transient_boot_preference =
                expected_transient_boot_preference
                    .map(|p| HwRotSlot::from(p))
                    .into_sql::<Nullable<HwRotSlotEnum>>();

            use nexus_db_schema::schema::hw_baseboard_id::dsl as baseboard_dsl;
            // Skip formatting to prevent rustfmt bailing out.
            #[rustfmt::skip]
            use nexus_db_schema::schema::bp_pending_mgs_update_rot::dsl
                as update_dsl;
            let selection = nexus_db_schema::schema::hw_baseboard_id::table
                .select((
                    db_blueprint_id,
                    baseboard_dsl::id,
                    db_sp_type,
                    db_slot_id,
                    db_artifact_hash,
                    db_artifact_version,
                    db_expected_active_slot,
                    db_expected_active_version,
                    db_expected_inactive_version,
                    db_expected_persistent_boot_preference,
                    db_expected_pending_persistent_boot_preference,
                    db_expected_transient_boot_preference,
                ))
                .filter(
                    baseboard_dsl::part_number
                        .eq(update.baseboard_id.part_number.clone()),
                )
                .filter(
                    baseboard_dsl::serial_number
                        .eq(update.baseboard_id.serial_number.clone()),
                );
            let count =
                diesel::insert_into(update_dsl::bp_pending_mgs_update_rot)
                    .values(selection)
                    .into_columns((
                        update_dsl::blueprint_id,
                        update_dsl::hw_baseboard_id,
                        update_dsl::sp_type,
                        update_dsl::sp_slot,
                        update_dsl::artifact_sha256,
                        update_dsl::artifact_version,
                        update_dsl::expected_active_slot,
                        update_dsl::expected_active_version,
                        update_dsl::expected_inactive_version,
                        update_dsl::expected_persistent_boot_preference,
                        update_dsl::expected_pending_persistent_boot_preference,
                        update_dsl::expected_transient_boot_preference,
                    ))
                    .execute_async(conn)
                    .await?;
            if count != 1 {
                // As with `PendingMgsUpdateDetails::Sp`, this should be
                // impossible in practice.
                error!(log,
                    "blueprint insertion: unexpectedly tried to insert wrong \
                     number of rows into bp_pending_mgs_update_rot \
                     (aborting transaction)";
                    "count" => count,
                    &update.baseboard_id,
                );
                return Err(InsertTxnError::BadInsertCount {
                    table_name: "bp_pending_mgs_update_rot",
                    count,
                    baseboard_id: update.baseboard_id.clone(),
                });
            }

            // This statement is just here to force a compilation error if the
            // set of columns in `bp_pending_mgs_update_rot` changes because
            // that will affect the correctness of the above statement.
            //
            // If you're here because of a compile error, you might be changing
            // the `bp_pending_mgs_update_rot` table. Update the statement below
            // and be sure to update the code above, too!
            let (
                _blueprint_id,
                _hw_baseboard_id,
                _sp_type,
                _sp_slot,
                _artifact_sha256,
                _artifact_version,
                _expected_active_slot,
                _expected_active_version,
                _expected_inactive_version,
                _expected_persistent_boot_preference,
                _expected_pending_persistent_boot_preference,
                _expected_transient_boot_preference,
            ) = update_dsl::bp_pending_mgs_update_rot::all_columns();
        }
        PendingMgsUpdateDetails::RotBootloader(
            PendingMgsUpdateRotBootloaderDetails {
                expected_stage0_version,
                expected_stage0_next_version,
            },
        ) => {
            let db_blueprint_id = DbTypedUuid::from(blueprint_id)
                .into_sql::<diesel::sql_types::Uuid>();
            let db_sp_type =
                SpType::from(update.sp_type).into_sql::<SpTypeEnum>();
            let db_slot_id = SpMgsSlot::from(SqlU16::from(update.slot_id))
                .into_sql::<diesel::sql_types::Int4>();
            let db_artifact_hash = ArtifactHash::from(update.artifact_hash)
                .into_sql::<diesel::sql_types::Text>();
            let db_artifact_version =
                DbArtifactVersion::from(update.artifact_version.clone())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_stage0_version =
                DbArtifactVersion::from(expected_stage0_version.clone())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_stage0_next_version =
                match expected_stage0_next_version {
                    ExpectedVersion::NoValidVersion => None,
                    ExpectedVersion::Version(v) => {
                        Some(DbArtifactVersion::from(v.clone()))
                    }
                }
                .into_sql::<Nullable<diesel::sql_types::Text>>();

            use nexus_db_schema::schema::hw_baseboard_id::dsl as baseboard_dsl;
            // Skip formatting to prevent rustfmt bailing out.
            #[rustfmt::skip]
            use nexus_db_schema::schema::bp_pending_mgs_update_rot_bootloader::dsl
                as update_dsl;
            let selection = nexus_db_schema::schema::hw_baseboard_id::table
                .select((
                    db_blueprint_id,
                    baseboard_dsl::id,
                    db_sp_type,
                    db_slot_id,
                    db_artifact_hash,
                    db_artifact_version,
                    db_expected_stage0_version,
                    db_expected_stage0_next_version,
                ))
                .filter(
                    baseboard_dsl::part_number
                        .eq(update.baseboard_id.part_number.clone()),
                )
                .filter(
                    baseboard_dsl::serial_number
                        .eq(update.baseboard_id.serial_number.clone()),
                );
            let count = diesel::insert_into(
                update_dsl::bp_pending_mgs_update_rot_bootloader,
            )
            .values(selection)
            .into_columns((
                update_dsl::blueprint_id,
                update_dsl::hw_baseboard_id,
                update_dsl::sp_type,
                update_dsl::sp_slot,
                update_dsl::artifact_sha256,
                update_dsl::artifact_version,
                update_dsl::expected_stage0_version,
                update_dsl::expected_stage0_next_version,
            ))
            .execute_async(conn)
            .await?;
            if count != 1 {
                // As with `PendingMgsUpdateDetails::Sp`, this should be
                // impossible in practice.
                error!(log,
                    "blueprint insertion: unexpectedly tried to insert wrong \
                     number of rows into bp_pending_mgs_update_rot_bootloader \
                     (aborting transaction)";
                    "count" => count,
                    &update.baseboard_id,
                );
                return Err(InsertTxnError::BadInsertCount {
                    table_name: "bp_pending_mgs_update_rot_bootloader",
                    count,
                    baseboard_id: update.baseboard_id.clone(),
                });
            }

            // This statement is just here to force a compilation error if the
            // set of columns in `bp_pending_mgs_update_rot_bootloader` changes
            // because that will affect the correctness of the above statement.
            //
            // If you're here because of a compile error, you might be changing
            // the `bp_pending_mgs_update_rot_bootloader` table. Update the
            // statement below and be sure to update the code above, too!
            let (
                _blueprint_id,
                _hw_baseboard_id,
                _sp_type,
                _sp_slot,
                _artifact_sha256,
                _artifact_version,
                _expected_stage0_version,
                _expected_stage0_next_version,
            ) = update_dsl::bp_pending_mgs_update_rot_bootloader::all_columns();
        }
        PendingMgsUpdateDetails::HostPhase1(
            PendingMgsUpdateHostPhase1Details {
                expected_active_phase_1_slot,
                expected_boot_disk,
                expected_active_phase_1_hash,
                expected_active_phase_2_hash,
                expected_inactive_phase_1_hash,
                expected_inactive_phase_2_hash,
                sled_agent_address,
            },
        ) => {
            let db_blueprint_id = DbTypedUuid::from(blueprint_id)
                .into_sql::<diesel::sql_types::Uuid>();
            let db_sp_type =
                SpType::from(update.sp_type).into_sql::<SpTypeEnum>();
            let db_slot_id = SpMgsSlot::from(SqlU16::from(update.slot_id))
                .into_sql::<diesel::sql_types::Int4>();
            let db_artifact_hash = ArtifactHash::from(update.artifact_hash)
                .into_sql::<diesel::sql_types::Text>();
            let db_artifact_version =
                DbArtifactVersion::from(update.artifact_version.clone())
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_active_phase_1_slot =
                HwM2Slot::from(*expected_active_phase_1_slot)
                    .into_sql::<HwM2SlotEnum>();
            let db_expected_boot_disk =
                HwM2Slot::from(*expected_boot_disk).into_sql::<HwM2SlotEnum>();
            let db_expected_active_phase_1_hash =
                ArtifactHash(*expected_active_phase_1_hash)
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_active_phase_2_hash =
                ArtifactHash(*expected_active_phase_2_hash)
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_inactive_phase_1_hash =
                ArtifactHash(*expected_inactive_phase_1_hash)
                    .into_sql::<diesel::sql_types::Text>();
            let db_expected_inactive_phase_2_hash =
                ArtifactHash(*expected_inactive_phase_2_hash)
                    .into_sql::<diesel::sql_types::Text>();
            let db_sled_agent_ip = Ipv6Addr::from(sled_agent_address.ip())
                .into_sql::<diesel::sql_types::Inet>();
            let db_sled_agent_port =
                SqlU16(sled_agent_address.port()).into_sql::<sql_types::Int4>();

            use nexus_db_schema::schema::hw_baseboard_id::dsl as baseboard_dsl;
            // Skip formatting to prevent rustfmt bailing out.
            #[rustfmt::skip]
            use nexus_db_schema::schema::bp_pending_mgs_update_host_phase_1::dsl
                as update_dsl;
            let selection = nexus_db_schema::schema::hw_baseboard_id::table
                .select((
                    db_blueprint_id,
                    baseboard_dsl::id,
                    db_sp_type,
                    db_slot_id,
                    db_artifact_hash,
                    db_artifact_version,
                    db_expected_active_phase_1_slot,
                    db_expected_boot_disk,
                    db_expected_active_phase_1_hash,
                    db_expected_active_phase_2_hash,
                    db_expected_inactive_phase_1_hash,
                    db_expected_inactive_phase_2_hash,
                    db_sled_agent_ip,
                    db_sled_agent_port,
                ))
                .filter(
                    baseboard_dsl::part_number
                        .eq(update.baseboard_id.part_number.clone()),
                )
                .filter(
                    baseboard_dsl::serial_number
                        .eq(update.baseboard_id.serial_number.clone()),
                );
            let count = diesel::insert_into(
                update_dsl::bp_pending_mgs_update_host_phase_1,
            )
            .values(selection)
            .into_columns((
                update_dsl::blueprint_id,
                update_dsl::hw_baseboard_id,
                update_dsl::sp_type,
                update_dsl::sp_slot,
                update_dsl::artifact_sha256,
                update_dsl::artifact_version,
                update_dsl::expected_active_phase_1_slot,
                update_dsl::expected_boot_disk,
                update_dsl::expected_active_phase_1_hash,
                update_dsl::expected_active_phase_2_hash,
                update_dsl::expected_inactive_phase_1_hash,
                update_dsl::expected_inactive_phase_2_hash,
                update_dsl::sled_agent_ip,
                update_dsl::sled_agent_port,
            ))
            .execute_async(conn)
            .await?;
            if count != 1 {
                // As with `PendingMgsUpdateDetails::Sp`, this should be
                // impossible in practice.
                error!(
                    log,
                    "blueprint insertion: unexpectedly tried to \
                     insert wrong number of rows into \
                     bp_pending_mgs_update_host_phase_1 (aborting transaction)";
                    "count" => count,
                    &update.baseboard_id,
                );
                return Err(InsertTxnError::BadInsertCount {
                    table_name: "bp_pending_mgs_update_host_phase_1",
                    count,
                    baseboard_id: update.baseboard_id.clone(),
                });
            }

            // This statement is just here to force a compilation error if the
            // set of columns in `bp_pending_mgs_update_host_phase_1` changes
            // because that will affect the correctness of the above statement.
            //
            // If you're here because of a compile error, you might be changing
            // the `bp_pending_mgs_update_host_phase_1` table. Update the
            // statement below and be sure to update the code above, too!
            let (
                _blueprint_id,
                _hw_baseboard_id,
                _sp_type,
                _sp_slot,
                _artifact_sha256,
                _artifact_version,
                _expected_active_phase_1_slot,
                _expected_boot_disk,
                _expected_active_phase_1_hash,
                _expected_active_phase_2_hash,
                _expected_inactive_phase_1_hash,
                _expected_inactive_phase_2_hash,
                _sled_agent_ip,
                _sled_agent_port,
            ) = update_dsl::bp_pending_mgs_update_host_phase_1::all_columns();
        }
    }
    Ok(())
}

// Helper to process BpPendingMgsUpdateComponent rows
fn process_update_row<T>(
    row: T,
    baseboards_by_id: &BTreeMap<DbBaseboardUuid, Arc<BaseboardId>>,
    pending_mgs_updates: &mut PendingMgsUpdates,
    blueprint_id: &TypedUuid<BlueprintKind>,
) -> Result<(), Error>
where
    T: BpPendingMgsUpdateComponent,
{
    let Some(baseboard) = baseboards_by_id.get(&row.hw_baseboard_id()) else {
        // This should be impossible.
        return Err(Error::internal_error(&format!(
            "loading blueprint {}: missing baseboard that we should \
             have fetched: {}",
            blueprint_id,
            row.hw_baseboard_id()
        )));
    };

    let update = row.into_generic(baseboard.clone());
    if let Some(previous) = pending_mgs_updates.insert(update) {
        // This should be impossible.
        return Err(Error::internal_error(&format!(
            "blueprint {}: found multiple pending updates for \
             baseboard {:?}",
            blueprint_id, previous.baseboard_id
        )));
    }
    Ok(())
}

// Helper to create an `authz::Blueprint` for a specific blueprint ID
fn authz_blueprint_from_id(blueprint_id: BlueprintUuid) -> authz::Blueprint {
    let blueprint_id = blueprint_id.into_untyped_uuid();
    authz::Blueprint::new(
        authz::FLEET,
        blueprint_id,
        LookupType::ById(blueprint_id),
    )
}

/// Errors returned by [`DataStore::blueprint_target_set_current`]
#[derive(Debug, Error, PartialEq)]
pub enum BlueprintTargetSetError {
    /// The requested target blueprint ID does not exist in the blueprint table.
    #[error("blueprint {0} does not exist")]
    NoSuchBlueprint(BlueprintUuid),
    /// The requested target blueprint's parent does not match the current
    /// target.
    ///
    /// This is expected when multiple Nexus instances plan concurrently from
    /// the same parent blueprint and another one made its blueprint the target
    /// first.
    #[error(
        "blueprint {0}'s parent blueprint is not the current target blueprint"
    )]
    ParentNotTarget(BlueprintUuid),
    /// Any other error
    #[error(transparent)]
    Other(Error),
}

impl From<Error> for BlueprintTargetSetError {
    fn from(error: Error) -> Self {
        BlueprintTargetSetError::Other(error)
    }
}

impl From<BlueprintTargetSetError> for Error {
    fn from(value: BlueprintTargetSetError) -> Self {
        match value {
            BlueprintTargetSetError::NoSuchBlueprint(id) => {
                Error::not_found_by_id(
                    ResourceType::Blueprint,
                    id.as_untyped_uuid(),
                )
            }
            BlueprintTargetSetError::ParentNotTarget(id) => {
                Error::invalid_request(format!(
                    "Blueprint {id}'s parent blueprint is not the current \
                     target blueprint"
                ))
            }
            BlueprintTargetSetError::Other(e) => e,
        }
    }
}

// Uncastable sentinel used to detect we attempt to make a blueprint the target
// when it does not exist in the blueprint table.
const NO_SUCH_BLUEPRINT_SENTINEL: &str = "no-such-blueprint";

// Uncastable sentinel used to detect we attempt to make a blueprint the target
// when its parent_blueprint_id is not the current target.
const PARENT_NOT_TARGET_SENTINEL: &str = "parent-not-target";

// Error messages generated from the above sentinel values.
const NO_SUCH_BLUEPRINT_ERROR_MESSAGE: &str = "could not parse \"no-such-blueprint\" as type uuid: \
     uuid: incorrect UUID length: no-such-blueprint";
const PARENT_NOT_TARGET_ERROR_MESSAGE: &str = "could not parse \"parent-not-target\" as type uuid: \
     uuid: incorrect UUID length: parent-not-target";

fn decode_target_insert_error(
    target_id: BlueprintUuid,
    err: DieselError,
) -> BlueprintTargetSetError {
    match err {
        DieselError::DatabaseError(DatabaseErrorKind::Unknown, info)
            if info.message() == NO_SUCH_BLUEPRINT_ERROR_MESSAGE =>
        {
            BlueprintTargetSetError::NoSuchBlueprint(target_id)
        }
        DieselError::DatabaseError(DatabaseErrorKind::Unknown, info)
            if info.message() == PARENT_NOT_TARGET_ERROR_MESSAGE =>
        {
            BlueprintTargetSetError::ParentNotTarget(target_id)
        }
        other => BlueprintTargetSetError::Other(public_error_from_diesel(
            other,
            ErrorHandler::Server,
        )),
    }
}

/// Query to insert a new current target blueprint.
///
/// The `bp_target` table's primary key is the `version` field, and we enforce
/// the following invariants:
///
/// * The first "current target" blueprint is assigned version 1.
/// * In order to be inserted as the first current target blueprint, a
///   blueprint must have a parent_blueprint_id of NULL.
/// * After the first, any subsequent blueprint can only be assigned as the
///   current target if its parent_blueprint_id is the current target blueprint.
/// * When inserting a new child blueprint as the current target, it is assigned
///   a version of 1 + its parent's version.
///
/// The result of this is a linear history of blueprints, where each target is a
/// direct child of the previous current target. Enforcing the above has some
/// subtleties (particularly around handling the "first blueprint with no
/// parent" case). These are expanded on below through inline comments on the
/// query we generate. See `tests/output/insert_target_blueprint_query.sql`
/// for the full generated SQL.
fn insert_target_query(
    target_id: BlueprintUuid,
    enabled: bool,
    time_made_target: DateTime<Utc>,
) -> TypedSqlQuery<()> {
    let mut builder = QueryBuilder::new();
    let target_id = *target_id.as_untyped_uuid();

    // `current_target`: fetch the current target (row with max version
    // in bp_target).
    builder.sql(
        "WITH \
        current_target AS ( \
          SELECT \
            version, \
            blueprint_id \
          FROM bp_target \
          ORDER BY version DESC \
          LIMIT 1 \
        ), ",
    );

    // `check_validity`: error-checking CTE. Uses the CAST(... AS UUID)
    // trick with non-UUID sentinel values to produce runtime errors for
    // specific failure cases. These checks aren't required for correct
    // behavior by the insert below — if we removed them, the insert would
    // simply insert 0 rows — but they make it easier to report specific
    // problems to our caller.
    //
    // Cases checked:
    //   - 'no-such-blueprint': the blueprint ID we're being told to set
    //     as the target doesn't exist in the blueprint table.
    //   - 'parent-not-target': checks whether the new target's parent
    //     matches the current target. Two sub-cases: (1) common case —
    //     the new target has a parent; does it match the current target
    //     ID? (2) bootstrap — the new target has no parent; there must
    //     be no current target at all. If either check fails, we return
    //     'parent-not-target'.
    builder
        .sql(
            "check_validity AS MATERIALIZED ( \
          SELECT \
            CAST( \
              IF( \
                (SELECT id FROM blueprint WHERE id = ",
        )
        .param()
        .bind::<sql_types::Uuid, _>(target_id)
        .sql(") IS NULL, '")
        .sql(NO_SUCH_BLUEPRINT_SENTINEL)
        .sql(
            "', \
                IF( \
                  (SELECT parent_blueprint_id FROM blueprint, current_target \
                   WHERE id = ",
        )
        .param()
        .bind::<sql_types::Uuid, _>(target_id)
        .sql(
            " \
                   AND current_target.blueprint_id = parent_blueprint_id \
                  ) IS NOT NULL \
                  OR \
                  (SELECT 1 FROM blueprint \
                   WHERE id = ",
        )
        .param()
        .bind::<sql_types::Uuid, _>(target_id)
        .sql(
            " \
                   AND parent_blueprint_id IS NULL \
                   AND NOT EXISTS (SELECT version FROM current_target) \
                  ) = 1, ",
        );

    // Workaround: sometime between CRDB v22.1.9 and v22.2.19, the type
    // checker became too smart for the CAST(... AS UUID) error-checking
    // gadget — it infers that the target_id must be a UUID and tries to
    // parse the sentinel strings as UUIDs during type checking, causing
    // the query to always fail. Casting the UUID to text here defeats
    // this inference, allowing the sentinels to survive type checking and
    // only be cast to UUIDs at runtime in the failure cases.
    builder
        .sql("CAST(")
        .param()
        .bind::<sql_types::Uuid, _>(target_id)
        .sql(" AS text), '")
        .sql(PARENT_NOT_TARGET_SENTINEL)
        .sql(
            "' \
                ) \
              ) AS UUID \
            ) \
        ), ",
        );

    // `new_target`: determine the new version number to use — either 1
    // if this is the first blueprint being made the current target, or
    // 1 higher than the previous target's version. The final clauses of
    // each WHERE repeat the checks from `check_validity`, and will cause
    // this subquery to return no rows if the new target should not be set.
    builder.sql(
        "new_target AS ( \
          SELECT 1 AS new_version FROM blueprint \
          WHERE id = ",
    )
    .param()
    .bind::<sql_types::Uuid, _>(target_id)
    .sql(
        " \
          AND parent_blueprint_id IS NULL \
          AND NOT EXISTS (SELECT version FROM current_target) \
          UNION \
          SELECT current_target.version + 1 \
          FROM current_target, blueprint \
          WHERE id = ",
    )
    .param()
    .bind::<sql_types::Uuid, _>(target_id)
    .sql(
        " \
          AND parent_blueprint_id IS NOT NULL \
          AND parent_blueprint_id = current_target.blueprint_id \
        ) \
        INSERT INTO bp_target(version, blueprint_id, enabled, time_made_target) \
        SELECT new_target.new_version, ",
    )
    .param()
    .bind::<sql_types::Uuid, _>(target_id)
    .sql(", ")
    .param()
    .bind::<sql_types::Bool, _>(enabled)
    .sql(", ")
    .param()
    .bind::<sql_types::Timestamptz, _>(time_made_target)
    .sql(" FROM new_target");

    builder.query()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::create_service_ip_pool;
    use crate::db::raw_query_builder::QueryBuilder;
    use assert_matches::assert_matches;
    use gateway_types::rot::RotSlot;
    use nexus_inventory::now_db_precision;
    use nexus_reconfigurator_planning::blueprint_builder::BlueprintBuilder;
    use nexus_reconfigurator_planning::blueprint_builder::Ensure;
    use nexus_reconfigurator_planning::blueprint_builder::EnsureMultiple;
    use nexus_reconfigurator_planning::example::ExampleSystemBuilder;
    use nexus_reconfigurator_planning::example::example;
    use nexus_reconfigurator_planning::planner::Planner;
    use nexus_reconfigurator_planning::planner::PlannerRng;
    use nexus_types::deployment::BlueprintArtifactVersion;
    use nexus_types::deployment::BlueprintHostPhase2DesiredContents;
    use nexus_types::deployment::BlueprintHostPhase2DesiredSlots;
    use nexus_types::deployment::BlueprintPhysicalDiskDisposition;
    use nexus_types::deployment::BlueprintSledUpdateDisposition;
    use nexus_types::deployment::BlueprintSledUpdateDispositionKind;
    use nexus_types::deployment::BlueprintZoneConfig;
    use nexus_types::deployment::BlueprintZoneDisposition;
    use nexus_types::deployment::BlueprintZoneImageSource;
    use nexus_types::deployment::BlueprintZoneType;
    use nexus_types::deployment::ExpectedActiveRotSlot;
    use nexus_types::deployment::OmicronZoneExternalFloatingIp;
    use nexus_types::deployment::OmicronZoneExternalFloatingIps;
    use nexus_types::deployment::PendingMgsUpdate;
    use nexus_types::deployment::PlanningInput;
    use nexus_types::deployment::ReconfiguratorDisruptionPolicy;
    use nexus_types::deployment::ReflectsCollection;
    use nexus_types::deployment::SledDetails;
    use nexus_types::deployment::SledDisk;
    use nexus_types::deployment::SledFilter;
    use nexus_types::deployment::SledResources;
    use nexus_types::deployment::blueprint_zone_type;
    use nexus_types::external_api::physical_disk::{
        PhysicalDiskPolicy, PhysicalDiskState,
    };
    use nexus_types::external_api::sled::{SledPolicy, SledState};
    use nexus_types::inventory::Collection;
    use nexus_types::tuf_repo::TufRepoDescription;
    use omicron_common::address::IpRange;
    use omicron_common::address::Ipv6Subnet;
    use omicron_common::api::external::Vni;
    use omicron_common::api::internal::shared::PrivateIpConfig;
    use omicron_common::api::internal::shared::PrivateIpv4Config;
    use omicron_common::api::internal::shared::PrivateIpv6Config;
    use omicron_common::zpool_name::ZpoolName;
    use omicron_generation_kinds::NexusGeneration;
    use omicron_test_utils::dev;
    use omicron_test_utils::dev::poll::CondCheckError;
    use omicron_test_utils::dev::poll::wait_for_condition;
    use omicron_uuid_kinds::ExternalIpUuid;
    use omicron_uuid_kinds::OmicronZoneUuid;
    use omicron_uuid_kinds::PhysicalDiskUuid;
    use omicron_uuid_kinds::SledUuid;
    use omicron_uuid_kinds::ZpoolUuid;
    use pretty_assertions::assert_eq;
    use rand::Rng;
    use sled_agent_types::disk::DiskIdentity;
    use sled_agent_types::disk::M2Slot;
    use sled_agent_types::inventory::NetworkInterface;
    use sled_agent_types::inventory::NetworkInterfaceKind;
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::mem;
    use std::net::Ipv6Addr;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tufaceous_artifact::Artifact;
    use tufaceous_artifact::ArtifactHash;
    use tufaceous_artifact::ArtifactSet;
    use tufaceous_artifact::ArtifactVersion;
    use tufaceous_artifact::KnownArtifactTags;
    use tufaceous_artifact::OsPhase2Tags;
    use tufaceous_artifact::OsVariant;
    use tufaceous_artifact::ZoneTags;
    use uuid::Uuid;

    #[derive(Default)]
    pub struct NetworkResourceControlFlow {
        pub target_check_done: Option<Arc<AtomicBool>>,
        pub should_write_data: Option<Arc<AtomicBool>>,
    }

    // Check that all the subtables related to blueprints have been pruned of a specific
    // blueprint ID. Uses the shared BlueprintTableCounts struct.
    async fn ensure_blueprint_fully_deleted(
        datastore: &DataStore,
        blueprint_id: BlueprintUuid,
    ) {
        let counts = BlueprintTableCounts::new(datastore, blueprint_id).await;

        // All tables should be empty (no exceptions for deleted blueprints)
        assert!(
            counts.all_empty(),
            "Blueprint {blueprint_id} not fully deleted. Non-empty tables: {:?}",
            counts.non_empty_tables()
        );
    }

    // Create a fake set of `SledDetails`, either with a subnet matching
    // `ip` or with an arbitrary one.
    fn fake_sled_details(ip: Option<Ipv6Addr>) -> SledDetails {
        let zpools = (0..4)
            .map(|i| {
                (
                    ZpoolUuid::new_v4(),
                    SledDisk {
                        disk_identity: DiskIdentity {
                            vendor: String::from("v"),
                            serial: format!("s-{i}"),
                            model: String::from("m"),
                        },
                        disk_id: PhysicalDiskUuid::new_v4(),
                        policy: PhysicalDiskPolicy::InService,
                        state: PhysicalDiskState::Active,
                    },
                )
            })
            .collect();
        let ip = ip.unwrap_or_else(|| rand::rng().random::<u128>().into());
        let resources = SledResources { zpools, subnet: Ipv6Subnet::new(ip) };
        SledDetails {
            policy: SledPolicy::provisionable(),
            state: SledState::Active,
            resources,
            baseboard_id: BaseboardId {
                part_number: String::from("unused"),
                serial_number: String::from("unused"),
            },
        }
    }

    fn representative(
        log: &Logger,
        test_name: &str,
    ) -> (Collection, PlanningInput, Blueprint) {
        // We'll start with an example system.
        let (mut base_collection, planning_input, mut blueprint) =
            example(log, test_name);

        // Take a more thorough collection representative (includes SPs,
        // etc.)...
        let mut collection =
            nexus_inventory::examples::representative().builder.build();

        // ... and replace its sled agent and Omicron zones with those from our
        // example system.
        mem::swap(
            &mut collection.sled_agents,
            &mut base_collection.sled_agents,
        );

        // Treat this blueprint as the initial blueprint for the system.
        blueprint.parent_blueprint_id = None;

        (collection, planning_input, blueprint)
    }

    async fn blueprint_list_all_ids(
        opctx: &OpContext,
        datastore: &DataStore,
    ) -> Vec<BlueprintUuid> {
        datastore
            .blueprints_list(opctx, &DataPageParams::max_page())
            .await
            .unwrap()
            .into_iter()
            .map(|bp| bp.id)
            .collect()
    }

    #[tokio::test]
    async fn test_empty_blueprint() {
        // Setup
        let logctx = dev::test_setup_log("test_empty_blueprint");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create an empty blueprint from it
        let blueprint1 = BlueprintBuilder::build_empty("test");
        let authz_blueprint = authz_blueprint_from_id(blueprint1.id);

        // Trying to read it from the database should fail with the relevant
        // "not found" error.
        let err = datastore
            .blueprint_read(&opctx, &authz_blueprint)
            .await
            .unwrap_err();
        assert_eq!(err, authz_blueprint.not_found());

        // Write it to the database and read it back.
        datastore
            .blueprint_insert(&opctx, &blueprint1)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint)
            .await
            .expect("failed to read blueprint back");
        assert_eq!(blueprint1, blueprint_read);
        assert_eq!(
            blueprint_list_all_ids(&opctx, &datastore).await,
            [blueprint1.id]
        );

        // There ought to be no sleds and no parent blueprint.
        assert_eq!(blueprint1.sleds.len(), 0);
        assert_eq!(blueprint1.parent_blueprint_id, None);

        // Trying to insert the same blueprint again should fail.
        let err =
            datastore.blueprint_insert(&opctx, &blueprint1).await.unwrap_err();
        assert!(err.to_string().contains("duplicate key"));

        // We could try to test deleting this blueprint, but deletion checks
        // that the blueprint being deleted isn't the current target, and we
        // haven't set a current target at all as part of this test. Instead of
        // going through the motions of creating another blueprint and making it
        // the target just to test deletion, we'll end this test here, and rely
        // on other tests to check blueprint deletion.

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_blueprint_zone_multiple_external_ips_round_trip() {
        const TEST_NAME: &str =
            "test_blueprint_zone_multiple_external_ips_round_trip";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (_collection, _planning_input, mut blueprint) =
            representative(&logctx.log, TEST_NAME);
        let authz_blueprint = authz_blueprint_from_id(blueprint.id);

        // Give a Nexus zone a second external IP by hand.
        let second_ip = "192.0.2.222".parse::<std::net::IpAddr>().unwrap();
        let second_id = ExternalIpUuid::new_v4();
        let mut expected_ips = BTreeSet::new();
        let mut nexus_zone_id = None;
        'outer: for sled in blueprint.sleds.values_mut() {
            for mut zone in sled.zones.iter_mut() {
                if let BlueprintZoneType::Nexus(nexus) = &mut zone.zone_type {
                    let mut ips: Vec<_> =
                        nexus.external_ips.iter().copied().collect();
                    ips.push(OmicronZoneExternalFloatingIp {
                        id: second_id,
                        ip: second_ip,
                    });
                    expected_ips = BTreeSet::from_iter(ips.iter().copied());
                    let ips = iddqd::IdOrdMap::from_iter_unique(ips)
                        .expect("external IPs are distinct");
                    nexus.external_ips =
                        OmicronZoneExternalFloatingIps::new(ips)
                            .expect("two external IPs is valid");
                    nexus_zone_id = Some(zone.id);
                    break 'outer;
                }
            }
        }
        let nexus_zone_id =
            nexus_zone_id.expect("representative blueprint has a Nexus zone");

        datastore
            .blueprint_insert(&opctx, &blueprint)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint)
            .await
            .expect("blueprint with multiple external IPs reads back");
        assert_eq!(blueprint, blueprint_read);

        // Re-read the Nexus zone and check it still has both external IPs.
        let zone = blueprint_read
            .sleds
            .values()
            .flat_map(|sled| sled.zones.iter())
            .find(|zone| zone.id == nexus_zone_id)
            .expect("the modified Nexus zone");
        let BlueprintZoneType::Nexus(nexus) = &zone.zone_type else {
            panic!("expected a Nexus zone");
        };
        let actual_ips: BTreeSet<_> =
            nexus.external_ips.iter().copied().collect();
        assert_eq!(
            actual_ips, expected_ips,
            "all external IPs should survive the round trip",
        );
        assert_eq!(
            actual_ips.len(),
            2,
            "expected two external IPs, got {actual_ips:?}"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Blueprints store only the generation of each sled's wicket SSH auth
    // setting. Inserting one must fail if that generation isn't in the
    // `wicket_ssh_auth*` tables with identical contents; otherwise we'd store a
    // blueprint that can't be read back (or that reads back differently).
    #[tokio::test]
    async fn test_blueprint_insert_validates_wicket_ssh_auth() {
        use sled_agent_types::inventory::WicketSshAuthKind;

        const TEST_NAME: &str =
            "test_blueprint_insert_validates_wicket_ssh_auth";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (_, _, blueprint) = representative(&logctx.log, TEST_NAME);
        assert!(
            blueprint.sleds.len() >= 2,
            "test requires a blueprint with at least two sleds"
        );
        let initial = WicketSshAuth::initial();
        let gen2 = initial.generation.next();
        let public_keys = |generation, allow_support_keys| WicketSshAuth {
            generation,
            kind: WicketSshAuthKind::PublicKeys {
                authorized_keys: BTreeSet::new(),
                allow_support_keys,
            },
        };

        let insert_err = |bad: Blueprint| async move {
            let err = datastore
                .blueprint_insert(&opctx, &bad)
                .await
                .expect_err("blueprint insert should fail");
            match err {
                Error::InternalError { internal_message } => internal_message,
                other => panic!("unexpected error: {other:?}"),
            }
        };

        // Reference a generation that doesn't exist.
        let mut bad = blueprint.clone();
        for sled in bad.sleds.values_mut() {
            sled.wicket_ssh_auth = public_keys(gen2, true);
        }
        let message = insert_err(bad).await;
        assert!(
            message.contains(&format!("wicket SSH auth generation {gen2}"))
                && message.contains("does not exist"),
            "unexpected message: {message}"
        );

        // Reference a generation that exists, but with different contents.
        let mut bad = blueprint.clone();
        for sled in bad.sleds.values_mut() {
            sled.wicket_ssh_auth = public_keys(initial.generation, true);
        }
        let message = insert_err(bad).await;
        assert!(
            message.contains("has different contents than the stored setting"),
            "unexpected message: {message}"
        );

        // Two sleds claiming different contents for the same generation.
        let mut bad = blueprint.clone();
        for (i, sled) in bad.sleds.values_mut().enumerate() {
            sled.wicket_ssh_auth = public_keys(gen2, i % 2 == 0);
        }
        let message = insert_err(bad).await;
        assert!(
            message.contains("has different contents as referenced by"),
            "unexpected message: {message}"
        );

        datastore
            .blueprint_insert(&opctx, &blueprint)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint_from_id(blueprint.id))
            .await
            .expect("failed to read blueprint back");
        assert_eq!(blueprint, blueprint_read);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_blueprint_wicket_ssh_auth_round_trip() {
        use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthCreate;
        use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthKind;

        const TEST_NAME: &str = "test_blueprint_wicket_ssh_auth_round_trip";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let initial = WicketSshAuth::initial();
        let gen2: WicketSshAuth = datastore
            .wicket_ssh_auth_insert(
                opctx,
                WicketSshAuthCreate {
                    description: "test gen 2".into(),
                    kind: WicketSshAuthKind::PublicKeys {
                        authorized_keys: Vec::new(),
                        allow_support_keys: true,
                    },
                }
                .try_into()
                .unwrap(),
            )
            .await
            .unwrap()
            .into();

        let (_, _, mut blueprint) = representative(&logctx.log, TEST_NAME);
        assert!(
            blueprint.sleds.len() >= 2,
            "test requires a blueprint with at least two sleds"
        );
        for (i, sled) in blueprint.sleds.values_mut().enumerate() {
            sled.wicket_ssh_auth =
                if i % 2 == 0 { gen2.clone() } else { initial.clone() };
        }

        datastore
            .blueprint_insert(&opctx, &blueprint)
            .await
            .expect("failed to insert blueprint");
        let authz_blueprint = authz_blueprint_from_id(blueprint.id);
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint)
            .await
            .expect("failed to read blueprint back");
        assert_eq!(blueprint, blueprint_read);

        // If a blueprint sled config somehow refers to a generation that
        // doesn't exist, reading the blueprint will fail. This should be
        // impossible, and on top of that inserts guard against this, so we have
        // to go behind the datastore's back to test that trying to read such a
        // blueprint emits a reasonable error message.
        let sled_id = *blueprint.sleds.keys().next().unwrap();
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let nupdated = diesel::sql_query(format!(
            "UPDATE omicron.public.bp_sled_metadata \
             SET wicket_ssh_auth_generation = 99 \
             WHERE blueprint_id = '{}' AND sled_id = '{}'",
            blueprint.id, sled_id,
        ))
        .execute_async(&*conn)
        .await
        .expect("updated bp_sled_metadata");
        assert_eq!(nupdated, 1);
        let err = datastore
            .blueprint_read(&opctx, &authz_blueprint)
            .await
            .expect_err("blueprint read should fail");
        match err {
            Error::InternalError { internal_message } => assert!(
                internal_message.contains(
                    "refers to nonexistent wicket SSH auth generation 99"
                ),
                "unexpected message: {internal_message}"
            ),
            other => panic!("unexpected error: {other:?}"),
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_measurement_blueprint() {
        const TEST_NAME: &str = "test_measurement_blueprint";
        // Setup
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a cohesive representative collection/policy/blueprint
        let (_, planning_input, blueprint1) =
            representative(&logctx.log, TEST_NAME);
        let authz_blueprint1 = authz_blueprint_from_id(blueprint1.id);

        // Write it to the database and read it back.
        datastore
            .blueprint_insert(&opctx, &blueprint1)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint1)
            .await
            .expect("failed to read collection back");

        for (_, s) in blueprint_read.sleds {
            assert!(s.measurements == BlueprintMeasurements::Unknown);
        }

        const ARTIFACT_VERSION_1: ArtifactVersion =
            ArtifactVersion::new_const("1.0.0");
        const ARTIFACT_VERSION_2: ArtifactVersion =
            ArtifactVersion::new_const("2.0.0");
        const MEASUREMENT_ARTIFACT_HASH_1: ArtifactHash = ArtifactHash([3; 32]);
        const MEASUREMENT_ARTIFACT_HASH_2: ArtifactHash = ArtifactHash([4; 32]);
        const MEASUREMENT_ARTIFACT_HASH_3: ArtifactHash = ArtifactHash([5; 32]);

        const SYSTEM_VERSION: semver::Version = semver::Version::new(0, 0, 1);
        const SYSTEM_HASH: ArtifactHash = ArtifactHash([6; 32]);

        let tuf_repo = TufRepoDescription {
            artifacts: ArtifactSet::from([
                Artifact {
                    version: ARTIFACT_VERSION_1,
                    tags: KnownArtifactTags::MeasurementCorpus
                        .to_tags()
                        .unwrap(),
                    hash: MEASUREMENT_ARTIFACT_HASH_1,
                    length: 0,
                },
                Artifact {
                    version: ARTIFACT_VERSION_1,
                    tags: KnownArtifactTags::MeasurementCorpus
                        .to_tags()
                        .unwrap(),
                    hash: MEASUREMENT_ARTIFACT_HASH_2,
                    length: 0,
                },
                Artifact {
                    version: ARTIFACT_VERSION_2,
                    tags: KnownArtifactTags::MeasurementCorpus
                        .to_tags()
                        .unwrap(),
                    hash: MEASUREMENT_ARTIFACT_HASH_3,
                    length: 0,
                },
            ]),
            metadata: BTreeMap::new(),
            system_version: SYSTEM_VERSION,
            hash: SYSTEM_HASH,
            file_name: String::new(),
        };

        // Add rows to the tuf_artifact table to test version lookups.
        {
            // Add measurement artifacts.
            datastore
                .tuf_repo_insert(opctx, &tuf_repo)
                .await
                .expect("inserted TUF repo");
        }

        let mut builder = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint1,
            ReflectsCollection::Indeterminate,
            "test2",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder");

        let measurements = tuf_repo
            .artifacts
            .get_all(&KnownArtifactTags::MeasurementCorpus)
            .iter()
            .map(|artifact| BlueprintSingleMeasurement {
                version: BlueprintArtifactVersion::Available {
                    version: artifact.version.clone(),
                },
                hash: artifact.hash,
            })
            .collect::<BTreeSet<_>>();

        assert_eq!(measurements.len(), 3);

        let artifacts = BlueprintArtifactMeasurements::new(measurements)
            .expect("this is non-zero");

        let artifacts_measurements =
            BlueprintMeasurements::Artifacts { artifacts: artifacts.clone() };
        for (s, _) in planning_input.all_sleds(SledFilter::InService) {
            builder
                .sled_set_measurements(s, artifacts_measurements.clone())
                .expect("set measurements");
        }

        let blueprint2 = builder.build(BlueprintSource::Test);
        let authz_blueprint2 = authz_blueprint_from_id(blueprint2.id);
        // Write it to the database and read it back.
        datastore
            .blueprint_insert(&opctx, &blueprint2)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint2)
            .await
            .expect("failed to read collection back");

        let sleds_with_measurements = blueprint2
            .sleds
            .values()
            .filter(|s| s.measurements == artifacts_measurements)
            .count();
        assert!(
            sleds_with_measurements >= 2,
            "at least two sleds share the same measurement hashes, \
             found {sleds_with_measurements}",
        );
        for batch_size in [1, 2] {
            let batched_read = datastore
                .blueprint_read_batched(
                    &opctx,
                    &authz_blueprint2,
                    NonZeroU32::new(batch_size).unwrap(),
                )
                .await
                .unwrap_or_else(|error| {
                    panic!(
                        "read back blueprint with batch size {batch_size}: \
                         {}",
                        InlineErrorChain::new(&error),
                    )
                });
            assert_eq!(
                blueprint2, batched_read,
                "blueprint read with batch size {batch_size} matches what \
                 was written",
            );
        }

        for (_, s) in blueprint_read.sleds {
            match s.measurements {
                BlueprintMeasurements::InstallDataset => {
                    panic!("Failed to pickup measurements")
                }
                BlueprintMeasurements::Artifacts {
                    artifacts: found_artifacts,
                } => {
                    assert_eq!(artifacts, found_artifacts);
                }
                BlueprintMeasurements::Unknown => {
                    panic!("We should not be unknown")
                }
            }
        }
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_representative_blueprint() {
        const TEST_NAME: &str = "test_representative_blueprint";
        // Setup
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a cohesive representative collection/policy/blueprint
        let (collection, planning_input, mut blueprint1) =
            representative(&logctx.log, TEST_NAME);

        // The planner does not currently set a non-default
        // `update_disposition`, so flip one sled to `Evacuating` by hand to
        // ensure we test roundtripping through SQL. We also bump the generation
        // away from its initial value so that we exercise roundtripping a
        // non-initial generation too.
        {
            let sled = blueprint1
                .sleds
                .values_mut()
                .next()
                .expect("representative blueprint has at least one sled");
            sled.update_disposition = BlueprintSledUpdateDisposition {
                generation: sled.update_disposition.generation.next(),
                kind: BlueprintSledUpdateDispositionKind::Evacuating {
                    policy: ReconfiguratorDisruptionPolicy::MigrateOrTerminate,
                },
            };
        }

        // This blueprint was not produced by the planner, so it starts out not
        // reflecting any particular collection.  Set a specific collection by
        // hand to ensure that we test roundtripping one through SQL.
        blueprint1.reflects_collection = ReflectsCollection::from(&collection);

        let authz_blueprint1 = authz_blueprint_from_id(blueprint1.id);

        // Write it to the database and read it back.
        datastore
            .blueprint_insert(&opctx, &blueprint1)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint1)
            .await
            .expect("failed to read collection back");
        assert_eq!(blueprint1, blueprint_read);
        assert_eq!(
            blueprint_list_all_ids(&opctx, &datastore).await,
            [blueprint1.id]
        );

        // Ensure every bp_* table received at least one row for this blueprint (issue #8455).
        ensure_blueprint_fully_populated(&datastore, blueprint1.id).await;

        // Check the number of blueprint elements against our collection.
        assert_eq!(
            blueprint1.sleds.len(),
            planning_input.all_sled_ids(SledFilter::Commissioned).count(),
        );
        assert_eq!(blueprint1.sleds.len(), collection.sled_agents.len());
        assert_eq!(
            blueprint1.in_service_zones().count(),
            collection.all_ledgered_omicron_zones().count()
        );
        // All zones should be in service.
        assert_all_zones_in_service(&blueprint1);
        assert_eq!(blueprint1.parent_blueprint_id, None);

        // Set blueprint1 as the current target, and ensure that we cannot
        // delete it (as the current target cannot be deleted).
        let bp1_target = BlueprintTarget {
            target_id: blueprint1.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp1_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current_full(&opctx).await.unwrap(),
            (bp1_target, blueprint1.clone())
        );
        let err = datastore
            .blueprint_delete(&opctx, &authz_blueprint1)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains(&format!(
                "blueprint {} is the current target and cannot be deleted",
                blueprint1.id
            )),
            "unexpected error: {err}"
        );

        // Add a new sled.
        let new_sled_id = SledUuid::new_v4();

        // While we're at it, use a different DNS version to test that that
        // works.
        let new_internal_dns_version = blueprint1.internal_dns_version.next();
        let new_external_dns_version = new_internal_dns_version.next();
        let planning_input = {
            let mut builder = planning_input.into_builder();
            builder
                .add_sled(new_sled_id, fake_sled_details(None))
                .expect("failed to add sled");
            builder.set_internal_dns_version(new_internal_dns_version);
            builder.set_external_dns_version(new_external_dns_version);
            builder.build()
        };
        let new_sled_zpools = &planning_input
            .sled_lookup(SledFilter::Commissioned, new_sled_id)
            .unwrap()
            .resources
            .zpools;

        // Create a builder for a child blueprint.
        let mut builder = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint1,
            ReflectsCollection::Indeterminate,
            "test",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder");

        // We made changes to the planning input we want to be reflected in the
        // new blueprint; reuse the `Planner`'s method for replicating those
        // changes.
        Planner::update_builder_from_planning_input(
            &mut builder,
            &planning_input,
        )
        .expect("updated builder from planning input");

        // Ensure disks on our sled
        assert_eq!(
            EnsureMultiple::from(
                builder
                    .sled_add_disks(
                        new_sled_id,
                        &planning_input
                            .sled_lookup(SledFilter::Commissioned, new_sled_id)
                            .unwrap()
                            .resources
                    )
                    .unwrap()
                    .disks
            ),
            EnsureMultiple::Changed {
                added: 4,
                updated: 0,
                expunged: 0,
                removed: 0
            }
        );

        // Add zones to our new sled.
        assert_eq!(
            builder
                .sled_ensure_zone_ntp(
                    new_sled_id,
                    BlueprintZoneImageSource::InstallDataset
                )
                .unwrap(),
            Ensure::Added
        );
        for zpool_id in new_sled_zpools.keys() {
            assert_eq!(
                builder
                    .sled_ensure_zone_crucible(
                        new_sled_id,
                        *zpool_id,
                        BlueprintZoneImageSource::InstallDataset
                    )
                    .unwrap(),
                Ensure::Added
            );
        }

        const ARTIFACT_VERSION_1: ArtifactVersion =
            ArtifactVersion::new_const("1.0.0");
        const ARTIFACT_VERSION_2: ArtifactVersion =
            ArtifactVersion::new_const("2.0.0");
        const ARTIFACT_VERSION_3: ArtifactVersion =
            ArtifactVersion::new_const("2.0.0");
        const ZONE_ARTIFACT_HASH_1: ArtifactHash = ArtifactHash([1; 32]);
        const ZONE_ARTIFACT_HASH_2: ArtifactHash = ArtifactHash([2; 32]);
        const HOST_ARTIFACT_HASH_1: ArtifactHash = ArtifactHash([3; 32]);
        const HOST_ARTIFACT_HASH_2: ArtifactHash = ArtifactHash([4; 32]);
        const HOST_ARTIFACT_HASH_3: ArtifactHash = ArtifactHash([5; 32]);

        // Add rows to the tuf_artifact table to test version lookups.
        {
            const SYSTEM_VERSION: semver::Version =
                semver::Version::new(0, 0, 1);
            const SYSTEM_HASH: ArtifactHash = ArtifactHash([3; 32]);

            // Add a zone artifact and two host phase 2 artifacts.
            datastore
                .tuf_repo_insert(
                    opctx,
                    &TufRepoDescription {
                        artifacts: ArtifactSet::from([
                            Artifact {
                                version: ARTIFACT_VERSION_1,
                                tags: KnownArtifactTags::Zone(ZoneTags {
                                    zone_name: String::new(),
                                })
                                .to_tags()
                                .unwrap(),
                                hash: ZONE_ARTIFACT_HASH_1,
                                length: 0,
                            },
                            Artifact {
                                version: ARTIFACT_VERSION_2,
                                tags: KnownArtifactTags::OsPhase2(
                                    OsPhase2Tags {
                                        os_variant: OsVariant::Host,
                                    },
                                )
                                .to_tags()
                                .unwrap(),
                                hash: HOST_ARTIFACT_HASH_1,
                                length: 0,
                            },
                            Artifact {
                                version: ARTIFACT_VERSION_3,
                                tags: KnownArtifactTags::OsPhase2(
                                    OsPhase2Tags {
                                        os_variant: OsVariant::Host,
                                    },
                                )
                                .to_tags()
                                .unwrap(),
                                hash: HOST_ARTIFACT_HASH_2,
                                length: 0,
                            },
                        ]),
                        metadata: BTreeMap::new(),
                        system_version: SYSTEM_VERSION,
                        hash: SYSTEM_HASH,
                        file_name: String::new(),
                    },
                )
                .await
                .expect("inserted TUF repo");
        }

        // Take the first two zones and set their image sources.
        {
            let zone_ids: Vec<OmicronZoneUuid> = builder
                .current_in_service_sled_zones(new_sled_id)
                .map(|zone| zone.id)
                .take(2)
                .collect();
            if zone_ids.len() < 2 {
                panic!(
                    "expected new sled to have at least 2 zones, got {}",
                    zone_ids.len()
                );
            }
            builder
                .sled_set_zone_source(
                    new_sled_id,
                    zone_ids[0],
                    BlueprintZoneImageSource::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: ARTIFACT_VERSION_1,
                        },
                        hash: ZONE_ARTIFACT_HASH_1,
                    },
                )
                .unwrap();
            builder
                .sled_set_zone_source(
                    new_sled_id,
                    zone_ids[1],
                    BlueprintZoneImageSource::Artifact {
                        version: BlueprintArtifactVersion::Unknown,
                        hash: ZONE_ARTIFACT_HASH_2,
                    },
                )
                .unwrap();
        }

        // Try a few different combinations of desired host phase 2 contents on
        // four sleds:
        //
        // 1. slot_a set to a known version; slot_b left at current contents
        // 2. slot_a left at current contents; slot_b set to a known version
        // 3. both slots set to a known version
        // 4. slot_a set to a known version; slot b set to an unknown version
        {
            let sled_ids =
                builder.current_commissioned_sleds().collect::<Vec<_>>();
            assert!(sled_ids.len() >= 4, "at least 4 sleds");

            let host_phase_2_samples = [
                BlueprintHostPhase2DesiredSlots {
                    slot_a: BlueprintHostPhase2DesiredContents::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: ARTIFACT_VERSION_2,
                        },
                        hash: HOST_ARTIFACT_HASH_1,
                    },
                    slot_b: BlueprintHostPhase2DesiredContents::CurrentContents,
                },
                BlueprintHostPhase2DesiredSlots {
                    slot_a: BlueprintHostPhase2DesiredContents::CurrentContents,
                    slot_b: BlueprintHostPhase2DesiredContents::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: ARTIFACT_VERSION_2,
                        },
                        hash: HOST_ARTIFACT_HASH_1,
                    },
                },
                BlueprintHostPhase2DesiredSlots {
                    slot_a: BlueprintHostPhase2DesiredContents::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: ARTIFACT_VERSION_2,
                        },
                        hash: HOST_ARTIFACT_HASH_1,
                    },
                    slot_b: BlueprintHostPhase2DesiredContents::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: ARTIFACT_VERSION_3,
                        },
                        hash: HOST_ARTIFACT_HASH_2,
                    },
                },
                BlueprintHostPhase2DesiredSlots {
                    slot_a: BlueprintHostPhase2DesiredContents::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: ARTIFACT_VERSION_2,
                        },
                        hash: HOST_ARTIFACT_HASH_1,
                    },
                    slot_b: BlueprintHostPhase2DesiredContents::Artifact {
                        version: BlueprintArtifactVersion::Unknown,
                        hash: HOST_ARTIFACT_HASH_3,
                    },
                },
            ];

            for (sled_id, host_phase_2) in
                sled_ids.into_iter().zip(host_phase_2_samples.into_iter())
            {
                builder.sled_set_host_phase_2(sled_id, host_phase_2).unwrap();
            }
        }

        // Configure an SP update.
        let (baseboard_id, sp) =
            collection.sps.iter().next().expect("at least one SP");
        builder.pending_mgs_update_insert(PendingMgsUpdate {
            baseboard_id: baseboard_id.clone(),
            sp_type: sp.sp_type,
            slot_id: sp.sp_slot,
            details: PendingMgsUpdateDetails::Sp(PendingMgsUpdateSpDetails {
                expected_active_version: "1.0.0".parse().unwrap(),
                expected_inactive_version: ExpectedVersion::NoValidVersion,
            }),
            artifact_hash: ArtifactHash([72; 32]),
            artifact_version: "2.0.0".parse().unwrap(),
        });

        let num_new_ntp_zones = 1;
        let num_new_crucible_zones = new_sled_zpools.len();
        let num_new_sled_zones = num_new_ntp_zones + num_new_crucible_zones;

        let blueprint2 = builder.build(BlueprintSource::Test);
        let authz_blueprint2 = authz_blueprint_from_id(blueprint2.id);

        let diff = blueprint2.diff_since_blueprint(&blueprint1);
        println!("b1 -> b2: {}", diff.display());
        println!("b1 sleds: {:?}", blueprint1.sleds);
        println!("b2 sleds: {:?}", blueprint2.sleds);
        // Check that we added the new sled, as well as its disks and zones.
        assert_eq!(
            blueprint1
                .all_omicron_disks(BlueprintPhysicalDiskDisposition::any)
                .count()
                + new_sled_zpools.len(),
            blueprint2
                .all_omicron_disks(BlueprintPhysicalDiskDisposition::any)
                .count()
        );
        assert_eq!(blueprint1.sleds.len() + 1, blueprint2.sleds.len());
        assert_eq!(
            blueprint1.in_service_zones().count() + num_new_sled_zones,
            blueprint2.in_service_zones().count()
        );

        // All zones should be in service.
        assert_all_zones_in_service(&blueprint2);
        assert_eq!(blueprint2.parent_blueprint_id, Some(blueprint1.id));

        // This blueprint does not reflect any particular collection.  Verify
        // that so that we know we test roundtripping `Indeterminate` through
        // SQL.
        assert_eq!(
            blueprint2.reflects_collection,
            ReflectsCollection::Indeterminate
        );

        // This blueprint contains a PendingMgsUpdate that references an SP from
        // `collection`.  This must already be present in the database for
        // blueprint insertion to work.
        datastore
            .inventory_insert_collection(&opctx, &collection)
            .await
            .expect("failed to insert inventory collection");

        // Check that we can write it to the DB and read it back.
        datastore
            .blueprint_insert(&opctx, &blueprint2)
            .await
            .expect("failed to insert blueprint");
        let blueprint_read = datastore
            .blueprint_read(&opctx, &authz_blueprint2)
            .await
            .expect("failed to read collection back");
        let diff = blueprint_read.diff_since_blueprint(&blueprint2);
        println!("diff: {}", diff.display());
        assert_eq!(blueprint2, blueprint_read);
        assert_eq!(blueprint2.internal_dns_version, new_internal_dns_version);
        assert_eq!(blueprint2.external_dns_version, new_external_dns_version);
        {
            let mut expected_ids = [blueprint1.id, blueprint2.id];
            expected_ids.sort();
            assert_eq!(
                blueprint_list_all_ids(&opctx, &datastore).await,
                expected_ids
            );
        }

        // Set blueprint2 as the current target and ensure that means we can not
        // delete it.
        let bp2_target = BlueprintTarget {
            target_id: blueprint2.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp2_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current_full(&opctx).await.unwrap(),
            (bp2_target, blueprint2.clone())
        );
        let err = datastore
            .blueprint_delete(&opctx, &authz_blueprint2)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains(&format!(
                "blueprint {} is the current target and cannot be deleted",
                blueprint2.id
            )),
            "unexpected error: {err}"
        );

        // Now that blueprint2 is the target, we should be able to delete
        // blueprint1.
        datastore.blueprint_delete(&opctx, &authz_blueprint1).await.unwrap();
        ensure_blueprint_fully_deleted(&datastore, blueprint1.id).await;
        assert_eq!(
            blueprint_list_all_ids(&opctx, &datastore).await,
            [blueprint2.id]
        );

        // blueprint2 is more interesting in terms of containing a variety of
        // different blueprint structures.  We want to try deleting that.  To do
        // that, we have to create a new blueprint and make that one the target.
        let mut builder = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint2,
            ReflectsCollection::Indeterminate,
            "dummy",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder");

        // Configure an RoT update
        let (baseboard_id, sp) =
            collection.sps.iter().next().expect("at least one SP");
        builder.pending_mgs_update_insert(PendingMgsUpdate {
            baseboard_id: baseboard_id.clone(),
            sp_type: sp.sp_type,
            slot_id: sp.sp_slot,
            details: PendingMgsUpdateDetails::Rot(PendingMgsUpdateRotDetails {
                expected_active_slot: ExpectedActiveRotSlot {
                    slot: RotSlot::A,
                    version: "1.0.0".parse().unwrap(),
                },
                expected_inactive_version: ExpectedVersion::NoValidVersion,
                expected_persistent_boot_preference: RotSlot::A,
                expected_pending_persistent_boot_preference: None,
                expected_transient_boot_preference: None,
            }),
            artifact_hash: ArtifactHash([72; 32]),
            artifact_version: "2.0.0".parse().unwrap(),
        });
        let blueprint3 = builder.build(BlueprintSource::Test);
        let authz_blueprint3 = authz_blueprint_from_id(blueprint3.id);
        datastore
            .blueprint_insert(&opctx, &blueprint3)
            .await
            .expect("failed to insert blueprint");
        assert_eq!(
            blueprint3,
            datastore
                .blueprint_read(&opctx, &authz_blueprint3)
                .await
                .expect("failed to read collection back")
        );
        let bp3_target = BlueprintTarget {
            target_id: blueprint3.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp3_target)
            .await
            .unwrap();
        datastore.blueprint_delete(&opctx, &authz_blueprint2).await.unwrap();
        ensure_blueprint_fully_deleted(&datastore, blueprint2.id).await;

        // We now make sure we can build and insert a blueprint containing an
        // RoT bootloader Pending MGS update
        let mut builder = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint3,
            ReflectsCollection::Indeterminate,
            "dummy",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder");

        // Configure an RoT bootloader update
        let (baseboard_id, sp) =
            collection.sps.iter().next().expect("at least one SP");
        builder.pending_mgs_update_insert(PendingMgsUpdate {
            baseboard_id: baseboard_id.clone(),
            sp_type: sp.sp_type,
            slot_id: sp.sp_slot,
            details: PendingMgsUpdateDetails::RotBootloader(
                PendingMgsUpdateRotBootloaderDetails {
                    expected_stage0_version: "1.0.0".parse().unwrap(),
                    expected_stage0_next_version:
                        ExpectedVersion::NoValidVersion,
                },
            ),
            artifact_hash: ArtifactHash([72; 32]),
            artifact_version: "2.0.0".parse().unwrap(),
        });
        let blueprint4 = builder.build(BlueprintSource::Test);
        let authz_blueprint4 = authz_blueprint_from_id(blueprint4.id);
        datastore
            .blueprint_insert(&opctx, &blueprint4)
            .await
            .expect("failed to insert blueprint");
        assert_eq!(
            blueprint4,
            datastore
                .blueprint_read(&opctx, &authz_blueprint4)
                .await
                .expect("failed to read collection back")
        );
        let bp4_target = BlueprintTarget {
            target_id: blueprint4.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp4_target)
            .await
            .unwrap();
        datastore.blueprint_delete(&opctx, &authz_blueprint3).await.unwrap();
        ensure_blueprint_fully_deleted(&datastore, blueprint3.id).await;

        // We now make sure we can build and insert a blueprint containing a
        // host phase 1 MGS update
        let mut builder = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint4,
            ReflectsCollection::Indeterminate,
            "dummy",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder");

        // Configure a host phase 1 update
        let (baseboard_id, sp) =
            collection.sps.iter().next().expect("at least one SP");
        builder.pending_mgs_update_insert(PendingMgsUpdate {
            baseboard_id: baseboard_id.clone(),
            sp_type: sp.sp_type,
            slot_id: sp.sp_slot,
            details: PendingMgsUpdateDetails::HostPhase1(
                PendingMgsUpdateHostPhase1Details {
                    expected_active_phase_1_slot: M2Slot::A,
                    expected_boot_disk: M2Slot::B,
                    expected_active_phase_1_hash: ArtifactHash([1; 32]),
                    expected_active_phase_2_hash: ArtifactHash([2; 32]),
                    expected_inactive_phase_1_hash: ArtifactHash([3; 32]),
                    expected_inactive_phase_2_hash: ArtifactHash([4; 32]),
                    sled_agent_address: "[::1]:12345".parse().unwrap(),
                },
            ),
            artifact_hash: ArtifactHash([72; 32]),
            artifact_version: "2.0.0".parse().unwrap(),
        });
        let blueprint5 = builder.build(BlueprintSource::Test);
        let authz_blueprint5 = authz_blueprint_from_id(blueprint5.id);
        datastore
            .blueprint_insert(&opctx, &blueprint5)
            .await
            .expect("failed to insert blueprint");
        assert_eq!(
            blueprint5,
            datastore
                .blueprint_read(&opctx, &authz_blueprint5)
                .await
                .expect("failed to read collection back")
        );
        let bp5_target = BlueprintTarget {
            target_id: blueprint5.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp5_target)
            .await
            .unwrap();
        datastore.blueprint_delete(&opctx, &authz_blueprint4).await.unwrap();
        ensure_blueprint_fully_deleted(&datastore, blueprint4.id).await;

        // Now make a new blueprint (with no meaningful changes) to ensure we
        // can delete the last test blueprint we generated above.
        let blueprint6 = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint5,
            ReflectsCollection::Indeterminate,
            "dummy",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder")
        .build(BlueprintSource::Test);
        datastore
            .blueprint_insert(&opctx, &blueprint6)
            .await
            .expect("failed to insert blueprint");
        let bp6_target = BlueprintTarget {
            target_id: blueprint6.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp6_target)
            .await
            .unwrap();
        datastore.blueprint_delete(&opctx, &authz_blueprint5).await.unwrap();
        ensure_blueprint_fully_deleted(&datastore, blueprint5.id).await;

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_set_target() {
        // Setup
        let logctx = dev::test_setup_log("test_set_target");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Trying to insert a target that doesn't reference a blueprint should
        // fail with a relevant error message.
        let nonexistent_blueprint_id = BlueprintUuid::new_v4();
        let err = datastore
            .blueprint_target_set_current(
                &opctx,
                BlueprintTarget {
                    target_id: nonexistent_blueprint_id,
                    enabled: true,
                    time_made_target: now_db_precision(),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            err,
            BlueprintTargetSetError::NoSuchBlueprint(nonexistent_blueprint_id)
        );

        // There should be no current target; this is never expected in a real
        // system, since RSS sets an initial target blueprint, so we should get
        // an error.
        let err = datastore
            .blueprint_target_get_current_full(&opctx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no target blueprint set"));

        // Create three blueprints:
        // * `blueprint1` has no parent
        // * `blueprint2` and `blueprint3` both have `blueprint1` as parent
        let blueprint1 = BlueprintBuilder::build_empty("test1");
        let blueprint2 = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint1,
            ReflectsCollection::Indeterminate,
            "test2",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder")
        .build(BlueprintSource::Test);
        let blueprint3 = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint1,
            ReflectsCollection::Indeterminate,
            "test3",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder")
        .build(BlueprintSource::Test);
        assert_eq!(blueprint1.parent_blueprint_id, None);
        assert_eq!(blueprint2.parent_blueprint_id, Some(blueprint1.id));
        assert_eq!(blueprint3.parent_blueprint_id, Some(blueprint1.id));

        // Insert all three into the blueprint table.
        datastore.blueprint_insert(&opctx, &blueprint1).await.unwrap();
        datastore.blueprint_insert(&opctx, &blueprint2).await.unwrap();
        datastore.blueprint_insert(&opctx, &blueprint3).await.unwrap();

        let bp1_target = BlueprintTarget {
            target_id: blueprint1.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        let bp2_target = BlueprintTarget {
            target_id: blueprint2.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        let bp3_target = BlueprintTarget {
            target_id: blueprint3.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };

        // Attempting to make blueprint2 the current target should fail because
        // it has a non-NULL parent_blueprint_id, but there is no current target
        // (i.e., only a blueprint with no parent can be made the current
        // target).
        let err = datastore
            .blueprint_target_set_current(&opctx, bp2_target)
            .await
            .unwrap_err();
        assert_eq!(
            err,
            BlueprintTargetSetError::ParentNotTarget(blueprint2.id)
        );

        // There should be no current target; this is never expected in a real
        // system, since RSS sets an initial target blueprint, so we should get
        // an error.
        let err = datastore
            .blueprint_target_get_current_full(&opctx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no target blueprint set"));

        // We should be able to insert blueprint1, which has no parent (matching
        // the currently-empty `bp_target` table's lack of a target).
        datastore
            .blueprint_target_set_current(&opctx, bp1_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current_full(&opctx).await.unwrap(),
            (bp1_target, blueprint1.clone())
        );

        // Now that blueprint1 is the current target, we should be able to
        // insert blueprint2 or blueprint3. WLOG, pick blueprint3.
        datastore
            .blueprint_target_set_current(&opctx, bp3_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current_full(&opctx).await.unwrap(),
            (bp3_target, blueprint3.clone())
        );

        // Now that blueprint3 is the target, trying to insert blueprint1 or
        // blueprint2 should fail, because neither of their parents (NULL and
        // blueprint1, respectively) match the current target.
        let err = datastore
            .blueprint_target_set_current(&opctx, bp1_target)
            .await
            .unwrap_err();
        assert_eq!(
            err,
            BlueprintTargetSetError::ParentNotTarget(blueprint1.id)
        );
        let err = datastore
            .blueprint_target_set_current(&opctx, bp2_target)
            .await
            .unwrap_err();
        assert_eq!(
            err,
            BlueprintTargetSetError::ParentNotTarget(blueprint2.id)
        );

        // Create a child of blueprint3, and ensure when we set it as the target
        // with enabled=false, that status is serialized.
        let blueprint4 = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint3,
            ReflectsCollection::Indeterminate,
            "test3",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder")
        .build(BlueprintSource::Test);
        assert_eq!(blueprint4.parent_blueprint_id, Some(blueprint3.id));
        datastore.blueprint_insert(&opctx, &blueprint4).await.unwrap();
        let bp4_target = BlueprintTarget {
            target_id: blueprint4.id,
            enabled: false,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, bp4_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current_full(&opctx).await.unwrap(),
            (bp4_target, blueprint4)
        );

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_set_target_enabled() {
        // Setup
        let logctx = dev::test_setup_log("test_set_target_enabled");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create an initial blueprint and a child.
        let blueprint1 = BlueprintBuilder::build_empty("test1");
        let blueprint2 = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint1,
            ReflectsCollection::Indeterminate,
            "test2",
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder")
        .build(BlueprintSource::Test);
        assert_eq!(blueprint1.parent_blueprint_id, None);
        assert_eq!(blueprint2.parent_blueprint_id, Some(blueprint1.id));

        // Insert both into the blueprint table.
        datastore.blueprint_insert(&opctx, &blueprint1).await.unwrap();
        datastore.blueprint_insert(&opctx, &blueprint2).await.unwrap();

        let mut bp1_target = BlueprintTarget {
            target_id: blueprint1.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        let mut bp2_target = BlueprintTarget {
            target_id: blueprint2.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };

        // Set bp1_target as the current target.
        datastore
            .blueprint_target_set_current(&opctx, bp1_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current(&opctx).await.unwrap(),
            bp1_target,
        );

        // We should be able to toggle its enabled status an arbitrary number of
        // times.
        for _ in 0..10 {
            bp1_target.enabled = !bp1_target.enabled;
            datastore
                .blueprint_target_set_current_enabled(&opctx, bp1_target)
                .await
                .unwrap();
            assert_eq!(
                datastore.blueprint_target_get_current(&opctx).await.unwrap(),
                bp1_target,
            );
        }

        // We cannot use `blueprint_target_set_current_enabled` to make
        // bp2_target the target...
        let err = datastore
            .blueprint_target_set_current_enabled(&opctx, bp2_target)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("is not the current target blueprint")
        );

        // ...but we can make it the target via `blueprint_target_set_current`.
        datastore
            .blueprint_target_set_current(&opctx, bp2_target)
            .await
            .unwrap();
        assert_eq!(
            datastore.blueprint_target_get_current(&opctx).await.unwrap(),
            bp2_target,
        );

        // We can no longer toggle the enabled bit of bp1_target.
        let err = datastore
            .blueprint_target_set_current_enabled(&opctx, bp1_target)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("is not the current target blueprint")
        );

        // We can toggle bp2_target.enabled an arbitrary number of times.
        for _ in 0..10 {
            bp2_target.enabled = !bp2_target.enabled;
            datastore
                .blueprint_target_set_current_enabled(&opctx, bp2_target)
                .await
                .unwrap();
            assert_eq!(
                datastore.blueprint_target_get_current(&opctx).await.unwrap(),
                bp2_target,
            );
        }

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Creates a `bp_target` history for testing the pruning-related queries
    ///
    /// Creates `nblueprints` blueprints, each one a child of the last, making
    /// each one the target as it goes.  After making each one the target,
    /// toggles the enabled bit `ntoggles` times.  Each toggle adds another
    /// `bp_target` row referring to the same blueprint, which is the main way
    /// that `bp_target` rows and blueprints fail to correspond one-to-one.
    ///
    /// If the system already has a target blueprint, the new blueprints chain
    /// onto it, so a test can call this more than once.
    ///
    /// Returns the ids of the blueprints created, oldest first.
    async fn create_bp_target_history(
        opctx: &OpContext,
        datastore: &DataStore,
        log: &Logger,
        nblueprints: usize,
        ntoggles: usize,
    ) -> Vec<BlueprintUuid> {
        let mut blueprint_ids = Vec::with_capacity(nblueprints);
        let mut enabled = false;
        let mut parent: Option<Blueprint> =
            if all_bp_target_rows(opctx, datastore).await.is_empty() {
                None
            } else {
                let (target, blueprint) = datastore
                    .blueprint_target_get_current_full(opctx)
                    .await
                    .expect("reading current target blueprint");
                enabled = target.enabled;
                Some(blueprint)
            };

        for _ in 0..nblueprints {
            let blueprint = match &parent {
                None => BlueprintBuilder::build_empty("test-suite"),
                Some(parent) => BlueprintBuilder::new_based_on(
                    log,
                    parent,
                    ReflectsCollection::Indeterminate,
                    "test-suite",
                    PlannerRng::from_entropy(),
                )
                .expect("creating BlueprintBuilder")
                .build(BlueprintSource::Test),
            };

            datastore
                .blueprint_insert(opctx, &blueprint)
                .await
                .expect("inserting blueprint");
            datastore
                .blueprint_target_set_current(
                    opctx,
                    BlueprintTarget {
                        target_id: blueprint.id,
                        enabled,
                        time_made_target: now_db_precision(),
                    },
                )
                .await
                .expect("setting target blueprint");

            for _ in 0..ntoggles {
                enabled = !enabled;
                datastore
                    .blueprint_target_set_current_enabled(
                        opctx,
                        BlueprintTarget {
                            target_id: blueprint.id,
                            enabled,
                            time_made_target: now_db_precision(),
                        },
                    )
                    .await
                    .expect("toggling target blueprint");
            }

            blueprint_ids.push(blueprint.id);
            parent = Some(blueprint);
        }

        blueprint_ids
    }

    /// Returns all rows of `bp_target`, oldest first
    async fn all_bp_target_rows(
        opctx: &OpContext,
        datastore: &DataStore,
    ) -> Vec<BpTarget> {
        let mut rv = Vec::new();
        let mut paginator = Paginator::new(
            SQL_BATCH_SIZE,
            dropshot::PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let batch = datastore
                .bp_target_list_page(opctx, &p.current_pagparams())
                .await
                .expect("listing bp_target rows");
            paginator = p.found_batch(&batch, &|b: &BpTarget| b.version);
            rv.extend(batch);
        }
        rv
    }

    /// Returns the version of the first `bp_target` row referring to
    /// `blueprint_id`
    fn first_version_for(
        rows: &[BpTarget],
        blueprint_id: BlueprintUuid,
    ) -> u32 {
        rows.iter()
            .find(|r| BlueprintUuid::from(r.blueprint_id) == blueprint_id)
            .map(|r| *r.version)
            .unwrap_or_else(|| {
                panic!("no bp_target row for blueprint {blueprint_id}")
            })
    }

    /// Converts a `usize` to a `NonZeroUsize` for tests that know the value is
    /// not zero
    fn nonzero(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("test used a zero value for nkeep")
    }

    /// Tests `bp_target_list_page()`, including correct pagination in both
    /// directions
    #[tokio::test]
    async fn test_bp_target_list_page() {
        let logctx = dev::test_setup_log("test_bp_target_list_page");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // An empty table produces no rows in either direction.
        for direction in [
            dropshot::PaginationOrder::Ascending,
            dropshot::PaginationOrder::Descending,
        ] {
            let rows = datastore
                .bp_target_list_page(
                    opctx,
                    &DataPageParams {
                        marker: None,
                        direction,
                        limit: SQL_BATCH_SIZE,
                    },
                )
                .await
                .expect("listing bp_target rows");
            assert!(rows.is_empty());
        }

        // With one blueprint, both directions return the one row.  Note that
        // the first target blueprint is always version 1.
        let blueprint_ids =
            create_bp_target_history(opctx, datastore, &logctx.log, 1, 0).await;
        for direction in [
            dropshot::PaginationOrder::Ascending,
            dropshot::PaginationOrder::Descending,
        ] {
            let rows = datastore
                .bp_target_list_page(
                    opctx,
                    &DataPageParams {
                        marker: None,
                        direction,
                        limit: SQL_BATCH_SIZE,
                    },
                )
                .await
                .expect("listing bp_target rows");
            assert_eq!(rows.len(), 1);
            assert_eq!(*rows[0].version, 1);
            assert_eq!(
                BlueprintUuid::from(rows[0].blueprint_id),
                blueprint_ids[0]
            );
        }

        // Add more blueprints, with toggles, so that there are more rows than
        // blueprints.
        let ntoggles = 2;
        let more_ids = create_bp_target_history(
            opctx,
            datastore,
            &logctx.log,
            4,
            ntoggles,
        )
        .await;
        // The first blueprint has one row.  Each of the others has one row for
        // being made the target plus one for each toggle.
        let nrows = 1 + more_ids.len() * (1 + ntoggles);

        // Paging all the way through in either direction visits every row
        // exactly once, in order.
        for direction in [
            dropshot::PaginationOrder::Ascending,
            dropshot::PaginationOrder::Descending,
        ] {
            // Use a page size that does not evenly divide the number of rows so
            // that the last page is a partial one.
            // unwrap(): 3 != 0
            let batch_size = NonZeroU32::new(3).unwrap();
            assert_ne!(nrows % usize::try_from(batch_size.get()).unwrap(), 0);

            let mut versions_found = Vec::new();
            let mut paginator = Paginator::new(batch_size, direction);
            while let Some(p) = paginator.next() {
                let batch = datastore
                    .bp_target_list_page(opctx, &p.current_pagparams())
                    .await
                    .expect("listing bp_target rows");
                assert!(
                    batch.len() <= usize::try_from(batch_size.get()).unwrap()
                );
                paginator = p.found_batch(&batch, &|b: &BpTarget| b.version);
                versions_found.extend(batch.into_iter().map(|b| *b.version));
            }

            let mut expected: Vec<u32> =
                (1..=u32::try_from(nrows).unwrap()).collect();
            if matches!(direction, dropshot::PaginationOrder::Descending) {
                expected.reverse();
            }
            assert_eq!(versions_found, expected);
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests `bp_target_determine_pruneable()` on histories where each
    /// `bp_target` row refers to a different blueprint
    ///
    /// This is the query that decides how much of the history the blueprint
    /// pruner may delete, so the cases that matter most are the ones where it
    /// should decide to keep everything, the boundary around `nkeep`, and a
    /// history with a gap in the version sequence.
    #[tokio::test]
    async fn test_bp_target_determine_pruneable() {
        let logctx = dev::test_setup_log("test_bp_target_determine_pruneable");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // With no rows at all, we report an internal error.  On a real system,
        // this should only be possible before RSS has completed.
        let error = datastore
            .bp_target_determine_pruneable(opctx, nonzero(3))
            .await
            .expect_err("determining pruneable rows with an empty table");
        assert_matches!(
            &error,
            Error::InternalError { internal_message }
                if internal_message == "no bp_target rows found"
        );

        // With one blueprint, there's nothing to prune, whatever `nkeep` is.
        let blueprint_ids =
            create_bp_target_history(opctx, datastore, &logctx.log, 1, 0).await;
        for nkeep in [1, 2, 100] {
            let pruneable = datastore
                .bp_target_determine_pruneable(opctx, nonzero(nkeep))
                .await
                .expect("determining pruneable rows");
            assert_eq!(pruneable.keep, KeepWhat::All);
            assert_eq!(pruneable.nfound, 1);
            assert_eq!(pruneable.nscanned, 1);
            assert_eq!(pruneable.target_id, blueprint_ids[0]);
        }

        // Now build up a longer history with no toggles, so that `bp_target`
        // rows and blueprints correspond one-to-one.
        let nblueprints = 10;
        let mut blueprint_ids = blueprint_ids;
        blueprint_ids.extend(
            create_bp_target_history(
                opctx,
                datastore,
                &logctx.log,
                nblueprints - 1,
                0,
            )
            .await,
        );
        assert_eq!(blueprint_ids.len(), nblueprints);
        let rows = all_bp_target_rows(opctx, datastore).await;
        assert_eq!(rows.len(), nblueprints);

        // Keeping at least as many as we have means keeping everything.  The
        // `nkeep == nblueprints` case is a boundary: we have to scan the whole
        // table to discover that there's nothing to prune.
        for nkeep in [nblueprints, nblueprints + 1] {
            let pruneable = datastore
                .bp_target_determine_pruneable(opctx, nonzero(nkeep))
                .await
                .expect("determining pruneable rows");
            assert_eq!(pruneable.keep, KeepWhat::All);
            assert_eq!(pruneable.nfound, nblueprints);
            assert_eq!(pruneable.nscanned, nblueprints);
            assert_eq!(pruneable.target_id, blueprint_ids[nblueprints - 1]);
        }

        // Keeping fewer than we have means pruning the oldest ones.  Check
        // every value of `nkeep` that prunes something, including the
        // `nblueprints - 1` boundary.
        for nkeep in 1..nblueprints {
            let pruneable = datastore
                .bp_target_determine_pruneable(opctx, nonzero(nkeep))
                .await
                .expect("determining pruneable rows");
            // The oldest blueprint we keep is `nkeep` from the end.
            let oldest_kept = blueprint_ids[nblueprints - nkeep];
            assert_eq!(
                pruneable.keep,
                KeepWhat::StartingFromVersion(first_version_for(
                    &rows,
                    oldest_kept
                ))
            );
            assert_eq!(pruneable.nfound, nkeep);
            // We scan the rows we're keeping plus one more, which is how we
            // discover that we've found `nkeep` distinct blueprints.
            assert_eq!(pruneable.nscanned, nkeep + 1);
            assert_eq!(pruneable.target_id, blueprint_ids[nblueprints - 1]);
        }

        // Punch a gap in the version sequence and check that we still keep
        // `nkeep` blueprints.  This should not happen under normal operation.
        // But an implementation that subtracted `nkeep` from the latest
        // version, instead of counting the rows it actually saw, would decide
        // to keep too few here.
        let gap_start = 3;
        let gap_size = 4;
        let gap_versions: Vec<u32> = rows[gap_start..gap_start + gap_size]
            .iter()
            .map(|r| *r.version)
            .collect();
        {
            use nexus_db_schema::schema::bp_target::dsl;
            let conn = datastore
                .pool_connection_for_tests()
                .await
                .expect("getting database connection");
            let ndeleted = diesel::delete(
                dsl::bp_target.filter(
                    dsl::version
                        .eq_any(gap_versions.iter().copied().map(SqlU32::new)),
                ),
            )
            .execute_async(&*conn)
            .await
            .expect("deleting bp_target rows");
            assert_eq!(ndeleted, gap_size);
        }

        let mut remaining_ids = blueprint_ids;
        remaining_ids.drain(gap_start..gap_start + gap_size);
        let nremaining = nblueprints - gap_size;
        let rows = all_bp_target_rows(opctx, datastore).await;
        assert_eq!(rows.len(), nremaining);

        for nkeep in 1..nremaining {
            let pruneable = datastore
                .bp_target_determine_pruneable(opctx, nonzero(nkeep))
                .await
                .expect("determining pruneable rows");
            let oldest_kept = remaining_ids[nremaining - nkeep];
            assert_eq!(
                pruneable.keep,
                KeepWhat::StartingFromVersion(first_version_for(
                    &rows,
                    oldest_kept
                ))
            );
            assert_eq!(pruneable.nfound, nkeep);
            assert_eq!(pruneable.nscanned, nkeep + 1);
            assert_eq!(pruneable.target_id, remaining_ids[nremaining - 1]);
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests `bp_target_determine_pruneable()` when several `bp_target` rows
    /// refer to the same blueprint, which happens when the enabled bit is
    /// toggled
    ///
    /// This includes a subtle case: having found `nkeep` distinct blueprints,
    /// we have to keep scanning backwards until we see a *different* blueprint
    /// id.  Otherwise we'd report that the older rows for the oldest blueprint
    /// we're keeping could be pruned, and the caller would delete that
    /// blueprint.
    #[tokio::test]
    async fn test_bp_target_determine_pruneable_dups() {
        let logctx =
            dev::test_setup_log("test_bp_target_determine_pruneable_dups");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a history where every blueprint has several `bp_target` rows.
        let nblueprints = 8;
        let ntoggles = 3;
        let blueprint_ids = create_bp_target_history(
            opctx,
            datastore,
            &logctx.log,
            nblueprints,
            ntoggles,
        )
        .await;
        let rows = all_bp_target_rows(opctx, datastore).await;
        assert_eq!(rows.len(), nblueprints * (1 + ntoggles));

        // Try this with a range of batch sizes.  The interesting ones are those
        // where a page boundary falls inside one blueprint's run of rows, and
        // where a whole page can be filled with rows for a single blueprint.
        let batch_sizes = [1, 2, 3, 4, 5, SQL_BATCH_SIZE.get()];
        for batch_size in batch_sizes {
            // unwrap(): none of `batch_sizes` is zero
            let batch_size = NonZeroU32::new(batch_size).unwrap();

            for nkeep in 1..=nblueprints {
                let pruneable = datastore
                    .bp_target_determine_pruneable_batched(
                        opctx,
                        nonzero(nkeep),
                        batch_size,
                    )
                    .await
                    .expect("determining pruneable rows");
                let label = format!("batch_size {batch_size}, nkeep {nkeep}");

                assert_eq!(pruneable.nfound, nkeep, "{label}");
                assert_eq!(
                    pruneable.target_id,
                    blueprint_ids[nblueprints - 1],
                    "{label}"
                );

                if nkeep == nblueprints {
                    assert_eq!(pruneable.keep, KeepWhat::All, "{label}");
                    continue;
                }

                // This is the crux of the test: the version we keep from must
                // be the *first* row for the oldest blueprint we're keeping,
                // not one of its later toggle rows.
                let oldest_kept = blueprint_ids[nblueprints - nkeep];
                let expected = first_version_for(&rows, oldest_kept);
                assert_eq!(
                    pruneable.keep,
                    KeepWhat::StartingFromVersion(expected),
                    "{label}"
                );
            }
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests `bp_target_delete_up_to()`, including both failure cases and the
    /// basic success case
    #[tokio::test]
    async fn test_bp_target_delete_up_to() {
        let logctx = dev::test_setup_log("test_bp_target_delete_up_to");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let nblueprints = 6;
        let blueprint_ids = create_bp_target_history(
            opctx,
            datastore,
            &logctx.log,
            nblueprints,
            0,
        )
        .await;
        let rows_before = all_bp_target_rows(opctx, datastore).await;
        assert_eq!(rows_before.len(), nblueprints);
        let latest_version = *rows_before[nblueprints - 1].version;

        // If the determination was to keep everything, we refuse to delete
        // anything.
        let keep_all = BpTargetPruneable {
            nscanned: nblueprints,
            nfound: nblueprints,
            keep: KeepWhat::All,
            target_id: blueprint_ids[nblueprints - 1],
        };
        let error = datastore
            .bp_target_delete_up_to(opctx, &keep_all, 1)
            .await
            .expect_err("deleting rows when the determination was to keep all");
        assert_matches!(
            &error,
            Error::InternalError { internal_message }
                if internal_message.contains(
                    "cannot delete from bp_targets when determination \
                     was to keep all rows"
                )
        );

        // If the caller asks to delete a version that the determination said to
        // keep, we refuse.  Try both the first version to keep and one newer
        // than that.
        let nkeep = 3;
        let keep_from = *rows_before[nblueprints - nkeep].version;
        let pruneable = BpTargetPruneable {
            nscanned: nkeep + 1,
            nfound: nkeep,
            keep: KeepWhat::StartingFromVersion(keep_from),
            target_id: blueprint_ids[nblueprints - 1],
        };
        for version in [keep_from, keep_from + 1, latest_version] {
            let error = datastore
                .bp_target_delete_up_to(opctx, &pruneable, version)
                .await
                .expect_err("deleting rows that were to be kept");
            assert_matches!(
                &error,
                Error::InternalError { internal_message }
                    if internal_message.contains(
                        "when determination was to keep"
                    )
            );
        }

        // None of the failed attempts changed anything.
        assert_eq!(rows_before, all_bp_target_rows(opctx, datastore).await);

        // Now exercise the transaction's last-ditch check that we're not
        // deleting the newest row.  The interface above makes this hard to do
        // by accident, so we have to construct a bogus determination that says
        // to keep only rows newer than the newest one there is.
        let bogus = BpTargetPruneable {
            nscanned: 0,
            nfound: 0,
            keep: KeepWhat::StartingFromVersion(latest_version + 1),
            target_id: blueprint_ids[nblueprints - 1],
        };
        let error = datastore
            .bp_target_delete_up_to(opctx, &bogus, latest_version)
            .await
            .expect_err("deleting the latest bp_target row");
        assert_matches!(
            &error,
            Error::InternalError { internal_message }
                if internal_message == "cannot delete latest bp_target row"
        );
        assert_eq!(rows_before, all_bp_target_rows(opctx, datastore).await);

        // Finally, the happy path: delete everything older than `keep_from`.
        let ndeleted = datastore
            .bp_target_delete_up_to(opctx, &pruneable, keep_from - 1)
            .await
            .expect("deleting old bp_target rows");
        assert_eq!(ndeleted, nblueprints - nkeep);
        let rows_after = all_bp_target_rows(opctx, datastore).await;
        assert_eq!(
            rows_after,
            rows_before[nblueprints - nkeep..],
            "expected exactly the oldest {} rows to be deleted",
            nblueprints - nkeep
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_ensure_external_networking_works_with_good_target() {
        const TEST_NAME: &str =
            "test_ensure_external_networking_works_with_good_target";
        // Setup
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (example, mut blueprint) =
            ExampleSystemBuilder::new(&opctx.log, TEST_NAME).build();

        // Insert the IP pool ranges used by our example system.
        for pool_range in
            example.system.external_ip_policy().clone().into_raw_ranges()
        {
            // Create (idempotently) the service pool of the appropriate version
            // for each range. We only need at most two (one V4, one V6), but our
            // example system doesn't have many ranges so this should be fine.
            let service_pool = create_service_ip_pool(
                &opctx,
                datastore,
                "oxide-service-pool-v4",
                pool_range.version(),
            )
            .await;
            datastore
                .ip_pool_add_range(
                    &opctx,
                    &service_pool.authz_pool,
                    &service_pool.db_pool,
                    &pool_range,
                )
                .await
                .expect("add range to service IP pool");
        }

        // `ExampleSystemBuilder` returns a blueprint that has an empty parent.
        // To make `blueprint` the target, we have to either insert that parent
        // and make it the target first, or modify `blueprint` to make it look
        // like it's the original. The latter is shorter.
        blueprint.parent_blueprint_id = None;

        datastore.blueprint_insert(&opctx, &blueprint).await.unwrap();

        let bp_target = BlueprintTarget {
            target_id: blueprint.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };

        datastore
            .blueprint_target_set_current(&opctx, bp_target)
            .await
            .unwrap();
        datastore
            .blueprint_ensure_external_networking_resources_impl(
                &opctx,
                &blueprint,
                NetworkResourceControlFlow::default(),
            )
            .await
            .expect("Should be able to allocate external network resources");

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_ensure_external_networking_bails_on_bad_target() {
        let test_name = "test_ensure_external_networking_bails_on_bad_target";

        // Setup
        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create two blueprints, both of which have external networking (via 1
        // Nexus zone).
        let (example_system, blueprint1) =
            ExampleSystemBuilder::new(&opctx.log, test_name)
                .nsleds(1)
                .nexus_count(1)
                .internal_dns_count(0)
                .expect("internal DNS count can be 0")
                .external_dns_count(0)
                .expect("external DNS count can be 0")
                .crucible_pantry_count(0)
                .build();
        let blueprint2 = BlueprintBuilder::new_based_on(
            &logctx.log,
            &blueprint1,
            ReflectsCollection::Indeterminate,
            &format!("{test_name}-2"),
            PlannerRng::from_entropy(),
        )
        .expect("failed to create builder")
        .build(BlueprintSource::Test);

        // Insert an IP pool range covering the one Nexus IP.
        let nexus_ip = blueprint1
            .in_service_zones()
            .find_map(|(_, zone_config)| {
                zone_config.zone_type.external_networking().and_then(
                    |networking| {
                        networking.external_ips().next().map(|ip| ip.ip())
                    },
                )
            })
            .expect("found external IP");
        let service_pool = create_service_ip_pool(
            &opctx,
            datastore,
            "oxide-service-pool-v4",
            omicron_common::api::external::IpVersion::V4,
        )
        .await;
        datastore
            .ip_pool_add_range(
                &opctx,
                &service_pool.authz_pool,
                &service_pool.db_pool,
                &IpRange::try_from((nexus_ip, nexus_ip))
                    .expect("valid IP range"),
            )
            .await
            .expect("add range to service IP pool");

        // Insert both (plus the original parent of blueprint1, internal to
        // `ExampleSystemBuilder`) into the blueprint table.
        let blueprint0 = example_system.initial_blueprint;
        datastore.blueprint_insert(&opctx, &blueprint0).await.unwrap();
        datastore.blueprint_insert(&opctx, &blueprint1).await.unwrap();
        datastore.blueprint_insert(&opctx, &blueprint2).await.unwrap();

        let bp0_target = BlueprintTarget {
            target_id: blueprint0.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        let bp1_target = BlueprintTarget {
            target_id: blueprint1.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        let bp2_target = BlueprintTarget {
            target_id: blueprint2.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };

        // Set bp1_target as the current target (which requires making bp0 the
        // target first).
        datastore
            .blueprint_target_set_current(&opctx, bp0_target)
            .await
            .unwrap();
        datastore
            .blueprint_target_set_current(&opctx, bp1_target)
            .await
            .unwrap();

        // Create flags to control method execution.
        let target_check_done = Arc::new(AtomicBool::new(false));
        let should_write_data = Arc::new(AtomicBool::new(false));

        // Spawn a task to execute our method.
        let ensure_resources_task = tokio::spawn({
            let datastore = datastore.clone();
            let opctx =
                OpContext::for_tests(logctx.log.clone(), datastore.clone());
            let target_check_done = target_check_done.clone();
            let should_write_data = should_write_data.clone();
            async move {
                datastore
                    .blueprint_ensure_external_networking_resources_impl(
                        &opctx,
                        &blueprint1,
                        NetworkResourceControlFlow {
                            target_check_done: Some(target_check_done),
                            should_write_data: Some(should_write_data),
                        },
                    )
                    .await
            }
        });

        // Wait until `task` has proceeded past the point at which it's checked
        // the target blueprint.
        wait_for_condition(
            || async {
                if target_check_done.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err(CondCheckError::<()>::NotYet { status: None })
                }
            },
            &Duration::from_millis(50),
            &Duration::from_secs(10),
        )
        .await
        .expect("`target_check_done` not set to true");

        // While the "Ensure resources" task is still mid-transaction:
        //
        // - Update the target
        // - Read the data which "Ensure resources" is attempting to write
        datastore
            .blueprint_target_set_current(&opctx, bp2_target)
            .await
            .unwrap();

        let conn = datastore
            .pool_connection_authorized(&opctx)
            .await
            .expect("failed to get connection");

        // NOTE: Performing this "SELECT" is a necessary step for our test, even
        // though we don't actually care about the result.
        //
        // If we don't perform this read, it is possible for CockroachDB to
        // logically order the "Ensure Resources" task before the blueprint
        // target changes.
        //
        // More on this in the block comment below.
        let mut query = QueryBuilder::new();
        query.sql("SELECT id FROM omicron.public.external_ip WHERE time_deleted IS NULL");
        let _external_ips = query
            .query::<diesel::sql_types::Uuid>()
            .load_async::<uuid::Uuid>(&*conn)
            .await
            .expect("SELECT external IPs");

        // == WHAT ORDERING DO WE EXPECT?
        //
        // We expect to have the following reads/writes:
        //
        // | Ensure Resources | Unit test |
        // | -----------------|-----------|
        // | BEGIN            |           |
        // | R(target)        |           |
        // |                  | W(target) |
        // |                  | R(data)   |
        // | W(data)          |           |
        // | COMMIT           |           |
        //
        // With this ordering, and an eye on "Read-Write", "Write-Read", and
        // "Write-Write" conflicts:
        //
        // - (R->W) "Ensure Resources" must be ordered before "Unit test", because of access to
        // "target".
        // - (R->W) "Unit test" must be ordered before "Ensure Resources", because of
        // access to "data".
        //
        // This creates a circular dependency, and therefore means "Ensure Resources"
        // cannot commit. We expect that this ordering will force CockroachDB
        // to retry the "Ensure Resources" transaction, which will cause it to
        // see the new target:
        //
        // | Ensure Resources | Unit Test |
        // | -----------------|-----------|
        // |                  | W(target) |
        // |                  | R(data)   |
        // | BEGIN            |           |
        // | R(target)        |           |
        //
        // This should cause it to abort the current transaction, as the target no longer matches.
        //
        // == WHY ARE WE DOING THIS?
        //
        // Although CockroachDB's transactions provide serializability, they
        // do not preserve "strict serializability". This means that, as long as we don't violate
        // transaction conflict ordering (aka, the "Read-Write", "Write-Read", and "Write-Write"
        // relationships used earlier), transactions can be re-ordered independently of when
        // they completed in "real time".
        //
        // Although we may want to test the following application-level invariant:
        //
        // > If the target blueprint changes while we're updating network resources, the
        // transaction should abort.
        //
        // We actually need to reframe this statement in terms of concurrency control:
        //
        // > If a transaction attempts to read the current blueprint and update network resources,
        // and concurrently the blueprint changes, the transaction should fail if any other
        // operations have concurrently attempted to read or write network resources.
        //
        // This statement is a bit more elaborate, but it more accurately describes what Cockroach
        // is doing: if the "Ensure Resources" operation COULD have completed before another
        // transaction (e.g., one updating the blueprint target), it is acceptable for the
        // transactions to be logically re-ordered in a different way than they completed in
        // real-time.

        should_write_data.store(true, Ordering::SeqCst);

        // After setting `should_write_data`, `ensure_resources_task` will finish.
        //
        // We expect that it will keep running, but before COMMIT-ing successfully,
        // it should be forced to retry.

        let err = tokio::time::timeout(
            Duration::from_secs(10),
            ensure_resources_task,
        )
        .await
        .expect(
            "time out waiting for \
                `blueprint_ensure_external_networking_resources`",
        )
        .expect("panic in `blueprint_ensure_external_networking_resources")
        .expect_err("Should have failed to ensure resources")
        .to_string();

        assert!(
            err.contains("is not the current target blueprint"),
            "Error: {err}",
        );

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    fn assert_all_zones_in_service(blueprint: &Blueprint) {
        let not_in_service = blueprint
            .expunged_zones(
                ZoneRunningStatus::Any,
                BlueprintExpungedZoneAccessReason::Test,
            )
            .collect::<Vec<_>>();
        assert!(
            not_in_service.is_empty(),
            "expected all zones to be in service, \
             found these zones not in service: {not_in_service:?}"
        );
    }

    /// Counts rows in blueprint-related tables for a specific blueprint ID.
    /// Used by both `ensure_blueprint_fully_populated` and `ensure_blueprint_fully_deleted`.
    struct BlueprintTableCounts {
        counts: BTreeMap<String, i64>,
    }

    impl BlueprintTableCounts {
        /// Create a new BlueprintTableCounts by querying all blueprint tables.
        async fn new(
            datastore: &DataStore,
            blueprint_id: BlueprintUuid,
        ) -> BlueprintTableCounts {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            macro_rules! query_count {
                ($table:ident, $blueprint_id_col:ident) => {{
                    use nexus_db_schema::schema::$table::dsl;
                    let result = dsl::$table
                        .filter(
                            dsl::$blueprint_id_col
                                .eq(to_db_typed_uuid(blueprint_id)),
                        )
                        .count()
                        .get_result_async(&*conn)
                        .await;
                    (stringify!($table), result)
                }};
            }

            let mut counts = BTreeMap::new();
            for (table_name, result) in [
                query_count!(blueprint, id),
                query_count!(bp_sled_metadata, blueprint_id),
                query_count!(bp_omicron_dataset, blueprint_id),
                query_count!(bp_omicron_physical_disk, blueprint_id),
                query_count!(bp_omicron_zone, blueprint_id),
                query_count!(bp_omicron_zone_nic, blueprint_id),
                query_count!(bp_omicron_zone_external_ip, blueprint_id),
                query_count!(bp_clickhouse_cluster_config, blueprint_id),
                query_count!(
                    bp_clickhouse_keeper_zone_id_to_node_id,
                    blueprint_id
                ),
                query_count!(
                    bp_clickhouse_server_zone_id_to_node_id,
                    blueprint_id
                ),
                query_count!(bp_oximeter_read_policy, blueprint_id),
                query_count!(bp_pending_mgs_update_sp, blueprint_id),
                query_count!(bp_pending_mgs_update_rot, blueprint_id),
                query_count!(
                    bp_pending_mgs_update_rot_bootloader,
                    blueprint_id
                ),
                query_count!(bp_pending_mgs_update_host_phase_1, blueprint_id),
                query_count!(bp_single_measurements, blueprint_id),
                query_count!(debug_log_blueprint_planning, blueprint_id),
            ] {
                let count: i64 = result.unwrap();
                counts.insert(table_name.to_string(), count);
            }

            let table_counts = BlueprintTableCounts { counts };

            // Verify no new blueprint tables were added without updating this function
            if let Err(msg) =
                table_counts.verify_all_tables_covered(datastore).await
            {
                panic!("{}", msg);
            }

            table_counts
        }

        /// Returns true if all tables are empty (0 rows).
        fn all_empty(&self) -> bool {
            self.counts.values().all(|&count| count == 0)
        }

        /// Returns a list of table names that are empty.
        fn empty_tables(&self) -> Vec<String> {
            self.counts
                .iter()
                .filter_map(
                    |(table, &count)| {
                        if count == 0 { Some(table.clone()) } else { None }
                    },
                )
                .collect()
        }

        /// Returns a list of table names that are non-empty.
        fn non_empty_tables(&self) -> Vec<String> {
            self.counts
                .iter()
                .filter_map(
                    |(table, &count)| {
                        if count > 0 { Some(table.clone()) } else { None }
                    },
                )
                .collect()
        }

        /// Get all table names that were checked.
        fn tables_checked(&self) -> BTreeSet<&str> {
            self.counts.keys().map(|s| s.as_str()).collect()
        }

        /// Verify no new blueprint tables were added without updating this function.
        async fn verify_all_tables_covered(
            &self,
            datastore: &DataStore,
        ) -> Result<(), String> {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            // Tables prefixed with `bp_` that are *not* specific to a single blueprint
            // and therefore intentionally ignored.  There is only one of these right now.
            let tables_ignored: BTreeSet<_> =
                ["bp_target"].into_iter().collect();
            let tables_checked = self.tables_checked();

            let mut query = QueryBuilder::new();
            query.sql(
                "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'bp\\_%'",
            );
            let tables_unchecked: Vec<String> = query
                .query::<diesel::sql_types::Text>()
                .load_async(&*conn)
                .await
                .expect("Failed to query information_schema for tables")
                .into_iter()
                .filter(|f: &String| {
                    let t = f.as_str();
                    !tables_ignored.contains(t) && !tables_checked.contains(t)
                })
                .collect();

            if !tables_unchecked.is_empty() {
                Err(format!(
                    "found blueprint-related table(s) not covered by BlueprintTableCounts: {}\n\n\
                    If you see this message, you probably added a blueprint table whose name started with `bp_*`. \
                    Add it to the query list in BlueprintTableCounts::new() so that this function checks the table. \
                    You may also need to update blueprint deletion/insertion code to handle rows in that table.",
                    tables_unchecked.join(", ")
                ))
            } else {
                Ok(())
            }
        }
    }

    // Verify that every blueprint-related table contains ≥1 row for `blueprint_id`.
    // Complements `ensure_blueprint_fully_deleted`.
    async fn ensure_blueprint_fully_populated(
        datastore: &DataStore,
        blueprint_id: BlueprintUuid,
    ) {
        let counts = BlueprintTableCounts::new(datastore, blueprint_id).await;

        // Exception tables that may be empty in the representative blueprint:
        // - MGS update tables: only populated when blueprint includes firmware
        //   updates
        // - ClickHouse tables: only populated when blueprint includes
        //   ClickHouse configuration
        // - debug log for planner reports: only populated when the blueprint
        //   was produced by the planner (test blueprints generally aren't)
        let exception_tables = [
            "bp_pending_mgs_update_sp",
            "bp_pending_mgs_update_rot",
            "bp_pending_mgs_update_rot_bootloader",
            "bp_pending_mgs_update_host_phase_1",
            "bp_clickhouse_cluster_config",
            "bp_clickhouse_keeper_zone_id_to_node_id",
            "bp_clickhouse_server_zone_id_to_node_id",
            "debug_log_blueprint_planning",
            "bp_single_measurements",
        ];

        // Check that all non-exception tables have at least one row
        let empty_tables = counts.empty_tables();
        let problematic_tables: Vec<_> = empty_tables
            .into_iter()
            .filter(|table| !exception_tables.contains(&table.as_str()))
            .collect();

        if !problematic_tables.is_empty() {
            panic!(
                "Expected tables to be populated for blueprint {blueprint_id}: {:?}\n\n\
                If every blueprint should be expected to have a value in this table, then this is a bug. \
                Otherwise, you may need to add a table to the exception list in `ensure_blueprint_fully_populated()`. \
                If you do this, please ensure that you add a test to `test_representative_blueprint()` that creates a \
                blueprint that _does_ populate this table and verifies it.",
                problematic_tables
            );
        }
    }

    #[tokio::test]
    async fn expectorate_insert_target_query() {
        use crate::db::raw_query_builder::expectorate_query_contents;

        let query = insert_target_query(BlueprintUuid::nil(), true, Utc::now());

        expectorate_query_contents(
            &query,
            "tests/output/insert_target_blueprint_query.sql",
        )
        .await;
    }

    #[tokio::test]
    async fn explain_insert_target_query() {
        use crate::db::explain::ExplainableAsync;

        let logctx = dev::test_setup_log("explain_insert_target_query");
        let db = TestDatabase::new_with_pool(&logctx.log).await;
        let pool = db.pool();
        let conn = pool.claim().await.unwrap();

        let query =
            insert_target_query(BlueprintUuid::nil(), false, Utc::now());

        let explanation = query
            .explain_async(&conn)
            .await
            .expect("Failed to explain query - is it valid SQL?");
        assert!(
            !explanation.contains("FULL SCAN"),
            "Found an unexpected FULL SCAN: {}",
            explanation
        );
        eprintln!("{explanation}");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Test that concurrent read and delete operations on blueprints do not
    // result in torn reads. With the fix for issue #9594, blueprint_read
    // checks for the top-level blueprint record at the END of reading, so
    // if a concurrent delete has started (which deletes the top-level record
    // first), the read will fail with "not found" rather than returning
    // partial data.
    //
    // This test spawns concurrent readers and a deleter to exercise the race
    // condition. Readers should either get the complete original blueprint
    // OR a "not found" error - never partial/torn data.
    #[tokio::test]
    async fn test_concurrent_blueprint_read_delete() {
        const TEST_NAME: &str = "test_concurrent_blueprint_read_delete";
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create two blueprints - one to be the target (so it can't be deleted)
        // and one to be deleted while being read.
        let (_, _, target_blueprint) = representative(&logctx.log, TEST_NAME);
        let authz_target = authz_blueprint_from_id(target_blueprint.id);

        // Insert target blueprint and make it the current target
        datastore
            .blueprint_insert(&opctx, &target_blueprint)
            .await
            .expect("failed to insert target blueprint");
        let target = BlueprintTarget {
            target_id: target_blueprint.id,
            enabled: true,
            time_made_target: now_db_precision(),
        };
        datastore
            .blueprint_target_set_current(&opctx, target)
            .await
            .expect("failed to set target");

        // Create a second blueprint that we'll delete while reading
        let blueprint_to_delete = {
            let mut builder = BlueprintBuilder::new_based_on(
                &logctx.log,
                &target_blueprint,
                ReflectsCollection::Indeterminate,
                "test blueprint to delete",
                PlannerRng::from_entropy(),
            )
            .expect("failed to create builder");
            builder.comment("blueprint that will be deleted");
            builder.build(BlueprintSource::Test)
        };
        let authz_blueprint = authz_blueprint_from_id(blueprint_to_delete.id);

        datastore
            .blueprint_insert(&opctx, &blueprint_to_delete)
            .await
            .expect("failed to insert blueprint to delete");

        // Verify we can read it back correctly
        let read_back = datastore
            .blueprint_read(&opctx, &authz_blueprint)
            .await
            .expect("failed to read blueprint");
        assert_eq!(blueprint_to_delete, read_back);

        // Track results from concurrent readers
        let successful_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let not_found_errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let other_errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let delete_completed = Arc::new(AtomicBool::new(false));

        // Signal when at least one read has completed, so we know readers are
        // running before we start deleting
        let (first_read_tx, first_read_rx) =
            tokio::sync::oneshot::channel::<()>();
        let first_read_tx =
            Arc::new(std::sync::Mutex::new(Some(first_read_tx)));

        // Spawn reader tasks that loop until deletion completes
        const NUM_READERS: usize = 10;
        let mut reader_handles = Vec::new();

        for _ in 0..NUM_READERS {
            let datastore = datastore.clone();
            let opctx = opctx.child(std::collections::BTreeMap::new());
            let authz_blueprint = authz_blueprint.clone();
            let blueprint_to_delete = blueprint_to_delete.clone();
            let successful_reads = successful_reads.clone();
            let not_found_errors = not_found_errors.clone();
            let other_errors = other_errors.clone();
            let delete_completed = delete_completed.clone();
            let first_read_tx = first_read_tx.clone();

            reader_handles.push(tokio::spawn(async move {
                loop {
                    match datastore
                        .blueprint_read(&opctx, &authz_blueprint)
                        .await
                    {
                        Ok(blueprint) => {
                            // If we got a blueprint back, it MUST be complete
                            // and match the original. Any mismatch would
                            // indicate a torn read.
                            assert_eq!(
                                blueprint, blueprint_to_delete,
                                "Read returned a blueprint that doesn't match \
                                 the original - this indicates a torn read!"
                            );
                            successful_reads.fetch_add(1, Ordering::Relaxed);

                            // Signal that at least one read completed (only
                            // the first sender to take the channel will send)
                            if let Some(tx) =
                                first_read_tx.lock().unwrap().take()
                            {
                                let _ = tx.send(());
                            }
                        }
                        Err(e) => {
                            let error_str = e.to_string();
                            if error_str.contains("not found") {
                                not_found_errors
                                    .fetch_add(1, Ordering::Relaxed);
                            } else {
                                eprintln!("Unexpected error: {e}");
                                other_errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }

                    // Stop reading after delete completes
                    if delete_completed.load(Ordering::Relaxed) {
                        break;
                    }
                }
            }));
        }

        // Wait for at least one successful read before deleting, so we know
        // the reader tasks have started
        first_read_rx.await.expect("no reader completed a read");

        // Delete the blueprint while readers are running
        datastore
            .blueprint_delete(&opctx, &authz_blueprint)
            .await
            .expect("failed to delete blueprint");
        delete_completed.store(true, Ordering::Relaxed);

        // Wait for all readers to complete
        for handle in reader_handles {
            handle.await.expect("reader task panicked");
        }

        // Log results for debugging.
        let successful = successful_reads.load(Ordering::Relaxed);
        let not_found = not_found_errors.load(Ordering::Relaxed);
        let other = other_errors.load(Ordering::Relaxed);
        eprintln!(
            "Results: {} successful reads, {} not-found errors, {} other errors",
            successful, not_found, other
        );

        // Key invariants:
        // - At least one successful read (we waited for this before deleting)
        // - Successful reads are validated inside the reader loop (must match
        //   the original blueprint exactly, or the assert_eq! fails)
        // - "Not found" errors are expected after deletion
        // - No other errors should occur
        assert!(
            successful > 0,
            "Expected at least one successful read (we wait for this)"
        );
        assert_eq!(other, 0, "No unexpected errors should occur");

        // Verify the target blueprint is still intact
        let target_read = datastore
            .blueprint_read(&opctx, &authz_target)
            .await
            .expect("target blueprint should still be readable");
        assert_eq!(target_blueprint, target_read);

        // Verify the deleted blueprint is fully cleaned up
        ensure_blueprint_fully_deleted(&datastore, blueprint_to_delete.id)
            .await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Roundtrip an Omicron zone NIC through the database. This exercises
    // the columns and constraints that ensure we can handle single- and
    // dual-stack NICs.
    async fn round_trip_zone_nic_through_blueprint_db(
        test_name: &'static str,
        ip_config: PrivateIpConfig,
    ) {
        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let zone_id = OmicronZoneUuid::new_v4();
        let nic = NetworkInterface {
            id: Uuid::new_v4(),
            kind: NetworkInterfaceKind::Service {
                id: zone_id.into_untyped_uuid(),
            },
            name: "test-service-nic".parse().unwrap(),
            ip_config,
            mac: "a8:40:25:ff:00:01".parse().unwrap(),
            vni: Vni::try_from(100).unwrap(),
            primary: true,
            slot: 0,
        };
        let zone = BlueprintZoneConfig {
            disposition: BlueprintZoneDisposition::InService,
            id: zone_id,
            filesystem_pool: ZpoolName::new_external(ZpoolUuid::new_v4()),
            zone_type: BlueprintZoneType::Nexus(blueprint_zone_type::Nexus {
                internal_address: "[::1]:12345".parse().unwrap(),
                lockstep_port: 12346,
                external_ips: OmicronZoneExternalFloatingIps::from_single(
                    OmicronZoneExternalFloatingIp {
                        id: ExternalIpUuid::new_v4(),
                        ip: "192.0.2.1".parse().unwrap(),
                    },
                ),
                nic: nic.clone(),
                external_tls: false,
                external_dns_servers: Vec::new(),
                nexus_generation: NexusGeneration::new(),
            }),
            image_source: BlueprintZoneImageSource::InstallDataset,
        };

        let blueprint_id = BlueprintUuid::new_v4();
        let row = BpOmicronZoneNic::new(blueprint_id, &zone)
            .expect("built blueprint NIC row")
            .expect("zone has a service NIC");

        {
            use nexus_db_schema::schema::bp_omicron_zone_nic::dsl;
            diesel::insert_into(dsl::bp_omicron_zone_nic)
                .values(row)
                .execute_async(&*conn)
                .await
                .expect("inserted blueprint zone NIC");
        }
        let read: BpOmicronZoneNic = {
            use nexus_db_schema::schema::bp_omicron_zone_nic::dsl;
            dsl::bp_omicron_zone_nic
                .filter(dsl::blueprint_id.eq(to_db_typed_uuid(blueprint_id)))
                .filter(dsl::id.eq(nic.id))
                .select(BpOmicronZoneNic::as_select())
                .first_async(&*conn)
                .await
                .expect("read back blueprint zone NIC")
        };

        // The persisted row rebuilds the exact NIC we started with.
        let round_tripped =
            read.into_network_interface_for_zone(zone_id).unwrap();
        assert_eq!(nic, round_tripped);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_bp_zone_nic_dual_stack_round_trips_through_db() {
        let ip_config = PrivateIpConfig::DualStack {
            v4: PrivateIpv4Config::new(
                "172.30.2.5".parse().unwrap(),
                "172.30.2.0/24".parse().unwrap(),
            )
            .unwrap(),
            v6: PrivateIpv6Config::new(
                "fd00:1122:3344:100::5".parse().unwrap(),
                "fd00:1122:3344:100::/64".parse().unwrap(),
            )
            .unwrap(),
        };
        round_trip_zone_nic_through_blueprint_db(
            "test_bp_zone_nic_dual_stack_round_trips_through_db",
            ip_config,
        )
        .await;
    }

    #[tokio::test]
    async fn test_bp_zone_nic_ipv6_only_round_trips_through_db() {
        let ip_config = PrivateIpConfig::V6(
            PrivateIpv6Config::new(
                "fd00:1122:3344:100::5".parse().unwrap(),
                "fd00:1122:3344:100::/64".parse().unwrap(),
            )
            .unwrap(),
        );
        round_trip_zone_nic_through_blueprint_db(
            "test_bp_zone_nic_ipv6_only_round_trips_through_db",
            ip_config,
        )
        .await;
    }

    #[tokio::test]
    async fn test_bp_zone_nic_ipv4_only_round_trips_through_db() {
        let ip_config = PrivateIpConfig::V4(
            PrivateIpv4Config::new(
                "172.30.2.5".parse().unwrap(),
                "172.30.2.0/24".parse().unwrap(),
            )
            .unwrap(),
        );
        round_trip_zone_nic_through_blueprint_db(
            "test_bp_zone_nic_ipv4_only_round_trips_through_db",
            ip_config,
        )
        .await;
    }
}
