// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Background task for propagating user provided switch configurations
//! to the bootstore via sled-agent

use crate::app::background::LoadedTargetBlueprint;
use omicron_common::http_client::internal_http_client;

use nexus_db_model::{BootstoreConfig, NETWORK_KEY};
use nexus_types::deployment::SledFilter;
use tokio::sync::watch;

use crate::app::background::BackgroundTask;
use display_error_chain::DisplayErrorChain;
use futures::FutureExt;
use futures::future::BoxFuture;
use nexus_db_queries::{
    context::OpContext, db::DataStore, db::datastore::BootstoreGenerationBump,
};
use nexus_types::identity::Asset;
use nexus_types::internal_api::background::IncompleteBootstoreConfigReport;
use nexus_types::internal_api::background::SwitchPortSettingsManagerStatus;
use omicron_common::api::external::DataPageParams;
use serde_json::json;
use sled_agent_types::early_networking::EarlyNetworkConfigEnvelope;
use sled_agent_types::system_networking::SystemNetworkingConfig;
use sled_agent_types::system_networking::WriteNetworkConfigRequest;
use slog_error_chain::InlineErrorChain;
use std::sync::Arc;

pub struct SwitchPortSettingsManager {
    datastore: Arc<DataStore>,
    rx_blueprint: watch::Receiver<Option<LoadedTargetBlueprint>>,
}

impl SwitchPortSettingsManager {
    pub fn new(
        datastore: Arc<DataStore>,
        rx_blueprint: watch::Receiver<Option<LoadedTargetBlueprint>>,
    ) -> Self {
        Self { datastore, rx_blueprint }
    }
}

impl BackgroundTask for SwitchPortSettingsManager {
    fn activate<'a>(
        &'a mut self,
        opctx: &'a OpContext,
    ) -> BoxFuture<'a, serde_json::Value> {
        async move {
            let log = opctx.log.clone();

            let racks = match self.datastore.rack_list_initialized(opctx, &DataPageParams::max_page()).await {
                Ok(racks) => racks,
                Err(e) => {
                    error!(log, "failed to retrieve racks from database";
                        "error" => %DisplayErrorChain::new(&e)
                    );
                    return json!({
                        "error":
                            format!(
                                "failed to retrieve racks from database : {}",
                                DisplayErrorChain::new(&e)
                            )
                    });
                },
            };


            let sleds = match self
                .datastore
                .sled_list_all_batched(opctx, SledFilter::Commissioned)
                .await
            {
                Ok(sleds) => sleds,
                Err(e) => {
                    error!(log, "failed to retrieve sleds from database";
                           "error" => %DisplayErrorChain::new(&e)
                    );
                    return json!({
                        "error":
                        format!(
                            "failed to retrieve sleds from database : {}",
                            DisplayErrorChain::new(&e)
                        )
                    });
                }
            };

            let mut status = SwitchPortSettingsManagerStatus::default();

            // TODO: https://github.com/oxidecomputer/omicron/issues/3090
            // Every rack gets the same BFD sessions, service zone NAT entries
            // and infra IP range for now.
            for rack in &racks {
                let rack_id = rack.id().to_string();
                let log = log.new(slog::o!("rack_id" => rack_id));

                let scrimlet_clients = sleds
                    .iter()
                    .filter(|s| s.rack_id() == rack.id())
                    .filter(|s| s.is_scrimlet())
                    .map(|s| {
                        sled_agent_client::Client::new_with_client(
                            &format!("http://{}", s.address()),
                            internal_http_client(),
                            log.clone(),
                        )
                    });

                //
                // calculate and apply bootstore changes
                //

                let input = match nexus_switch_config_preparation::read_and_assemble(
                    &self.datastore,
                    opctx,
                    &log,
                    rack.id(),
                    rack.rack_subnet,
                )
                .await
                {
                    Ok(input) => input,
                    Err(e) => {
                        error!(
                            log,
                            "failed to read bootstore network config; \
                             skipping rack";
                            "error" => InlineErrorChain::new(&e),
                        );
                        continue;
                    }
                };
                let expected_generation = input.bootstore_generation;

                let rack_network_config =
                    match nexus_switch_config::build_rack_network_config(
                        input,
                    ) {
                        Ok(rack_network_config) => rack_network_config,
                        Err(report) => {
                            error!(
                                log,
                                "incomplete bootstore network config; \
                                 skipping rack";
                                "problems" => %report,
                            );
                            status.incomplete_bootstore_configs.push(
                                IncompleteBootstoreConfigReport {
                                    rack_id: rack.id(),
                                    problems: report
                                        .problems
                                        .iter()
                                        .map(|problem| problem.to_string())
                                        .collect(),
                                },
                            );
                            continue;
                        }
                    };

                let Some(LoadedTargetBlueprint { blueprint, .. }) =
                    self.rx_blueprint.borrow_and_update().clone()
                else {
                    warn!(log, "blueprint not yet loaded - skipping sync");
                    continue;
                };
                let service_zone_nat_entries =
                    match blueprint.to_service_zone_nat_entries() {
                        Ok(entries) => entries,
                        Err(err) => {
                            error!(
                                log,
                                "cannot construct service zone NAT entries \
                                 from blueprint";
                                InlineErrorChain::new(&err),
                            );
                            continue;
                        }
                    };

                let desired_config = SystemNetworkingConfig {
                    rack_network_config,
                    service_zone_nat_entries: Some(service_zone_nat_entries),
                };

                // bootstore_needs_update is a boolean value that determines
                // whether or not we need to increment the bootstore version and
                // push a new config to the sled agents.
                //
                // * If the config we've built from the switchport configuration
                //   information is different from the last config we've cached
                //   in the db, we update the config, cache it in the db, and
                //   apply it.
                // * If the bootstore generation is ahead of the last cached
                //   config, a previous run may have pushed a config without
                //   caching it, so we try to update.
                // * If the last cached config cannot be succesfully
                //   deserialized into our current bootstore format, we assume
                //   that it is an older format and update the config,
                //   cache it in the db, and apply it.
                // * If there is no last cached config, we assume that this is
                //   the first time this rpw has run for the given rack, so we
                //   update the config, cache it in the db, and apply it.
                // * If we cannot fetch the latest version due to a db error,
                //   something is broken so we don't do anything.
                let bootstore_needs_update = match self
                    .datastore
                    .get_latest_bootstore_config(
                        opctx,
                        rack.id(),
                        NETWORK_KEY.into(),
                    )
                    .await
                {
                    Ok(Some(BootstoreConfig { data, generation, .. })) => {
                        match EarlyNetworkConfigEnvelope::deserialize_from_value(data.clone())
                            .and_then(|envelope| envelope.deserialize_body())
                        {
                            Ok(config) => {
                                // `RackNetworkConfig` keeps ports, BGP configs
                                // and BFD sessions sorted, so `!=` is enough.
                                let differs = config != desired_config;
                                if differs {
                                    info!(
                                        log,
                                        "will update bootstore with new \
                                         contents"
                                    );
                                }
                                let cache_is_stale =
                                    generation < expected_generation;
                                if cache_is_stale {
                                    info!(
                                        log,
                                        "will try to update bootstore: \
                                         generation is ahead of the last \
                                         cached config";
                                        "cached_generation" => generation,
                                        "generation" => expected_generation,
                                    );
                                }
                                differs || cache_is_stale
                            },
                            Err(e) => {
                                error!(
                                    log,
                                    "bootstore config failed to deserialize \
                                     to current EarlyNetworkConfig format";
                                    "key" => %NETWORK_KEY,
                                    "value" => %data,
                                    "error" => %e,
                                );
                                true
                            },
                        }
                    },
                    Ok(None) => {
                        warn!(
                            log,
                            "no bootstore config found in db";
                            "key" => %NETWORK_KEY,
                        );
                        true
                    },
                    Err(e) => {
                        error!(
                            log,
                            "error while fetching last applied bootstore config";
                            "key" => %NETWORK_KEY,
                            "error" => %e,
                        );
                        continue;
                    },
                };

                // The following code is designed to give us the following
                // properties
                // * We only push updates to the bootstore (sled-agents) if
                //   configuration on our side (nexus) has relevant changes,
                //   or a previous successful push may not have been saved to
                //   the db.
                // * If the RPW encounters a critical error or crashes at any
                //   point of the operation, it will retry the configuration
                //   again during the next run
                // * We are able to accomplish the above without inspecting
                //   the bootstore on the sled-agents
                // * We never overwrite the bootstore with an older config.
                //
                // For example, in the event that we crash after pushing to
                // the sled-agents successfully, but before writing the
                // results to the db
                // 1. RPW will restart
                // 2. RPW will build a new network config
                // 3. RPW will compare against the last version stored in the db
                // 4. RPW will decide to apply the config (again)
                // 5. RPW will bump the version (again)
                // 6. RPW will send a new bootstore update to the agents (with
                //    the same info as last time, but with a new version)
                // 7. RPW will record the update in the db
                // 8. We are now back on the happy path
                if bootstore_needs_update {
                    // We should only write if we manage to bump the bootstore
                    // gen number from `expected_generation`, which is done
                    // atomically with a "compare-and-swap" approach. This
                    // guarantees that we never write a networking
                    // configuration that is older than one already written.
                    let generation = match self.datastore
                        .try_bump_bootstore_generation(
                            opctx,
                            rack.id(),
                            NETWORK_KEY.into(),
                            expected_generation,
                            blueprint.id,
                        )
                        .await
                    {
                        Ok(BootstoreGenerationBump::Bumped(value)) => value,
                        Ok(BootstoreGenerationBump::UnexpectedGeneration) => {
                            // Lost the race to another nexus.
                            info!(
                                log,
                                "bootstore generation changed since the config \
                                 was read (another Nexus likely wrote first); \
                                 skipping";
                                "key" => %NETWORK_KEY,
                                "expected_generation" => ?expected_generation,
                            );
                            continue;
                        },
                        Err(e) => {
                            error!(
                                log,
                                "failed to bump bootstore generation";
                                "key" => %NETWORK_KEY,
                                "error" => %e,
                            );
                            continue;
                        },
                    };

                    info!(
                        &log,
                        "updating bootstore config";
                        "config" => ?desired_config,
                    );

                    let write_request = {
                        let generation = match u64::try_from(generation) {
                            Ok(generation) => generation,
                            Err(_) => {
                                error!(
                                    log,
                                    "got negative generation from db";
                                    "generation" => generation,
                                );
                                continue;
                            }
                        };
                        WriteNetworkConfigRequest {
                            generation,
                            body: desired_config,
                        }
                    };

                    // Update the bootstore. We eagerly push updates to both scrimlets.
                    let mut one_succeeded = false;
                    for client in scrimlet_clients {
                        if let Err(e) = client.write_network_bootstore_config(&write_request).await {
                            error!(
                                log,
                                "error updating bootstore";
                                "scrimlet_client" => ?client,
                                "request" => ?write_request,
                                "error" => %e,
                            )
                        } else {
                            one_succeeded = true;
                        }
                    }

                    // if at least one succeeded, record this update in the db
                    if one_succeeded {
                        // Wrap the new config in an envelope to attach the
                        // current body schema version.
                        let envelope = EarlyNetworkConfigEnvelope::from(
                            &write_request.body,
                        );
                        let config = BootstoreConfig {
                            key: NETWORK_KEY.into(),
                            generation,
                            // We're serializing an envelope (guaranteed to be
                            // representable as JSON) to JSON in memory, so this
                            // can't fail.
                            data: serde_json::to_value(&envelope).expect(
                                "EarlyNetworkConfigEnvelope can be serialized \
                                 as JSON",
                            ),
                            time_created: chrono::Utc::now(),
                            time_deleted: None,
                            rack_id: rack.id().into(),
                        };
                        if let Err(e) = self.datastore.ensure_bootstore_config(opctx, config.clone()).await {
                            // if this fails, worst case scenario is that we will send the bootstore
                            // information it already has on the next run
                            error!(
                                log,
                                "error while caching bootstore config in db";
                                "config" => ?config,
                                "error" => %e,
                            );
                        }
                    }
                }
            }
            // TODO: we have some early returns in this task. We should instead
            // collect all problems and return them in the response.
            //
            // As part of that, we should move the body into an
            // `activate_impl(...)` function which returns a
            // `SwitchPortManagerStatus`. That'll force us to not do early
            // returns.
            json!(status)
        }
        .boxed()
    }
}
