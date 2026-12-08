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
use sled_agent_types::early_networking::RackNetworkConfig;
use sled_agent_types::system_networking::BlueprintExternalNetworkingConfig;
use sled_agent_types::system_networking::SystemNetworkingConfig;
use sled_agent_types::system_networking::WriteNetworkConfigRequest;
use slog_error_chain::InlineErrorChain;
use std::{collections::HashSet, hash::Hash, sync::Arc};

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
                    blueprint_external_networking_config: Some(
                        BlueprintExternalNetworkingConfig {
                            blueprint_external_networking_generation: blueprint
                                .external_networking_generation,
                            service_zone_nat_entries,
                        },
                    ),
                };

                // bootstore_needs_update is a boolean value that determines
                // whether or not we need to increment the bootstore version and
                // push a new config to the sled agents.
                //
                // * If the config we've built from the switchport configuration
                //   information is different from the last config we've cached
                //   in the db, we update the config, cache it in the db, and
                //   apply it.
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
                    Ok(Some(BootstoreConfig { data, .. })) => {
                        match EarlyNetworkConfigEnvelope::deserialize_from_value(data.clone())
                            .and_then(|envelope| envelope.deserialize_body())
                        {
                            Ok(config) => {
                                does_bootstore_need_update(
                                    &config,
                                    &desired_config,
                                    &log,
                                )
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
                //   configuration on our side (nexus) has relevant changes.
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

fn hashset_eq<T>(left: &[T], right: &[T]) -> bool
where
    T: Hash + Eq,
{
    let left = left.iter().collect::<HashSet<&T>>();
    let right = right.iter().collect::<HashSet<&T>>();
    left == right
}

// Whether `desired` differs from `current`, the most-recently-written bootstore
// contents.
fn does_bootstore_need_update(
    current: &SystemNetworkingConfig,
    desired: &SystemNetworkingConfig,
    log: &slog::Logger,
) -> bool {
    let SystemNetworkingConfig {
        rack_network_config:
            RackNetworkConfig {
                rack_subnet: current_subnet,
                infra_ip_first: current_infra_ip_first,
                infra_ip_last: current_infra_ip_last,
                ports: current_ports,
                bgp: current_bgp,
                bfd: current_bfd,
            },
        blueprint_external_networking_config: current_blueprint,
    } = current;

    let SystemNetworkingConfig {
        rack_network_config:
            RackNetworkConfig {
                rack_subnet: desired_subnet,
                infra_ip_first: desired_infra_ip_first,
                infra_ip_last: desired_infra_ip_last,
                ports: desired_ports,
                bgp: desired_bgp,
                bfd: desired_bfd,
            },
        blueprint_external_networking_config: desired_blueprint,
    } = desired;

    let differs = !hashset_eq(current_bgp, desired_bgp)
        || !hashset_eq(current_bfd, desired_bfd)
        || !hashset_eq(current_ports.as_slice(), desired_ports.as_slice())
        || current_subnet != desired_subnet
        || current_infra_ip_first != desired_infra_ip_first
        || current_infra_ip_last != desired_infra_ip_last
        || current_blueprint != desired_blueprint;

    if differs {
        info!(log, "will update bootstore with new contents");
    } else {
        info!(log, "will not update bootstore: it is up to date");
    }

    differs
}

#[cfg(test)]
mod tests {
    use super::*;
    use iddqd::IdOrdMap;
    use omicron_common::api::external::Vni;
    use omicron_generation_kinds::Generation;
    use omicron_test_utils::dev::test_setup_log;
    use sled_agent_types::early_networking::PortConfig;
    use sled_agent_types::early_networking::UplinkPorts;
    use sled_agent_types::inventory::SourceNatConfigGeneric;
    use sled_agent_types::system_networking::ServiceZoneNatEntries;
    use sled_agent_types::system_networking::ServiceZoneNatEntry;
    use sled_agent_types::system_networking::ServiceZoneNatKind;

    fn make_rack_network_config(rack_subnet: &str) -> RackNetworkConfig {
        RackNetworkConfig {
            rack_subnet: rack_subnet.parse().unwrap(),
            infra_ip_first: "172.20.15.21".parse().unwrap(),
            infra_ip_last: "172.20.15.22".parse().unwrap(),
            // `UplinkPorts` must be non-empty -- use a single placeholder port.
            ports: UplinkPorts::new(vec![PortConfig::empty_for_tests("qsfp0")])
                .expect("placeholder port list is non-empty"),
            bgp: vec![],
            bfd: vec![],
        }
    }

    fn make_nat_entries(nexus_external_ip: &str) -> ServiceZoneNatEntries {
        ServiceZoneNatEntries::try_from(
            [
                ServiceZoneNatEntry {
                    zone_id: "00000000-0000-0000-0000-000000000001"
                        .parse()
                        .unwrap(),
                    sled_underlay_ip: "fd00:1122:3344:101::1".parse().unwrap(),
                    nic_mac: "A8:40:25:FF:80:00".parse().unwrap(),
                    vni: Vni::SERVICES_VNI,
                    kind: ServiceZoneNatKind::BoundaryNtp {
                        snat_cfg: SourceNatConfigGeneric::new(
                            "172.20.26.1".parse().unwrap(),
                            0,
                            16383,
                        )
                        .expect("valid snat cfg"),
                    },
                },
                ServiceZoneNatEntry {
                    zone_id: "00000000-0000-0000-0000-000000000002"
                        .parse()
                        .unwrap(),
                    sled_underlay_ip: "fd00:1122:3344:102::1".parse().unwrap(),
                    nic_mac: "A8:40:25:FF:80:01".parse().unwrap(),
                    vni: Vni::SERVICES_VNI,
                    kind: ServiceZoneNatKind::ExternalDns {
                        external_ip: "172.20.26.2".parse().unwrap(),
                    },
                },
                ServiceZoneNatEntry {
                    zone_id: "00000000-0000-0000-0000-000000000003"
                        .parse()
                        .unwrap(),
                    sled_underlay_ip: "fd00:1122:3344:103::1".parse().unwrap(),
                    nic_mac: "A8:40:25:FF:80:02".parse().unwrap(),
                    vni: Vni::SERVICES_VNI,
                    kind: ServiceZoneNatKind::Nexus {
                        external_ip: nexus_external_ip.parse().unwrap(),
                    },
                },
            ]
            .into_iter()
            .collect::<IdOrdMap<_>>(),
        )
        .expect("valid service zone NAT entries")
    }

    fn make_blueprint_config(
        service_zone_nat_entries: ServiceZoneNatEntries,
    ) -> BlueprintExternalNetworkingConfig {
        BlueprintExternalNetworkingConfig {
            blueprint_external_networking_generation: Generation::new(),
            service_zone_nat_entries,
        }
    }

    fn make_system_networking_config(
        rnc: RackNetworkConfig,
        blueprint: Option<BlueprintExternalNetworkingConfig>,
    ) -> SystemNetworkingConfig {
        SystemNetworkingConfig {
            rack_network_config: rnc,
            blueprint_external_networking_config: blueprint,
        }
    }

    #[test]
    fn bootstore_update_when_nat_differs() {
        let logctx = test_setup_log("bootstore_update_when_nat_differs");

        let rnc = make_rack_network_config("fd00:1122:3344:100::/56");
        let current = make_system_networking_config(
            rnc.clone(),
            Some(make_blueprint_config(make_nat_entries("172.20.26.3"))),
        );
        let desired = make_system_networking_config(
            rnc,
            Some(make_blueprint_config(make_nat_entries("172.20.26.4"))),
        );

        assert!(does_bootstore_need_update(&current, &desired, &logctx.log));

        logctx.cleanup_successful();
    }

    #[test]
    fn bootstore_update_when_nat_matches_but_rnc_differs() {
        let logctx =
            test_setup_log("bootstore_update_when_nat_matches_but_rnc_differs");

        let blueprint =
            Some(make_blueprint_config(make_nat_entries("172.20.26.3")));
        let current = make_system_networking_config(
            make_rack_network_config("fd00:1122:3344:100::/56"),
            blueprint.clone(),
        );
        let desired = make_system_networking_config(
            make_rack_network_config("fd00:1122:3344:200::/56"),
            blueprint,
        );

        assert!(does_bootstore_need_update(&current, &desired, &logctx.log));

        logctx.cleanup_successful();
    }

    #[test]
    fn bootstore_no_update_when_everything_matches() {
        let logctx =
            test_setup_log("bootstore_no_update_when_everything_matches");

        let current = make_system_networking_config(
            make_rack_network_config("fd00:1122:3344:100::/56"),
            Some(make_blueprint_config(make_nat_entries("172.20.26.3"))),
        );
        let desired = current.clone();

        assert!(!does_bootstore_need_update(&current, &desired, &logctx.log));

        logctx.cleanup_successful();
    }
}
