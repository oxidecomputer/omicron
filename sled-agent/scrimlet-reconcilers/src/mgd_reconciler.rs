// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Reconciler responsible for configuration of `mgd` within a scrimlet's switch
//! zone.
//!
//! Each `apply_routers` reconcilement request sends the complete set of
//! desired routers for the given switch. `mgd` removes the routers that
//! are missing from the request and creates or updates the others.
//!
//! The "default" router carries the rack's uplink configuration (BGP,
//! static routes, BFD) built from `RackNetworkConfig`, filtered to this
//! switch slot.

use crate::ScrimletReconcilersMode;
use crate::reconciler_task::Reconciler;
use crate::switch_zone_slot::ThisSledSwitchSlot;
use bootstrap_agent_lockstep_types::scrimlet_reconcilers::mgd::MgdReconcilerStatus;
use mg_admin_client::Client;
use mg_admin_client::types::ApplyResult;
use mg_api_types::bfd::BfdPeerConfig as MgdBfdPeerConfig;
use mg_api_types::bfd::SessionMode as MgdSessionMode;
use mg_api_types::bgp::config::BgpPeerConfig as MgdBgpPeerConfig;
use mg_api_types::bgp::config::BgpPeerParameters as MgdBgpPeerParameters;
use mg_api_types::bgp::config::Ipv4UnicastConfig as MgdIpv4UnicastConfig;
use mg_api_types::bgp::config::Ipv6UnicastConfig as MgdIpv6UnicastConfig;
use mg_api_types::bgp::config::JitterRange as MgdJitterRange;
use mg_api_types::bgp::config::UnnumberedBgpPeerConfig as MgdUnnumberedBgpPeerConfig;
use mg_api_types::bgp::policy::ImportExportPolicy4 as MgdImportExportPolicy4;
use mg_api_types::bgp::policy::ImportExportPolicy6 as MgdImportExportPolicy6;
use mg_api_types::rdb::DEFAULT_RIB_PRIORITY_STATIC;
use mg_api_types::router::ApplyRoutersRequest;
use mg_api_types::router::BgpSpec;
use mg_api_types::router::RouterId;
use mg_api_types::router::RouterSpec;
use mg_api_types::static_routes::StaticRoute4 as MgdStaticRoute4;
use mg_api_types::static_routes::StaticRoute6 as MgdStaticRoute6;
use oxnet::IpNet;
use sled_agent_types::early_networking::BfdMode;
use sled_agent_types::early_networking::BfdPeerConfig;
use sled_agent_types::early_networking::BgpConfig;
use sled_agent_types::early_networking::BgpPeerConfig;
use sled_agent_types::early_networking::ImportExportPolicy;
use sled_agent_types::early_networking::RackNetworkConfig;
use sled_agent_types::early_networking::RouteConfig;
use sled_agent_types::early_networking::RouterPeerType;
use sled_agent_types::system_networking::SystemNetworkingConfig;
use slog::Logger;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::num::NonZeroU8;
use std::time::Duration;

// This is more of an implementation detail of the BGP implementation. It
// defines the maximum time the peering engine will wait for external messages
// before breaking to check for shutdown conditions.
const BGP_SESSION_RESOLUTION: u64 = 100;

// The standard BGP port.
const BGP_PORT: u16 = 179;

const DEFAULT_ROUTER_NAME: &str = "default";
const DEFAULT_ROUTER_UUID: RouterId = RouterId(uuid::Uuid::nil());

#[derive(Debug)]
pub(crate) struct MgdReconciler {
    client: Client,
    switch_slot: ThisSledSwitchSlot,
}

impl Reconciler for MgdReconciler {
    type Status = MgdReconcilerStatus;

    const LOGGER_COMPONENT_NAME: &'static str = "MgdReconciler";
    const RE_RECONCILE_INTERVAL: Duration = Duration::from_secs(30);

    fn new(
        mode: ScrimletReconcilersMode,
        switch_slot: ThisSledSwitchSlot,
        parent_log: &Logger,
    ) -> Self {
        Self { client: mode.mgd_client(parent_log), switch_slot }
    }

    async fn do_reconciliation(
        &mut self,
        system_networking_config: &SystemNetworkingConfig,
        log: &Logger,
    ) -> Self::Status {
        let routers =
            desired_routers(system_networking_config, self.switch_slot, log);
        let request = ApplyRoutersRequest { routers };

        match self.client.apply_routers(&request).await {
            Ok(response) => {
                let mut applied = Vec::new();
                let mut not_applied = Vec::new();
                for router in response.into_inner().routers {
                    match router.result {
                        ApplyResult::Applied => applied.push(router.name),
                        ApplyResult::NotApplied(reason) => {
                            let reason = format!(
                                "{} ({}): {reason}",
                                router.name, router.id
                            );
                            warn!(log, "mgd did not apply a router"; "reason" => &reason);
                            not_applied.push(reason);
                        }
                    }
                }

                MgdReconcilerStatus::Reconciled { applied, not_applied }
            }
            Err(err) => MgdReconcilerStatus::Failed(format!(
                "failed to apply routers to mgd: {}",
                InlineErrorChain::new(&err)
            )),
        }
    }
}

/// Build the complete set of desired routers for this switch's mgd.
///
/// Currently contains only the default router, derived from the uplink
/// settings.
fn desired_routers(
    config: &SystemNetworkingConfig,
    our_switch_slot: ThisSledSwitchSlot,
    log: &Logger,
) -> Vec<RouterSpec> {
    vec![derive_default_router(
        &config.rack_network_config,
        our_switch_slot,
        log,
    )]
}

/// Build the default router's spec from the rack's uplink configuration.
fn derive_default_router(
    config: &RackNetworkConfig,
    our_switch_slot: ThisSledSwitchSlot,
    log: &Logger,
) -> RouterSpec {
    let bgp = derive_uplink_bgp_spec(config, our_switch_slot, log);
    let (static4, static6) =
        derive_uplink_static_routes(config, our_switch_slot, log);
    let bfd_peers = derive_uplink_bfd_peers(config, our_switch_slot);

    RouterSpec {
        name: DEFAULT_ROUTER_NAME.to_string(),
        id: DEFAULT_ROUTER_UUID,
        bgp,
        static4,
        static6,
        bfd_peers,
    }
}

fn derive_uplink_bgp_spec(
    config: &RackNetworkConfig,
    our_switch_slot: ThisSledSwitchSlot,
    log: &Logger,
) -> Option<BgpSpec> {
    // Filter down to just the peers of the ports matching our switch slot.
    let our_bgp_peers: Vec<_> = config
        .ports
        .iter()
        .filter(|port| port.switch == our_switch_slot)
        .flat_map(|port| port.bgp_peers.iter().map(|peer| (&port.port, peer)))
        .collect();
    if our_bgp_peers.is_empty() {
        return None;
    }

    // The first peer with a valid ASN picks the switch's BGP configuration.
    let bgp_config = our_bgp_peers
        .iter()
        .find_map(|(_, peer)| config.bgp.iter().find(|c| c.asn == peer.asn));
    let Some(BgpConfig { asn, originate, shaper, checker, max_paths }) =
        bgp_config
    else {
        warn!(
            log,
            "skipped the BGP peers because none of their ASNs has a BGP config"
        );
        return None;
    };

    // TODO-correctness Nexus historically used the port name as the group
    // name. Does this matter?
    let mut numbered_peers: HashMap<String, Vec<MgdBgpPeerConfig>> =
        HashMap::new();
    let mut unnumbered_peers: HashMap<String, Vec<MgdUnnumberedBgpPeerConfig>> =
        HashMap::new();
    let mut seen_numbered = BTreeSet::new();
    for (port_name, peer) in our_bgp_peers {
        // We skip peers from different BGP configuration (i.e. != ASNs).
        if peer.asn != *asn {
            warn!(
                log,
                "skipped a BGP peer whose ASN is not the ASN of this \
                 switch's BGP config";
                "port" => port_name,
                "peer_asn" => peer.asn,
                "asn" => asn,
            );
            continue;
        }
        let parameters = uplink_peer_parameters(peer);
        match &peer.addr {
            RouterPeerType::Numbered(numbered_router) => {
                let ip = numbered_router.target_addr();
                let host = SocketAddr::new(ip.into(), BGP_PORT);
                if !seen_numbered.insert(host) {
                    warn!(
                        log,
                        "skipped a BGP peer with the same address as \
                         another peer on this switch";
                        "peer" => %host,
                        "port" => port_name,
                    );
                    continue;
                }
                numbered_peers.entry(port_name.clone()).or_default().push(
                    MgdBgpPeerConfig {
                        host: host.into(),
                        name: ip.to_string(),
                        parameters,
                    },
                );
            }
            RouterPeerType::Unnumbered(unnumbered_router) => {
                let interface = format!("tfport{port_name}_0");
                let Entry::Vacant(entry) =
                    unnumbered_peers.entry(port_name.clone())
                else {
                    warn!(
                        log,
                        "skipped an unnumbered BGP peer on an interface \
                         that already has one";
                        "interface" => %interface,
                    );
                    continue;
                };
                entry.insert(vec![MgdUnnumberedBgpPeerConfig {
                    interface,
                    name: format!("unnumbered-{port_name}"),
                    router_lifetime: unnumbered_router.router_lifetime.as_u16(),
                    parameters,
                }]);
            }
        }
    }

    Some(BgpSpec {
        asn: *asn,
        originate: originate.clone(),
        checker: checker.clone(),
        shaper: shaper.clone(),
        peers: numbered_peers,
        unnumbered_peers,
        max_paths: Some(max_paths.as_nonzero_u8()),
    })
}

fn derive_uplink_static_routes(
    config: &RackNetworkConfig,
    our_switch_slot: ThisSledSwitchSlot,
    log: &Logger,
) -> (Vec<MgdStaticRoute4>, Vec<MgdStaticRoute6>) {
    let mut static4 = Vec::new();
    let mut static6 = Vec::new();
    for route in config
        .ports
        .iter()
        .filter(|port| port.switch == our_switch_slot)
        .flat_map(|port| port.routes.iter())
    {
        let &RouteConfig { destination, nexthop, vlan_id, rib_priority } =
            route;
        // TODO The rack network config uses `None` as a sentinel for "the
        // default priority". This isn't what we want long-term; see
        // https://github.com/oxidecomputer/maghemite/issues/646#issuecomment-3948331208.
        let rib_priority = rib_priority.unwrap_or(DEFAULT_RIB_PRIORITY_STATIC);
        match (nexthop, destination) {
            // An IPv6 nexthop for an IPv4 prefix is valid (v4-over-v6).
            (nexthop, IpNet::V4(prefix)) => static4.push(MgdStaticRoute4 {
                prefix,
                nexthop,
                vlan_id,
                rib_priority,
            }),
            (IpAddr::V6(nexthop), IpNet::V6(prefix)) => {
                static6.push(MgdStaticRoute6 {
                    prefix,
                    nexthop,
                    vlan_id,
                    rib_priority,
                })
            }
            (IpAddr::V4(nexthop), IpNet::V6(prefix)) => {
                warn!(
                    log,
                    "skipped a static route with an IPv6 destination and \
                     an IPv4 nexthop";
                    "destination" => %prefix,
                    "nexthop" => %nexthop,
                );
            }
        }
    }

    (static4, static6)
}

fn derive_uplink_bfd_peers(
    config: &RackNetworkConfig,
    our_switch_slot: ThisSledSwitchSlot,
) -> Vec<MgdBfdPeerConfig> {
    config
        .bfd
        .iter()
        .filter(|peer| peer.switch == our_switch_slot)
        .map(|peer| {
            let &BfdPeerConfig {
                local,
                remote,
                detection_threshold,
                required_rx,
                mode,
                switch: _, // filtered above
            } = peer;
            // If local is not specified, listen on any address of the IP family.
            let listen = local.unwrap_or_else(|| match remote {
                IpAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
                IpAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
            });
            // TODO-cleanup We should extend NonZeroU8 up the stack.
            // <https://github.com/oxidecomputer/omicron/issues/10657>
            let detection_threshold =
                NonZeroU8::new(detection_threshold).unwrap_or(NonZeroU8::MIN);

            MgdBfdPeerConfig {
                peer: remote,
                listen,
                required_rx,
                detection_threshold,
                mode: convert_bfd_mode(mode),
            }
        })
        .collect()
}

fn uplink_peer_parameters(peer: &BgpPeerConfig) -> MgdBgpPeerParameters {
    let BgpPeerConfig {
        asn: _, // ASN came from the router's BGP config
        // TODO-cleanup We expect this field to contain the name of the port
        // the peer is configured on; we should restructure the port config to
        // make this relationship more precise.
        port: _,
        addr,
        hold_time,
        idle_hold_time,
        delay_open,
        connect_retry,
        keepalive,
        remote_asn,
        min_ttl,
        md5_auth_key,
        multi_exit_discriminator,
        communities,
        local_pref,
        enforce_first_as,
        allowed_import,
        allowed_export,
        vlan_id,
    } = peer;
    let import = as_list(allowed_import);
    let export = as_list(allowed_export);
    let src_addr = addr.src_addr().map(Into::into);

    MgdBgpPeerParameters {
        hold_time: hold_time.unwrap_or(BgpPeerConfig::DEFAULT_HOLD_TIME),
        idle_hold_time: idle_hold_time
            .unwrap_or(BgpPeerConfig::DEFAULT_IDLE_HOLD_TIME),
        delay_open: delay_open.unwrap_or(BgpPeerConfig::DEFAULT_DELAY_OPEN),
        connect_retry: connect_retry
            .unwrap_or(BgpPeerConfig::DEFAULT_CONNECT_RETRY),
        keepalive: keepalive.unwrap_or(BgpPeerConfig::DEFAULT_KEEPALIVE),
        resolution: BGP_SESSION_RESOLUTION,
        passive: false,
        remote_asn: *remote_asn,
        min_ttl: *min_ttl,
        md5_auth_key: md5_auth_key.clone(),
        multi_exit_discriminator: *multi_exit_discriminator,
        communities: communities.clone(),
        local_pref: *local_pref,
        enforce_first_as: *enforce_first_as,
        vlan_id: *vlan_id,
        ipv4_unicast: Some(unicast4(import, export)),
        ipv6_unicast: Some(unicast6(import, export)),
        deterministic_collision_resolution: false,
        idle_hold_jitter: None,
        connect_retry_jitter: Some(MgdJitterRange { min: 0.75, max: 1.0 }),
        src_addr,
        src_port: None,
    }
}

/// The allow list of a policy, or `None` for no filtering.
fn as_list(policy: &ImportExportPolicy) -> Option<&[IpNet]> {
    match policy {
        ImportExportPolicy::NoFiltering => None,
        ImportExportPolicy::Allow(list) => Some(list),
    }
}

/// IPv4 unicast config with the IPv4 prefixes of the allow lists.
fn unicast4(
    allowed_import: Option<&[IpNet]>,
    allowed_export: Option<&[IpNet]>,
) -> MgdIpv4UnicastConfig {
    MgdIpv4UnicastConfig {
        nexthop: None,
        import_policy: policy4(allowed_import),
        export_policy: policy4(allowed_export),
    }
}

/// IPv6 unicast config with the IPv6 prefixes of the allow lists.
fn unicast6(
    allowed_import: Option<&[IpNet]>,
    allowed_export: Option<&[IpNet]>,
) -> MgdIpv6UnicastConfig {
    MgdIpv6UnicastConfig {
        nexthop: None,
        import_policy: policy6(allowed_import),
        export_policy: policy6(allowed_export),
    }
}

/// Keeps the IPv4 prefixes of an allow list.
fn policy4(list: Option<&[IpNet]>) -> MgdImportExportPolicy4 {
    match list {
        None => MgdImportExportPolicy4::NoFiltering,
        Some(list) => MgdImportExportPolicy4::Allow(
            list.iter()
                .filter_map(|net| match net {
                    IpNet::V4(net) => Some(*net),
                    IpNet::V6(_) => None,
                })
                .collect(),
        ),
    }
}

/// Keeps the IPv6 prefixes of an allow list.
fn policy6(list: Option<&[IpNet]>) -> MgdImportExportPolicy6 {
    match list {
        None => MgdImportExportPolicy6::NoFiltering,
        Some(list) => MgdImportExportPolicy6::Allow(
            list.iter()
                .filter_map(|net| match net {
                    IpNet::V6(net) => Some(*net),
                    IpNet::V4(_) => None,
                })
                .collect(),
        ),
    }
}

fn convert_bfd_mode(mode: BfdMode) -> MgdSessionMode {
    match mode {
        BfdMode::SingleHop => MgdSessionMode::SingleHop,
        BfdMode::MultiHop => MgdSessionMode::MultiHop,
    }
}

#[cfg(test)]
mod tests;
