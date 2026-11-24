// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::*;
use omicron_test_utils::dev;
use sled_agent_types::early_networking::LinkSpeed;
use sled_agent_types::early_networking::MaxPathConfig;
use sled_agent_types::early_networking::NumberedRouter;
use sled_agent_types::early_networking::PortConfig;
use sled_agent_types::early_networking::RouterLifetimeConfig;
use sled_agent_types::early_networking::RouterPeerIpAddr;
use sled_agent_types::early_networking::SwitchSlot;
use sled_agent_types::early_networking::UnnumberedRouter;
use sled_agent_types::early_networking::UplinkPorts;

// Assumes `ThisSledSwitchSlot::TEST_FAKE` is switch 0.
const OUR_SWITCH: SwitchSlot = SwitchSlot::Switch0;
const OTHER_SWITCH: SwitchSlot = SwitchSlot::Switch1;
const ASN: u32 = 65000;

/// A port of our switch without BGP peers or static routes.
fn port_config(port: &str) -> PortConfig {
    PortConfig {
        routes: Vec::new(),
        addresses: Vec::new(),
        switch: OUR_SWITCH,
        port: port.to_string(),
        uplink_port_speed: LinkSpeed::Speed100G,
        uplink_port_fec: None,
        bgp_peers: Vec::new(),
        autoneg: false,
        lldp: None,
        tx_eq: None,
        allow_ddm_traffic: false,
    }
}

/// A rack network config with a BGP config for `ASN` and without BFD peers.
fn rack_config(ports: Vec<PortConfig>) -> RackNetworkConfig {
    RackNetworkConfig {
        rack_subnet: "fd00::/48".parse().unwrap(),
        infra_ip_first: "10.0.0.1".parse().unwrap(),
        infra_ip_last: "10.0.0.100".parse().unwrap(),
        ports: UplinkPorts::new(ports).unwrap(),
        bgp: vec![bgp_config(ASN)],
        bfd: Vec::new(),
    }
}

fn bgp_config(asn: u32) -> BgpConfig {
    BgpConfig {
        asn,
        originate: Vec::new(),
        shaper: None,
        checker: None,
        max_paths: MaxPathConfig::default(),
    }
}

/// A BGP peer with `ASN` and no other setting set.
fn uplink_peer(port: &str, addr: RouterPeerType) -> BgpPeerConfig {
    BgpPeerConfig {
        asn: ASN,
        port: port.to_string(),
        addr,
        hold_time: None,
        idle_hold_time: None,
        delay_open: None,
        connect_retry: None,
        keepalive: None,
        remote_asn: None,
        min_ttl: None,
        md5_auth_key: None,
        multi_exit_discriminator: None,
        communities: Vec::new(),
        local_pref: None,
        enforce_first_as: false,
        allowed_import: ImportExportPolicy::NoFiltering,
        allowed_export: ImportExportPolicy::NoFiltering,
        vlan_id: None,
    }
}

fn numbered_peer(port: &str, address: &str) -> BgpPeerConfig {
    let ip = address.parse::<RouterPeerIpAddr>().unwrap();

    uplink_peer(port, NumberedRouter::new(ip, None).unwrap().into())
}

fn unnumbered_peer(port: &str) -> BgpPeerConfig {
    let router_lifetime = RouterLifetimeConfig::new(3600).unwrap();

    uplink_peer(port, UnnumberedRouter { router_lifetime }.into())
}

/// A static route without a priority.
fn route(destination: &str, nexthop: &str) -> RouteConfig {
    RouteConfig {
        destination: destination.parse().unwrap(),
        nexthop: nexthop.parse().unwrap(),
        vlan_id: None,
        rib_priority: None,
    }
}

/// A BFD peer of our switch without a local address.
fn bfd_peer(remote: &str) -> BfdPeerConfig {
    BfdPeerConfig {
        local: None,
        remote: remote.parse().unwrap(),
        detection_threshold: 3,
        required_rx: 100,
        mode: BfdMode::SingleHop,
        switch: OUR_SWITCH,
    }
}

/// The default router of a switch for a rack network config.
fn default_router(
    rack_network_config: RackNetworkConfig,
    our_switch_slot: ThisSledSwitchSlot,
    log: &Logger,
) -> RouterSpec {
    let config = SystemNetworkingConfig {
        rack_network_config,
        blueprint_external_networking_config: None,
    };
    let mut routers = desired_routers(&config, our_switch_slot, log);
    assert_eq!(routers.len(), 1);

    routers.remove(0)
}

fn numbered_peers(router: &RouterSpec) -> Vec<&MgdBgpPeerConfig> {
    router.bgp.iter().flat_map(|bgp| bgp.peers.values().flatten()).collect()
}

fn unnumbered_peers(router: &RouterSpec) -> Vec<&MgdUnnumberedBgpPeerConfig> {
    router
        .bgp
        .iter()
        .flat_map(|bgp| bgp.unnumbered_peers.values().flatten())
        .collect()
}

/// The request sent to a switch contains only that switch's settings.
#[test]
fn uplink_settings_are_derived_per_switch() {
    let logctx = dev::test_setup_log("uplink_settings_are_derived_per_switch");
    let our_port = PortConfig {
        bgp_peers: vec![
            numbered_peer("qsfp0", "192.0.2.1"),
            unnumbered_peer("qsfp0"),
        ],
        routes: vec![route("10.1.0.0/16", "192.0.2.254")],
        ..port_config("qsfp0")
    };
    let other_port = PortConfig {
        switch: OTHER_SWITCH,
        bgp_peers: vec![
            numbered_peer("qsfp1", "203.0.113.1"),
            unnumbered_peer("qsfp1"),
        ],
        routes: vec![route("10.2.0.0/16", "203.0.113.254")],
        ..port_config("qsfp1")
    };
    let our_bfd_peer = bfd_peer("192.0.2.7");
    let other_bfd_peer =
        BfdPeerConfig { switch: OTHER_SWITCH, ..bfd_peer("203.0.113.7") };
    let config = RackNetworkConfig {
        bfd: vec![our_bfd_peer, other_bfd_peer],
        ..rack_config(vec![our_port, other_port])
    };

    let router =
        default_router(config, ThisSledSwitchSlot::TEST_FAKE, &logctx.log);

    let numbered_addresses: Vec<String> = numbered_peers(&router)
        .iter()
        .map(|peer| peer.host.ip().to_string())
        .collect();
    assert_eq!(numbered_addresses, ["192.0.2.1"]);
    let unnumbered_interfaces: Vec<&str> = unnumbered_peers(&router)
        .iter()
        .map(|peer| peer.interface.as_str())
        .collect();
    assert_eq!(unnumbered_interfaces, ["tfportqsfp0_0"]);
    let static4_prefixes: Vec<String> =
        router.static4.iter().map(|route| route.prefix.to_string()).collect();
    assert_eq!(static4_prefixes, ["10.1.0.0/16"]);
    assert!(router.static6.is_empty());
    let bfd_addresses: Vec<String> =
        router.bfd_peers.iter().map(|peer| peer.peer.to_string()).collect();
    assert_eq!(bfd_addresses, ["192.0.2.7"]);

    logctx.cleanup_successful();
}

/// A setting the config leaves unset gets its default.
#[test]
fn unset_uplink_settings_get_defaults() {
    let logctx = dev::test_setup_log("unset_uplink_settings_get_defaults");
    let imported4: oxnet::Ipv4Net = "10.1.0.0/16".parse().unwrap();
    // A peer without timers and without an export list.
    let peer = BgpPeerConfig {
        // An import list without an IPv6 prefix.
        allowed_import: ImportExportPolicy::Allow(vec![imported4.into()]),
        ..numbered_peer("qsfp0", "192.0.2.1")
    };
    let port = PortConfig {
        bgp_peers: vec![peer],
        // A route without a priority.
        routes: vec![route("10.2.0.0/16", "192.0.2.254")],
        ..port_config("qsfp0")
    };
    let config = RackNetworkConfig {
        // BFD peers without a local address.
        bfd: vec![bfd_peer("192.0.2.7"), bfd_peer("2001:db8::7")],
        ..rack_config(vec![port])
    };

    let router =
        default_router(config, ThisSledSwitchSlot::TEST_FAKE, &logctx.log);

    // Timers get their default values.
    let parameters = &numbered_peers(&router)[0].parameters;
    assert_eq!(parameters.hold_time, BgpPeerConfig::DEFAULT_HOLD_TIME);
    assert_eq!(
        parameters.idle_hold_time,
        BgpPeerConfig::DEFAULT_IDLE_HOLD_TIME
    );
    assert_eq!(parameters.delay_open, BgpPeerConfig::DEFAULT_DELAY_OPEN);
    assert_eq!(parameters.connect_retry, BgpPeerConfig::DEFAULT_CONNECT_RETRY);
    assert_eq!(parameters.keepalive, BgpPeerConfig::DEFAULT_KEEPALIVE);

    let ipv4 = parameters.ipv4_unicast.as_ref().expect("has IPv4 unicast");
    let ipv6 = parameters.ipv6_unicast.as_ref().expect("has IPv6 unicast");
    assert_eq!(ipv4.export_policy, MgdImportExportPolicy4::NoFiltering);
    assert_eq!(ipv6.export_policy, MgdImportExportPolicy6::NoFiltering);
    assert_eq!(
        ipv4.import_policy,
        MgdImportExportPolicy4::Allow(BTreeSet::from([imported4]))
    );
    assert_eq!(
        ipv6.import_policy,
        MgdImportExportPolicy6::Allow(BTreeSet::new())
    );

    // Static routes get the default priority.
    let priorities: Vec<u8> =
        router.static4.iter().map(|route| route.rib_priority).collect();
    assert_eq!(priorities, [DEFAULT_RIB_PRIORITY_STATIC]);

    // BFD peers listen on the unspecified address of their address family.
    let listens: Vec<String> =
        router.bfd_peers.iter().map(|peer| peer.listen.to_string()).collect();
    assert_eq!(listens, ["0.0.0.0", "::"]);

    logctx.cleanup_successful();
}

/// We ignore certain invalid uplink settings so the whole router configuration
/// is not rejected:
/// - a static route with an IPv6 destination and an IPv4 nexthop
/// - a BGP peer whose ASN doesn't match the BGP configuration's
/// - a second unnumbered BGP peer on a port
/// - a numbered BGP peer with the address of an earlier peer
#[test]
fn invalid_uplink_settings_are_ignored() {
    let logctx = dev::test_setup_log("invalid_uplink_settings_are_ignored");

    // An IPv6 route with an IPv4 nexthop.
    let port = PortConfig {
        routes: vec![
            route("fd00:1::/64", "10.0.0.1"),
            // An IPv4 route through an IPv6 nexthop is valid.
            route("10.1.0.0/16", "fe80::1"),
        ],
        ..port_config("qsfp0")
    };
    let config = rack_config(vec![port]);
    let router =
        default_router(config, ThisSledSwitchSlot::TEST_FAKE, &logctx.log);
    assert!(router.static6.is_empty());
    assert_eq!(router.static4.len(), 1);

    let other_asn = 65001;
    // A peer with an ASN that has no valid config.
    let no_config_peer =
        BgpPeerConfig { asn: 65002, ..numbered_peer("qsfp0", "192.0.2.1") };
    let first_peer_with_config = numbered_peer("qsfp0", "192.0.2.2");
    let other_asn_peer =
        BgpPeerConfig { asn: other_asn, ..numbered_peer("qsfp0", "192.0.2.3") };
    let port = PortConfig {
        bgp_peers: vec![no_config_peer, first_peer_with_config, other_asn_peer],
        ..port_config("qsfp0")
    };
    let config = RackNetworkConfig {
        bgp: vec![bgp_config(ASN), bgp_config(other_asn)],
        ..rack_config(vec![port])
    };
    let router =
        default_router(config, ThisSledSwitchSlot::TEST_FAKE, &logctx.log);
    let peers = numbered_peers(&router);
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].host.ip().to_string(), "192.0.2.2");

    // A second unnumbered BGP peer on a port.
    let port = PortConfig {
        bgp_peers: vec![unnumbered_peer("qsfp0"), unnumbered_peer("qsfp0")],
        ..port_config("qsfp0")
    };
    let config = rack_config(vec![port]);
    let router =
        default_router(config, ThisSledSwitchSlot::TEST_FAKE, &logctx.log);
    assert_eq!(unnumbered_peers(&router).len(), 1);

    // A numbered BGP peer with the address of a peer on another port.
    let port0 = PortConfig {
        bgp_peers: vec![numbered_peer("qsfp0", "192.0.2.1")],
        ..port_config("qsfp0")
    };
    let port1 = PortConfig {
        bgp_peers: vec![numbered_peer("qsfp1", "192.0.2.1")],
        ..port_config("qsfp1")
    };
    let config = rack_config(vec![port0, port1]);
    let router =
        default_router(config, ThisSledSwitchSlot::TEST_FAKE, &logctx.log);
    assert_eq!(numbered_peers(&router).len(), 1);

    logctx.cleanup_successful();
}
