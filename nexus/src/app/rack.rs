// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Rack management

use crate::app::CONTROL_PLANE_STORAGE_BUFFER;
use crate::internal_api::params::RackInitializationRequest;
use dropshot::PaginationOrder::Descending;
use internal_dns_types::names::DNS_ZONE;
use ipnetwork::{IpNetwork, Ipv6Network};
use nexus_db_lookup::LookupPath;
use nexus_db_model::DnsGroup;
use nexus_db_model::INFRA_LOT;
use nexus_db_model::InitialDnsGroup;
use nexus_db_model::Rack;
use nexus_db_model::RackIdentity;
use nexus_db_model::Sled;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db;
use nexus_db_queries::db::datastore::DnsVersionUpdateBuilder;
use nexus_db_queries::db::datastore::RackInit;
use nexus_db_queries::db::datastore::SQL_BATCH_SIZE;
use nexus_db_queries::db::pagination::Paginator;
use nexus_types::deployment::CockroachDbClusterVersion;
use nexus_types::deployment::SledFilter;
use nexus_types::external_api::certificate;
use nexus_types::external_api::hardware;
use nexus_types::external_api::multirack::UnadoptedRack;
use nexus_types::external_api::networking;
use nexus_types::external_api::policy;
use nexus_types::external_api::silo;
use nexus_types::identity::Asset;
use nexus_types::inventory::SpType;
use nexus_types::silo::silo_dns_name;
use omicron_common::address::{
    Ipv6Subnet, RACK_PREFIX_LENGTH, UnderlaySubnets,
};
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::Error;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::external::InternalContext;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::Name;
use omicron_common::api::external::NameOrId;
use omicron_common::api::external::ResourceType;
use omicron_common::http_client::internal_http_client;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::RackUuid;
use oxnet::IpNet;
use sled_agent_types::early_networking::LldpAdminStatus;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::str::FromStr;
use uuid::Uuid;

impl super::Nexus {
    pub(crate) async fn racks_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<db::model::Rack> {
        self.db_datastore.rack_list(&opctx, pagparams).await
    }

    pub(crate) async fn rack_adopt(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
    ) -> LookupResult<db::model::Rack> {
        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;

        // Idempotency check: if the rack already exists in the `rack` table
        // then we've already adopted this rack and can return success
        // immediately.
        match self.rack_lookup(&opctx, &rack_id).await {
            Ok(rack) => return Ok(rack),
            Err(Error::ObjectNotFound { .. }) => {
                // If the rack hasn't been adopted, fine, proceed
            }
            Err(lookup_err) => {
                // Any other error is unexpected enough that we should bail
                return Err(lookup_err);
            }
        };

        let coll = self.inventory_load_rx().borrow().clone();
        let Some(Some(discovered_rack)) =
            coll.map(|c| c.discovered_racks.get(&rack_id).cloned())
        else {
            // We can't find the rack in the discovered racks in inventory,
            // either because the rack is not present in the collection or
            // because we have no collection at all. Either way, error out:
            return Err(Error::ObjectNotFound {
                type_name: ResourceType::Rack,
                lookup_type: LookupType::ById(rack_id.into_untyped_uuid()),
            });
        };

        // Now that we've found the unadopted rack in inventory, go ahead and
        // tell the new rack's multirack join service to complete the join:
        let ip = discovered_rack.join_service_ip;
        let port = discovered_rack.join_service_port;
        let url = format!("http://[{ip}]:{port}");
        let log = self.log.new(o!("SledAgent" => url.clone()));
        let join_service_client = sled_agent_client::Client::new_with_client(
            &url,
            internal_http_client(),
            log,
        );
        // This request to the join service is idempotent as long as sled-agent
        // hasn't rebooted, so if this call succeeds but we fail to get a
        // response back and the Nexus request is retried, we can still get a
        // success response back here and continue on:
        let bootstore_generation = match join_service_client
            .multirack_join_complete()
            .await
        {
            Ok(response) => response.into_inner().bootstore_generation,
            // The join service returns 409 Conflict if it has accepted a new
            // networking configuration but hasn't finished writing it to the
            // bootstore yet. This should resolve on its own, so tell the
            // client to retry later rather than passing the 409 through.
            Err(sled_agent_client::Error::ErrorResponse(response))
                if response.status() == http::StatusCode::CONFLICT =>
            {
                return Err(Error::unavail(
                    "Requested rack is busy processing a network config change",
                ));
            }
            Err(err) => return Err(err.into()),
        };
        let bootstore_generation = i64::try_from(bootstore_generation)
            .map_err(|_| {
                Error::internal_error(&format!(
                    "bootstore generation {bootstore_generation} from the \
                     join service is too large"
                ))
            })?;

        // If we didn't error out on the call to the join service, we can now go
        // ahead and write a new row to the rack table, along with the
        // final bootstore generation written by the join service!
        let rack_subnet = Some(IpNetwork::from(Ipv6Network::from(
            discovered_rack.rack_subnet,
        )));
        let adopted_rack = Rack {
            identity: RackIdentity::new(rack_id),
            initialized: true,
            rack_subnet,
        };
        self.db_datastore
            .rack_insert_adopted(&opctx, &adopted_rack, bootstore_generation)
            .await
    }

    pub(crate) async fn rack_lookup(
        &self,
        opctx: &OpContext,
        rack_id: &RackUuid,
    ) -> LookupResult<db::model::Rack> {
        let (.., db_rack) = LookupPath::new(opctx, &self.db_datastore)
            .rack_id(*rack_id)
            .fetch()
            .await?;
        Ok(db_rack)
    }

    /// Marks the rack as initialized with information supplied by RSS.
    ///
    /// This function is a no-op if the rack has already been initialized.
    pub(crate) async fn rack_initialize(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
        request: RackInitializationRequest,
        blueprint_execution_enabled: bool,
    ) -> Result<(), Error> {
        let log = &opctx.log;

        opctx.authorize(authz::Action::Modify, &authz::FLEET).await?;

        let physical_disks: Vec<_> = request
            .physical_disks
            .into_iter()
            .map(|disk| {
                db::model::PhysicalDisk::from_parts(
                    disk.id,
                    disk.vendor,
                    disk.serial,
                    disk.model,
                    disk.variant.into(),
                    disk.sled_id,
                )
            })
            .collect();

        let zpools: Vec<_> = request
            .zpools
            .into_iter()
            .map(|pool| {
                db::model::Zpool::new(
                    pool.id,
                    pool.sled_id,
                    pool.physical_disk_id,
                    CONTROL_PLANE_STORAGE_BUFFER.into(),
                )
            })
            .collect();

        let datasets: Vec<_> = request
            .crucible_datasets
            .into_iter()
            .map(|dataset| {
                db::model::CrucibleDataset::new(
                    dataset.dataset_id,
                    dataset.zpool_id,
                    dataset.address,
                )
            })
            .collect();

        let tls_certificates: Vec<_> = request
            .certs
            .into_iter()
            .enumerate()
            .map(|(i, c)| {
                // The indexes that appear in user-visible names for these
                // certificates start from one (e.g., certificate names
                // "default-1", "default-2", etc).
                let i = i + 1;
                certificate::CertificateCreate {
                    identity: IdentityMetadataCreateParams {
                        name: Name::try_from(format!("default-{i}")).unwrap(),
                        description: format!(
                            "x.509 certificate #{i} initialized at rack install"
                        ),
                    },
                    cert: c.cert,
                    key: c.key,
                    service: certificate::ServiceUsingCertificate::ExternalApi,
                }
            })
            .collect();

        let dns_zone = request
            .internal_dns_zone_config
            .zones
            .into_iter()
            .find(|z| z.zone_name == DNS_ZONE)
            .ok_or_else(|| {
                Error::invalid_request(
                    "expected initial DNS config to include control plane zone",
                )
            })?;

        // sled-agent, in service of RSS, has configured internal DNS. We record
        // its reported initial DNS config in this `InitialDnsGroup`. sled-agent
        // has not configured external DNS at all, so create a similar external
        // `InitialDnsGroup` and initialize it in accordance with the initial
        // system blueprint.

        let internal_dns = InitialDnsGroup::new(
            DnsGroup::Internal,
            &dns_zone.zone_name,
            &self.id.to_string(),
            "rack setup",
            dns_zone.records,
        );

        let external_dns = InitialDnsGroup::new(
            DnsGroup::External,
            request.external_dns_zone_name.as_str(),
            &self.id.to_string(),
            "rack setup",
            HashMap::new(),
        );

        let silo_name = &request.recovery_silo.silo_name;

        let mut dns_update = DnsVersionUpdateBuilder::new(
            DnsGroup::External,
            format!("create silo: {:?}", silo_name.as_str()),
            self.id.to_string(),
        );
        let silo_dns_name = silo_dns_name(silo_name);
        let recovery_silo_fq_dns_name =
            format!("{silo_dns_name}.{}", request.external_dns_zone_name);

        let external_dns_config =
            nexus_types::deployment::execution::blueprint_external_dns_config(
                &request.blueprint,
                vec![silo_name],
                request.external_dns_zone_name,
                request.blueprint.nexus_generation,
            );
        for (name, records) in external_dns_config.records.into_iter() {
            dns_update.add_name(name, records)?;
        }

        // We're providing an update to the initial `external_dns` group we
        // defined above; also bump RSS's blueprint's `external_dns_version` to
        // match this update.
        let mut blueprint = request.blueprint;
        blueprint.external_dns_version = blueprint.external_dns_version.next();

        // Fill in the CockroachDB metadata for the initial blueprint, and set
        // the `cluster.preserve_downgrade_option` setting ahead of blueprint
        // execution.
        let cockroachdb_settings = self
            .datastore()
            .cockroachdb_settings(opctx)
            .await
            .internal_context(
                "fetching cockroachdb settings for rack initialization",
            )?;
        blueprint.cockroachdb_setting_preserve_downgrade =
            if cockroachdb_settings.preserve_downgrade.is_empty() {
                // Set the option to the current policy in both the database and
                // the blueprint.
                self.datastore()
                    .cockroachdb_setting_set_string(
                        opctx,
                        cockroachdb_settings.state_fingerprint.clone(),
                        "cluster.preserve_downgrade_option",
                        CockroachDbClusterVersion::NEWLY_INITIALIZED
                            .to_string(),
                    )
                    .await
                    .internal_context(
                        "setting `cluster.preserve_downgrade_option` \
                        for rack initialization",
                    )?;
                CockroachDbClusterVersion::NEWLY_INITIALIZED
            } else {
                // `cluster.preserve_downgrade_option` is set, so fill in the
                // blueprint with the current value. This branch should never
                // be hit during normal rack initialization; it's here for
                // eventual test cases where `cluster.preserve_downgrade_option`
                // is set by a test harness prior to rack initialization.
                CockroachDbClusterVersion::from_str(
                    &cockroachdb_settings.preserve_downgrade,
                )
                .map_err(|_| {
                    Error::internal_error(&format!(
                        "database has `cluster.preserve_downgrade_option` \
                        set to invalid version {}",
                        cockroachdb_settings.preserve_downgrade
                    ))
                })?
            }
            .into();
        blueprint.cockroachdb_fingerprint =
            cockroachdb_settings.state_fingerprint;

        // Administrators of the Recovery Silo are automatically made
        // administrators of the Fleet.
        let mapped_fleet_roles = BTreeMap::from([(
            policy::SiloRole::Admin,
            BTreeSet::from([policy::FleetRole::Admin]),
        )]);

        let recovery_silo = silo::SiloCreate {
            identity: IdentityMetadataCreateParams {
                name: request.recovery_silo.silo_name,
                description: "built-in recovery Silo".to_string(),
            },
            // The recovery silo is initialized with no allocated capacity given
            // it's not intended to be used to deploy workloads. Operators can
            // add capacity after the fact if they want to use it for that
            // purpose.
            quotas: silo::SiloQuotasCreate::empty(),
            identity_mode: silo::SiloIdentityMode::LocalOnly,
            admin_group_name: None,
            tls_certificates,
            mapped_fleet_roles,
        };

        let rack_network_config = &request.rack_network_config;

        // The `rack` row is created with the rack ID we know when Nexus starts,
        // but we didn't know the rack subnet until now. Set it.
        let mut rack = self.rack_lookup(opctx, &self.rack_id).await?;
        rack.rack_subnet =
            Some(IpNet::from(rack_network_config.rack_subnet).into());
        self.datastore().update_rack_subnet(opctx, &rack).await?;

        // TODO
        // configure rack networking / boundary services here
        // Currently calling some of the apis directly, but should we be using
        // sagas going forward via self.sagas.saga_execute()? Note that
        // this may not be available within this scope.
        info!(log, "Recording Rack Network Configuration");
        let address_lot_name = Name::from_str(INFRA_LOT).map_err(|e| {
            Error::internal_error(&format!(
                "unable to use `initial-infra` as `Name`: {e}"
            ))
        })?;
        let identity = IdentityMetadataCreateParams {
            name: address_lot_name.clone(),
            description: "initial infrastructure ip address lot".to_string(),
        };

        let kind = networking::AddressLotKind::Infra;

        let first_address = rack_network_config.infra_ip_first;
        let last_address = rack_network_config.infra_ip_last;
        let ipv4_block =
            networking::AddressLotBlockCreate { first_address, last_address };

        let blocks = vec![ipv4_block];

        let address_lot_params =
            networking::AddressLotCreate { identity, kind, blocks };

        match self
            .db_datastore
            .address_lot_create(opctx, &address_lot_params)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => match e {
                Error::ObjectAlreadyExists { type_name: _, object_name: _ } => {
                    Ok(())
                }
                _ => Err(e),
            },
        }?;

        let mut bgp_configs = HashMap::new();

        for bgp_config in &rack_network_config.bgp {
            bgp_configs.insert(bgp_config.asn, bgp_config.clone());

            let bgp_config_name: Name =
                format!("as{}", bgp_config.asn).parse().unwrap();

            let announce_set_name: Name =
                format!("as{}-announce", bgp_config.asn).parse().unwrap();

            let address_lot_name: Name =
                format!("as{}-lot", bgp_config.asn).parse().unwrap();

            match self
                .db_datastore
                .address_lot_create(
                    &opctx,
                    &networking::AddressLotCreate {
                        identity: IdentityMetadataCreateParams {
                            name: address_lot_name,
                            description: format!(
                                "Address lot for announce set in as {}",
                                bgp_config.asn
                            ),
                        },
                        kind: networking::AddressLotKind::Infra,
                        blocks: bgp_config
                            .originate
                            .iter()
                            .map(|ipnet| (*ipnet).into())
                            .collect(),
                    },
                )
                .await
            {
                Ok(_) => Ok(()),
                Err(e) => match e {
                    Error::ObjectAlreadyExists { .. } => Ok(()),
                    _ => Err(Error::internal_error(&format!(
                        "unable to create address lot for BGP as {}: {e}",
                        bgp_config.asn
                    ))),
                },
            }?;

            match self
                .db_datastore
                .bgp_create_announce_set(
                    &opctx,
                    &networking::BgpAnnounceSetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: announce_set_name.clone(),
                            description: format!(
                                "Announce set for AS {}",
                                bgp_config.asn
                            ),
                        },
                        announcement: bgp_config
                            .originate
                            .iter()
                            .map(|ipnet| networking::BgpAnnouncementCreate {
                                address_lot_block: NameOrId::Name(
                                    format!("as{}", bgp_config.asn)
                                        .parse()
                                        .unwrap(),
                                ),
                                network: *ipnet,
                            })
                            .collect(),
                    },
                )
                .await
            {
                Ok(_) => Ok(()),
                Err(e) => match e {
                    Error::ObjectAlreadyExists { .. } => Ok(()),
                    _ => Err(Error::internal_error(&format!(
                        "unable to create bgp announce set for as {}: {e}",
                        bgp_config.asn
                    ))),
                },
            }?;

            let (.., authz_bgp_announce_set) = self
                .bgp_announce_set_lookup(
                    opctx,
                    announce_set_name.clone().into(),
                )?
                .lookup_for(authz::Action::Read)
                .await
                .map_err(|e| {
                    Error::internal_error(&format!(
                        "unable to lookup announce set for as {}: {e}",
                        bgp_config.asn
                    ))
                })?;

            match self
                .db_datastore
                .bgp_config_create(
                    &opctx,
                    db::model::BgpConfig::from_config_create(
                        &networking::BgpConfigCreate {
                            identity: IdentityMetadataCreateParams {
                                name: bgp_config_name,
                                description: format!(
                                    "BGP config for AS {}",
                                    bgp_config.asn
                                ),
                            },
                            asn: bgp_config.asn,
                            bgp_announce_set_id: announce_set_name.into(),
                            vrf: None,
                            shaper: bgp_config.shaper.clone(),
                            checker: bgp_config.checker.clone(),
                            max_paths: bgp_config.max_paths,
                        },
                        authz_bgp_announce_set.id(),
                    ),
                )
                .await
            {
                Ok(_) => Ok(()),
                Err(e) => match e {
                    Error::ObjectAlreadyExists { .. } => Ok(()),
                    _ => Err(Error::internal_error(&format!(
                        "unable to set bgp config for as {}: {e}",
                        bgp_config.asn
                    ))),
                },
            }?;
        }

        for (idx, uplink_config) in rack_network_config.ports.iter().enumerate()
        {
            let uplink_name = format!("default-uplink{idx}");
            let name = Name::from_str(&uplink_name).unwrap();

            let identity = IdentityMetadataCreateParams {
                name: name.clone(),
                description: "initial uplink configuration".to_string(),
            };

            let port_config = networking::SwitchPortConfigCreate {
                geometry: networking::SwitchPortGeometry::Qsfp28x1,
            };

            let mut port_settings_params =
                networking::SwitchPortSettingsCreate {
                    identity,
                    port_config,
                    groups: vec![],
                    links: vec![],
                    interfaces: vec![],
                    routes: vec![],
                    bgp_peers: vec![],
                    addresses: vec![],
                };

            let addresses: Vec<networking::Address> = uplink_config
                .addresses
                .iter()
                .map(|a| networking::Address {
                    address_lot: NameOrId::Name(address_lot_name.clone()),
                    // TODO-cleanup Extend stronger types out to the external
                    // API (omicron#9832).
                    address: a
                        .address
                        .ip_net_squashing_addrconf_to_unspecified(),
                    vlan_id: a.vlan_id,
                })
                .collect();

            let link_name =
                Name::from_str("phy0").expect("interface name should be valid");

            port_settings_params.addresses.push(networking::AddressConfig {
                link_name: link_name.clone(),
                addresses,
            });

            let routes: Vec<networking::Route> = uplink_config
                .routes
                .iter()
                .map(|r| networking::Route {
                    dst: r.destination,
                    gw: r.nexthop,
                    vid: r.vlan_id,
                    rib_priority: r.rib_priority,
                })
                .collect();

            port_settings_params.routes.push(networking::RouteConfig {
                link_name: link_name.clone(),
                routes,
            });

            let peers: Vec<networking::BgpPeer> = uplink_config
                .bgp_peers
                .iter()
                .map(|r| networking::BgpPeer {
                    bgp_config: NameOrId::Name(
                        format!("as{}", r.asn).parse().unwrap(),
                    ),
                    addr: r.addr,
                    hold_time: r.hold_time() as u32,
                    idle_hold_time: r.idle_hold_time() as u32,
                    delay_open: r.delay_open() as u32,
                    connect_retry: r.connect_retry() as u32,
                    keepalive: r.keepalive() as u32,
                    remote_asn: r.remote_asn,
                    min_ttl: r.min_ttl,
                    md5_auth_key: r.md5_auth_key.clone(),
                    multi_exit_discriminator: r.multi_exit_discriminator,
                    local_pref: r.local_pref,
                    enforce_first_as: r.enforce_first_as,
                    communities: r.communities.clone(),
                    allowed_import: r.allowed_import.clone(),
                    allowed_export: r.allowed_export.clone(),
                    vlan_id: r.vlan_id,
                })
                .collect();

            port_settings_params.bgp_peers.push(networking::BgpPeerConfig {
                link_name: link_name.clone(),
                peers,
            });

            let lldp = match &uplink_config.lldp {
                None => networking::LldpLinkConfigCreate {
                    enabled: false,
                    ..Default::default()
                },
                Some(l) => networking::LldpLinkConfigCreate {
                    enabled: l.status == LldpAdminStatus::Enabled,
                    link_name: l.port_id.clone(),
                    link_description: l.port_description.clone(),
                    chassis_id: l.chassis_id.clone(),
                    system_name: l.system_name.clone(),
                    system_description: l.system_description.clone(),
                    management_ip: match &l.management_addrs {
                        Some(a) if !a.is_empty() => Some(a[0]),
                        _ => None,
                    },
                },
            };

            let link = networking::LinkConfigCreate {
                link_name: link_name.clone(),
                //TODO https://github.com/oxidecomputer/omicron/issues/2274
                mtu: 1500,
                fec: uplink_config.uplink_port_fec,
                speed: uplink_config.uplink_port_speed,
                autoneg: uplink_config.autoneg,
                lldp,
                tx_eq: uplink_config.tx_eq,
            };

            port_settings_params.links.push(link);

            match self
                .db_datastore
                .switch_port_settings_create(
                    opctx,
                    &port_settings_params,
                    None,
                    uplink_config.allow_ddm_traffic,
                )
                .await
            {
                Ok(_) | Err(Error::ObjectAlreadyExists { .. }) => Ok(()),
                Err(e) => Err(e),
            }?;

            let port_settings_id = self
                .db_datastore
                .switch_port_settings_get_id(
                    opctx,
                    nexus_db_model::Name(name.clone()),
                )
                .await?;

            let switch_port_id = self
                .db_datastore
                .switch_port_get_id(
                    opctx,
                    rack_id,
                    uplink_config.switch,
                    Name::from_str(&uplink_config.port).unwrap().into(),
                )
                .await?;

            self.db_datastore
                .switch_port_set_settings_id(
                    opctx,
                    switch_port_id,
                    Some(port_settings_id),
                    db::datastore::UpdatePrecondition::Null,
                )
                .await?;
        } // TODO - https://github.com/oxidecomputer/omicron/issues/3277
        // record port speed

        self.db_datastore
            .rack_set_initialized(
                opctx,
                RackInit {
                    rack_subnet: IpNet::from(rack_network_config.rack_subnet)
                        .into(),
                    rack_id,
                    blueprint,
                    blueprint_execution_enabled,
                    physical_disks,
                    zpools,
                    datasets,
                    service_ip_pools: request.service_ip_pools,
                    internal_dns,
                    external_dns,
                    recovery_silo,
                    recovery_silo_fq_dns_name,
                    recovery_user_id: request.recovery_silo.user_name,
                    recovery_user_password_hash: request
                        .recovery_silo
                        .user_password_hash
                        .into(),
                    dns_update,
                    allowed_source_ips: request.allowed_source_ips,
                    initial_trust_quorum_configuration: request
                        .initial_trust_quorum_configuration,
                },
            )
            .await?;

        // Persist the fleet-wide jumbo-frames opt-in. The singleton row was
        // seeded by the schema migration; we update it here in case RSS shipped
        // a non-default value.
        if request.external_jumbo_frames_opt_in_enabled {
            self.db_datastore
                .system_networking_settings_update(opctx, true)
                .await?;
        }

        // Note: Service firewall rules are propagated on a best-effort basis
        // in Server::start() via attempt_ip_allowlist_plumbing(). OPTE's
        // default-deny policy ensures Nexus remains unreachable until the
        // rules are plumbed; the background task retries if the attempt fails.

        // We've potentially updated the list of DNS servers and the DNS
        // configuration for both internal and external DNS, plus the Silo
        // certificates and target blueprint.  Activate the relevant background
        // tasks.
        for task in &[
            &self.background_tasks.task_internal_dns_config,
            &self.background_tasks.task_internal_dns_servers,
            &self.background_tasks.task_external_dns_config,
            &self.background_tasks.task_external_dns_servers,
            &self.background_tasks.task_external_endpoints,
            &self.background_tasks.task_inventory_collection,
            &self.background_tasks.task_blueprint_loader,
        ] {
            self.background_tasks.activate(task);
        }

        Ok(())
    }

    /// Awaits the initialization of the rack.
    ///
    /// This will occur by either:
    /// 1. RSS invoking the internal API, handing off responsibility, or
    /// 2. Re-reading a value from the DB, if the rack has already been
    ///    initialized.
    ///
    /// See RFD 278 for additional context.
    pub(crate) async fn await_rack_initialization(&self, opctx: &OpContext) {
        loop {
            let result = self.rack_lookup(&opctx, &self.rack_id).await;
            match result {
                Ok(rack) => {
                    if rack.initialized {
                        match rack_subnet(rack.rack_subnet) {
                            Ok(subnet) => {
                                info!(self.log, "Rack initialized");
                                let subnet =
                                    Ipv6Subnet::<RACK_PREFIX_LENGTH>::from(
                                        subnet,
                                    );
                                // If the subnets were already set, the new
                                // value is identical, so the `Err` is benign.
                                let _ = self
                                    .underlay_subnets
                                    .set(UnderlaySubnets::new(subnet));
                                return;
                            }
                            Err(e) => {
                                error!(
                                    self.log,
                                    "Rack claims to be initialized, but rack subnet is invalid!: {}",
                                    e
                                );
                            }
                        }
                    }
                    info!(
                        self.log,
                        "Still waiting for rack initialization: {:?}", rack
                    );
                }
                Err(e) => {
                    warn!(self.log, "Cannot look up rack: {}", e);
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    /// Return the list of sleds that are inserted into an initialized rack
    /// but not yet initialized as part of a rack.
    pub(crate) async fn sled_list_uninitialized(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<hardware::UninitializedSled> {
        self.sled_list_uninitialized_batched(opctx, SQL_BATCH_SIZE).await
    }

    /// Internal implementation of [`Self::sled_list_uninitialized`], factored
    /// out to allow tests to pass in custom batch sizes to be used for the
    /// queries we make to the `sled` table.
    async fn sled_list_uninitialized_batched(
        &self,
        opctx: &OpContext,
        batch_size: NonZeroU32,
    ) -> ListResultVec<hardware::UninitializedSled> {
        debug!(self.log, "Getting latest collection");
        // Grab the SPs from the last collection
        let collection =
            self.db_datastore.inventory_get_latest_collection(opctx).await?;

        // There can't be any uninitialized sleds we know about
        // if there is no inventory.
        let Some(collection) = collection else {
            return Ok(vec![]);
        };

        let mut sled_baseboards = HashSet::new();
        let mut paginator = Paginator::new(batch_size, Descending);

        debug!(self.log, "Listing sleds");
        while let Some(p) = paginator.next() {
            let sleds = self
                .db_datastore
                .sled_list(opctx, &p.current_pagparams(), SledFilter::InService)
                .await?;

            paginator =
                p.found_batch(&sleds, &|s: &Sled| s.id().into_untyped_uuid());
            sled_baseboards.extend(sleds.into_iter().map(Sled::into_baseboard));
        }

        let mut uninitialized_sleds: Vec<hardware::UninitializedSled> =
            collection
                .sps
                .into_iter()
                .filter_map(|(k, v)| {
                    if v.sp_type == SpType::Sled {
                        Some(hardware::UninitializedSled {
                            baseboard: hardware::Baseboard {
                                serial: k.serial_number.clone(),
                                part: k.part_number.clone(),
                                revision: v.baseboard_revision,
                            },
                            rack_id: v.rack_id.into_untyped_uuid(),
                            cubby: v.sp_slot,
                        })
                    } else {
                        None
                    }
                })
                .collect();

        // Retain all sleds that exist but are not in the sled table
        uninitialized_sleds.retain(|s| !sled_baseboards.contains(&s.baseboard));
        Ok(uninitialized_sleds)
    }

    /// List racks that have been discovered via inventory but which have not
    /// yet been adopted into this regional cluster.
    ///
    /// Results are sorted by rack ID in ascending order, and `pagparams` is
    /// applied to that ordering.
    pub(crate) async fn rack_list_unadopted(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<UnadoptedRack> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        // Note that this API is sourced from the inventory system, so it may
        // take some time between when a new rack joins the underlay network and
        // when that rack appears in this API output, since we won't be able to
        // see it here until the inventory collection is refreshed. However, the
        // results returned by this API *are* filtered so that racks which have
        // joined the cluster do not appear in the response, hence the
        // "unadopted" naming scheme instead of the "discovered" naming scheme
        // used in the corresponding inventory data.

        // First grab the latest inventory collection:
        let coll = self.inventory_load_rx().borrow().clone();

        let Some(coll) = coll.filter(|c| !c.discovered_racks.is_empty()) else {
            // If we don't have any discovered racks in inventory (or haven't
            // collected inventory at all yet, in the None case), we don't need
            // to bother filtering out anything and can save a DB query and some
            // other work by just short circuiting out here.
            return Ok(Vec::new());
        };

        // Next, get all existing adopted rack IDs from the `rack` table so
        // that we know which racks we should filter out of the discovered
        // rack list due to them already having been adopted.
        //
        // We may want to properly paginate this query at some point instead
        // of just using [`DataPageParams::max_page()`], but that may be
        // overkill considering we're only grabbing IDs and there is an
        // upper bound of how many racks can be in a single regional
        // cluster.
        let adopted_rack_ids = self
            .datastore()
            .rack_id_list(opctx, &DataPageParams::max_page())
            .await?;

        // Finally, use the pagination parameters to determine the correct
        // subset of the unadopted racks to return:
        let last_seen =
            pagparams.marker.map(|uuid| RackUuid::from_untyped_uuid(*uuid));
        let limit = usize::try_from(u32::from(pagparams.limit))
            .expect("u32 should fit in usize on all supported platforms");

        Ok(coll
            .discovered_racks
            .iter()
            .filter(|rack| !adopted_rack_ids.contains(&rack.rack_id))
            .filter(|rack| Some(rack.rack_id) > last_seen)
            .take(limit)
            .cloned()
            .map(UnadoptedRack::from)
            .collect())
    }
}

pub fn rack_subnet(
    rack_subnet: Option<IpNetwork>,
) -> Result<Ipv6Network, Error> {
    match rack_subnet {
        Some(IpNetwork::V6(subnet)) => Ok(subnet),
        Some(IpNetwork::V4(_)) => {
            return Err(Error::InternalError {
                internal_message: "rack subnet not IPv6".into(),
            });
        }
        None => {
            return Err(Error::InternalError {
                internal_message: "rack subnet not set".into(),
            });
        }
    }
}

#[cfg(test)]
mod test {
    use std::iter::once;
    use std::net::SocketAddrV6;

    use crate::Nexus;

    use super::*;
    use nexus_db_model::SledBaseboard;
    use nexus_db_model::SledUpdate;
    use nexus_db_queries::db::pub_test_utils::helpers::SledSystemHardwareBuilder;
    use nexus_db_queries::db::pub_test_utils::helpers::sled_upsert_expect_written;
    use nexus_inventory::CollectionBuilder;
    use nexus_inventory::examples::representative;
    use nexus_inventory::examples::sp_state;
    use nexus_types::external_api::hardware::UninitializedSled;
    use omicron_generation_kinds::SledRegistrationGeneration;
    use omicron_uuid_kinds::SledUuid;

    /// Test helper for grabbing a sorted list of uninitialized sleds
    async fn uninitialized_sleds(
        nexus: &Nexus,
        opctx: &OpContext,
    ) -> Vec<UninitializedSled> {
        let mut sleds = nexus
            .sled_list_uninitialized(&opctx)
            .await
            .expect("failed to list uninitialized sleds");
        sleds.sort();
        sleds
    }

    /// Test helper for generating test sleds
    fn make_test_sled(
        serial: &str,
        part: &str,
        revision: u32,
        rack_id: RackUuid,
        cubby: u16,
    ) -> UninitializedSled {
        hardware::UninitializedSled {
            baseboard: hardware::Baseboard {
                serial: serial.to_string(),
                part: part.to_string(),
                revision,
            },
            rack_id: rack_id.into_untyped_uuid(),
            cubby,
        }
    }

    /// Test helper for adding an uninitialized test sled to the `sled` table so
    /// that it's considered initialized.
    async fn insert_sled(
        datastore: &db::DataStore,
        sled: &UninitializedSled,
        address: SocketAddrV6,
    ) {
        sled_upsert_expect_written(
            datastore,
            SledUpdate::new(
                SledUuid::new_v4(),
                address,
                8081,
                SledBaseboard {
                    serial_number: sled.baseboard.serial.clone(),
                    part_number: sled.baseboard.part.clone(),
                    revision: sled.baseboard.revision,
                },
                SledSystemHardwareBuilder::new().build(),
                RackUuid::from_untyped_uuid(sled.rack_id),
                SledRegistrationGeneration::new(),
            ),
        )
        .await;
    }

    // The `_impl` suffix is to distinguish this test from the integration test
    // named `test_sled_list_uninitialized`; that test does a full end-to-end
    // setup with API calls whereas this one calls into the internal Nexus
    // `sled_list_uninitialized` implementation function.
    //
    // At some point we may want to ditch this test in favor of the end-to-end
    // one, but this test makes it much easier right now to test with fake
    // inventory data for multirack purposes. To do a true multirack integration
    // test we'd probably want to extend the `nexus_test` macro to actually be
    // able to start multiple copies of some of the control plane components
    // under different rack IDs, but that's not something I want to do until the
    // underlying multirack functionality is more stable.
    #[tokio::test]
    async fn test_sled_list_uninitialized_impl() {
        let cptestctx = nexus_test_utils::ControlPlaneBuilder::new(
            "test_sled_list_uninitialized_impl",
        )
        .customize_nexus_config(&|config| {
            // Disable the inventory collection background task so that the
            // only collection in the database is the one we insert below.
            config.pkg.background_tasks.inventory.disable_collect = true;
        })
        .start::<crate::Server>()
        .await;
        let nexus = &cptestctx.server.server_context().nexus;
        let datastore = nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );

        // Sanity check that we get nothing back when there's no inventory:
        assert_eq!(uninitialized_sleds(&nexus, &opctx).await, vec![]);

        // Not sure whether we should be leaning on test Nexus always using the
        // same rack ID as the inventory examples, but if this turns out to be a
        // bad assumption then this assert will make it easy to see that:
        let our_rack_id = nexus.rack_id();
        assert_eq!(our_rack_id, nexus_inventory::examples::RACK_UUID);

        // Add some additional sleds to the example inventory so that we can
        // test that other rack IDs besides our own are passed through correctly
        let other_rack_id1 = RackUuid::new_v4();
        let other_rack_id2 = RackUuid::new_v4();
        let mut builder = representative().builder;
        for (rack_id, slot, unique) in [
            (other_rack_id1, 3, "a"),
            (other_rack_id1, 12, "b"),
            (other_rack_id2, 3, "c"),
        ] {
            builder
                .found_sp_state(
                    "test",
                    rack_id,
                    SpType::Sled,
                    slot,
                    sp_state(unique),
                )
                .expect("adding test SP should succeed");
        }
        datastore
            .inventory_insert_collection(&opctx, &builder.build())
            .await
            .expect("updating test inventory should succeed");

        let mut expected = vec![
            make_test_sled("s1", "model1", 0, our_rack_id, 3),
            make_test_sled("s1", "model2", 1, our_rack_id, 4),
            make_test_sled("s2", "model1", 1, our_rack_id, 5),
            make_test_sled("seriala", "modela", 0, other_rack_id1, 3),
            make_test_sled("serialb", "modelb", 0, other_rack_id1, 12),
            make_test_sled("serialc", "modelc", 0, other_rack_id2, 3),
        ];
        expected.sort();
        assert_eq!(uninitialized_sleds(&nexus, &opctx).await, expected);

        // Once a sled is in the `sled` table, it's no longer uninitialized.
        let added = make_test_sled("seriala", "modela", 0, other_rack_id1, 3);
        insert_sled(
            datastore,
            &added,
            "[fd00:1122:3344:0100::1]:8080".parse().unwrap(),
        )
        .await;
        expected.retain(|s| *s != added);
        assert_eq!(uninitialized_sleds(&nexus, &opctx).await, expected);

        cptestctx.teardown().await;
    }

    // Similar to the `test_sled_list_uninitialized_impl` test, but more focused
    // on specifically testing the internal pagination code by testing different
    // page sizes on the same data set.
    #[tokio::test]
    async fn test_sled_list_uninitialized_batch_sizes() {
        let cptestctx = nexus_test_utils::ControlPlaneBuilder::new(
            "test_sled_list_uninitialized_batch_sizes",
        )
        .customize_nexus_config(&|config| {
            // Don't race with automatic inventory collection
            config.pkg.background_tasks.inventory.disable_collect = true;
        })
        .start::<crate::Server>()
        .await;
        let nexus = &cptestctx.server.server_context().nexus;
        let datastore = nexus.datastore();
        let opctx = OpContext::for_tests(
            cptestctx.logctx.log.clone(),
            datastore.clone(),
        );

        // Set up our initial inventory
        let rack_id = RackUuid::new_v4();
        let mut builder = CollectionBuilder::new("test");
        let mut sleds: Vec<_> = (0..10)
            .map(|cubby| {
                let unique = cubby.to_string();
                make_test_sled(
                    &format!("serial{unique}"),
                    &format!("model{unique}"),
                    0,
                    rack_id,
                    cubby,
                )
            })
            .collect();

        for cubby in sleds.iter().map(|s| s.cubby) {
            builder
                .found_sp_state(
                    "test",
                    rack_id,
                    SpType::Sled,
                    cubby,
                    sp_state(&cubby.to_string()),
                )
                .expect("adding test SP should succeed");
        }

        datastore
            .inventory_insert_collection(&opctx, &builder.build())
            .await
            .expect("updating test inventory should succeed");

        // Insert `sled` records so that most sleds are seen as initialized,
        // but leave a few uninitialized:
        let mut expected_uninit = sleds.split_off(7);
        expected_uninit.sort();
        for (i, sled) in sleds.iter().enumerate() {
            let address =
                format!("[fd00:1122:3344:{:x}::1]:8080", 0x100 + i).parse();
            insert_sled(datastore, sled, address.unwrap()).await;
        }

        // Test every batch size from 1 through 12, plus the size used in prod:
        for batch_size in (1..=12)
            .map(NonZeroU32::new)
            .map(Option::unwrap)
            .chain(once(SQL_BATCH_SIZE))
        {
            let mut found = nexus
                .sled_list_uninitialized_batched(&opctx, batch_size)
                .await
                .expect("listing uninitialized sleds should succeed");
            found.sort();
            assert_eq!(
                found, expected_uninit,
                "wrong uninitialized sleds with batch size {batch_size}"
            );
        }

        cptestctx.teardown().await;
    }
}
