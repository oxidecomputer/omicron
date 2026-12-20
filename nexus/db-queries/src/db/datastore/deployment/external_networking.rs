// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Manages allocation and deallocation of external networking resources
//! required for blueprint realization

use crate::context::OpContext;
use crate::db::DataStore;
use crate::db::datastore::SoftDeleteResult;
use crate::db::fixed_data::vpc_subnet::DNS_VPC_SUBNET;
use crate::db::fixed_data::vpc_subnet::NEXUS_VPC_SUBNET;
use crate::db::fixed_data::vpc_subnet::NTP_VPC_SUBNET;
use nexus_db_errors::TransactionError;
use nexus_db_lookup::DbConnection;
use nexus_db_model::IncompleteNetworkInterface;
use nexus_db_model::IpPool;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::BlueprintExpungedZoneAccessReason;
use nexus_types::deployment::BlueprintZoneConfig;
use nexus_types::deployment::BlueprintZoneType;
use nexus_types::deployment::OmicronZoneExternalIp;
use nexus_types::deployment::OperatorNexusConfig;
use nexus_types::deployment::UpstreamNtpConfig;
use nexus_types::external_api::instance::PrivateIpStackCreate;
use omicron_common::api::external::Error;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::internal::shared::PrivateIpConfig;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use sled_agent_types::inventory::NetworkInterface;
use sled_agent_types::inventory::NetworkInterfaceKind;
use sled_agent_types::inventory::ZoneKind;
use slog::Logger;
use slog::debug;
use slog::error;
use slog::info;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeSet;
use std::net::IpAddr;

/// External networking configuration for Oxide-managed services, extracted from
/// the a blueprint at `PlanningInput` construction time.
///
/// These values are fleet-scoped today and lifted from the parent blueprint
/// because we don't yet have operator-updatable storage for them. Tracked by
///
/// - <https://github.com/oxidecomputer/omicron/issues/8255> (external DNS
///   configurability)
/// - <https://github.com/oxidecomputer/omicron/issues/10574> (per-service IP
///   pool assignment)
/// - <https://github.com/oxidecomputer/omicron/issues/3732> (upstream NTP /
///   DNS server lists).
#[derive(Debug, Clone, Default)]
pub struct ExternalServiceNetworkingConfig {
    /// External IPs that external DNS zones listen on.
    pub external_dns_external_ips: BTreeSet<IpAddr>,
    /// Upstream NTP servers used by boundary NTP zones.
    pub upstream_ntp_servers: Vec<String>,
    /// Resolver search-suffix for boundary NTP zones.
    //
    // NOTE: This is always None today. See
    // https://github.com/oxidecomputer/omicron/issues/10588.
    pub upstream_ntp_domain: Option<String>,
    /// Upstream DNS servers used by boundary NTP zones to resolve upstream
    /// NTP server names, and provided to Nexus as its external DNS servers.
    pub upstream_dns_servers: Vec<IpAddr>,
    /// Whether Nexus serves its external API over TLS.
    pub nexus_external_tls: bool,
}

impl DataStore {
    /// Extract the external networking configuration for services from a
    /// blueprint.
    ///
    /// This is a transitional facility: today the only persisted home for
    /// these values is the current target blueprint (we copy them forward
    /// from RSS into every blueprint). The values here are read out by
    /// `PlanningInputFromDb` so the planner doesn't have to reach back into
    /// the parent blueprint via `Blueprint::upstream_ntp_config()` /
    /// `operator_nexus_config()` on every planning run.
    ///
    /// This method should be deleted once operators can update these
    /// settings directly via the API; see the issues referenced on
    /// [`ExternalServiceNetworkingConfig`].
    pub fn blueprint_external_service_networking_config(
        blueprint: &Blueprint,
    ) -> Result<ExternalServiceNetworkingConfig, Error> {
        let (upstream_ntp_servers, upstream_ntp_domain, upstream_dns_servers) =
            match Self::blueprint_upstream_ntp_config(&blueprint) {
                Some(cfg) => (
                    cfg.ntp_servers.to_vec(),
                    cfg.domain.map(String::from),
                    cfg.dns_servers.to_vec(),
                ),
                None => {
                    return Err(Error::internal_error(
                        "Rack setup appears not to have provided an upstream \
                    NTP configuration, which should be impossible",
                    ));
                }
            };

        let nexus_external_tls =
            Self::blueprint_operator_nexus_config(&blueprint)
                .map(|cfg| cfg.external_tls)
                .unwrap_or(false);

        Ok(ExternalServiceNetworkingConfig {
            external_dns_external_ips: blueprint
                .all_external_dns_external_ips(),
            upstream_ntp_servers,
            upstream_ntp_domain,
            upstream_dns_servers,
            nexus_external_tls,
        })
    }

    /// Extract the operator-specified configuration of Nexus from the provided
    /// blueprint.
    ///
    /// This information should be operator-configurable, but currently is not:
    /// we carry it forward from rack setup time onward from blueprint to
    /// blueprint. Fixing this is
    /// <https://github.com/oxidecomputer/omicron/issues/3732> for the upstream
    /// DNS servers. There's no issue specifically to track modifying whether
    /// Nexus serves the API over TLS.
    ///
    /// Returns `None` if this blueprint contains no Nexus zones from which we
    /// can infer the configuration. (This should only be the case for test
    /// blueprints - real systems always deploy at least one Nexus zone).
    ///
    /// NOTE: This method is public only for tests outside this crate.
    pub fn blueprint_operator_nexus_config(
        blueprint: &Blueprint,
    ) -> Option<OperatorNexusConfig<'_>> {
        // The Nexus config can't be changed, so it's fine to use
        // `find()` here and include searching both in-service and expunged
        // zones. (Real racks will always have at least one in-service Nexus
        // zone - the one calling this code - but some tests create blueprints
        // without any.)
        blueprint
            .all_in_service_and_expunged_zones(
                BlueprintExpungedZoneAccessReason::NexusExternalConfig,
            )
            .find_map(|(_sled_id, zone)| match &zone.zone_type {
                BlueprintZoneType::Nexus(nexus_config) => {
                    Some(OperatorNexusConfig {
                        external_tls: nexus_config.external_tls,
                        external_dns_servers: nexus_config
                            .external_dns_servers
                            .as_slice(),
                    })
                }
                _ => None,
            })
    }

    /// Extract the configuration of upstream NTP settings (needed to configure
    /// boundary NTP zones) from the provided blueprint.
    ///
    /// This information should be operator-configurable, but currently is not:
    /// we carry it forward from rack setup time onward from blueprint to
    /// blueprint. Fixing this is
    /// <https://github.com/oxidecomputer/omicron/issues/3732>.
    ///
    /// Returns `None` if this blueprint contains no boundary NTP zones from
    /// which we can infer the upstream configuration. (This should only be the
    /// case for test blueprints - real systems always deploy at least one
    /// boundary NTP zone).
    fn blueprint_upstream_ntp_config(
        blueprint: &Blueprint,
    ) -> Option<UpstreamNtpConfig<'_>> {
        // The upstream NTP config can't be changed, so it's fine to use
        // `find()` here and include searching both in-service and expunged
        // zones. (Real racks will always have at least one in-service boundary
        // NTP zone, but some test or test systems may have 0 if they have only
        // a single sled and that sled's boundary NTP zone is being upgraded.)
        blueprint
            .all_in_service_and_expunged_zones(
                BlueprintExpungedZoneAccessReason::BoundaryNtpUpstreamConfig,
            )
            .find_map(|(_sled_id, zone)| match &zone.zone_type {
                BlueprintZoneType::BoundaryNtp(ntp_config) => {
                    Some(UpstreamNtpConfig {
                        ntp_servers: ntp_config.ntp_servers.as_slice(),
                        dns_servers: ntp_config.dns_servers.as_slice(),
                        domain: ntp_config.domain.as_deref(),
                    })
                }
                _ => None,
            })
    }

    pub(super) async fn ensure_zone_external_networking_allocated_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        opctx: &OpContext,
        zones_to_allocate: impl Iterator<Item = &BlueprintZoneConfig>,
    ) -> Result<(), TransactionError<Error>> {
        for z in zones_to_allocate {
            let Some(networking) = z.zone_type.external_networking() else {
                continue;
            };

            let kind = z.zone_type.kind();
            let log = opctx.log.new(slog::o!(
                "action" => "allocate-external-networking",
                "zone_kind" => kind.report_str(),
                "zone_id" => z.id.to_string(),
                "nic" => format!("{:?}", networking.nic()),
            ));

            // Ensure each external IP of the zone.
            for external_ip in networking.external_ips() {
                // Look up the system-service pool containing this address, if
                // any.
                let (_authz_pool, db_pool) = self
                    .ip_pool_fetch_containing_address_for_services_on_connection(
                        opctx,
                        conn,
                        external_ip.ip(),
                    )
                    .await
                    .map_err(|e| {
                        Self::map_external_ip_not_found_for_zone_error(
                            e,
                            external_ip.ip(),
                        )
                    })?;

                // Actually ensure the IP address.
                self.ensure_external_service_ip(
                    conn,
                    &db_pool,
                    kind,
                    z.id,
                    external_ip,
                    &log,
                )
                .await?;
            }
            self.ensure_service_nic(conn, kind, z.id, networking.nic(), &log)
                .await?;
        }

        Ok(())
    }

    pub(super) async fn ensure_zone_external_networking_deallocated_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        log: &Logger,
        zones_to_deallocate: impl Iterator<Item = &BlueprintZoneConfig>,
    ) -> Result<(), TransactionError<Error>> {
        for z in zones_to_deallocate {
            let Some(networking) = z.zone_type.external_networking() else {
                continue;
            };

            let kind = z.zone_type.kind();
            let log = log.new(slog::o!(
                "action" => "deallocate-external-networking",
                "zone_kind" => kind.report_str(),
                "zone_id" => z.id.to_string(),
                "nic" => format!("{:?}", networking.nic()),
            ));

            for external_ip in networking.external_ips() {
                let deleted_ip = self
                    .deallocate_external_ip_on_connection(
                        conn,
                        external_ip.id().into_untyped_uuid(),
                    )
                    .await?;
                match deleted_ip {
                    SoftDeleteResult::SoftDeleteApplied => {
                        info!(
                            log,
                            "successfully deleted Omicron zone external IP";
                            "ip" => ?external_ip,
                        );
                    }
                    SoftDeleteResult::AlreadySoftDeleted => {
                        debug!(
                            log,
                            "Omicron zone external IP already deleted";
                            "ip" => ?external_ip,
                        );
                    }
                    SoftDeleteResult::NotFound => {
                        debug!(
                            log,
                            "Skipped soft-deletion of Omicron zone external \
                             IP (external IP does not exist)";
                            "ip" => ?external_ip,
                        );
                    }
                }
            }

            let deleted_nic = self
                .service_delete_network_interface_on_connection(
                    conn,
                    z.id.into_untyped_uuid(),
                    networking.nic().id,
                )
                .await
                .map_err(|txn_err| txn_err.map(|err| err.into_external()))?;
            match deleted_nic {
                SoftDeleteResult::SoftDeleteApplied => {
                    info!(log, "successfully deleted Omicron zone vNIC");
                }
                SoftDeleteResult::AlreadySoftDeleted => {
                    debug!(log, "Omicron zone vNIC already deleted");
                }
                SoftDeleteResult::NotFound => {
                    // Attempting to delete a nonexistent interface should
                    // succeed. This is unusual but not illegal. For example, we
                    // could have a target blueprint that adds a service zone
                    // with a NIC followed by a child target blueprint that
                    // expunges that zone. If we never executed the first
                    // blueprint, executing the second will attempt to delete a
                    // NIC that was never created, and that should be fine.
                    // (This happened in the field: omicron#10025.)
                    debug!(
                        log,
                        "Skipped soft-deletion of Omicron zone vNIC \
                         (vNIC does not exist)"
                    );
                }
            }
        }

        Ok(())
    }

    // Helper function to determine whether a given external IP address is
    // already allocated to a specific service zone.
    async fn is_external_ip_already_allocated(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        zone_id: OmicronZoneUuid,
        external_ip: OmicronZoneExternalIp,
        log: &Logger,
    ) -> Result<bool, TransactionError<Error>> {
        // localhost is used by many components in the test suite.  We can't use
        // the normal path because normally a given external IP must only be
        // used once.  Just treat localhost in the test suite as though it's
        // already allocated.  We do the same in is_nic_already_allocated().
        if cfg!(any(test, feature = "testing"))
            && external_ip.ip().is_loopback()
        {
            return Ok(true);
        }

        let allocated_ips = self
            .external_ip_list_service_on_connection(
                conn,
                zone_id.into_untyped_uuid(),
            )
            .await?;

        // There can be any number of IPs for a given zone. We'll search all
        // currently-allocated IPs to find a match for the candidate
        // `external_ip`. Note that it's not an error for there to be zero EIPs
        // or other EIPs that do _not_ match the candidate.
        for allocated_ip in allocated_ips.iter() {
            // We expect this to always succeed; a failure here means we've
            // stored an Omicron zone IP in the database that can't be converted
            // back to an Omicron zone IP!
            let existing_ip =
                match OmicronZoneExternalIp::try_from(allocated_ip) {
                    Ok(existing_ip) => existing_ip,
                    Err(err) => {
                        error!(log, "invalid IP in database for zone"; &err);
                        return Err(Error::invalid_request(format!(
                            "zone {zone_id} has invalid IP database record: {}",
                            InlineErrorChain::new(&err)
                        ))
                        .into());
                    }
                };

            // If the ID doesn't match, we assume it's a separate record
            // entirely. We'll let the database constraints catch things like
            // duplicate IPs.
            if existing_ip.id() != external_ip.id() {
                continue;
            }

            // Now if the rest of the record _also_ matches, then we're
            // really reallocating the same thing and we can return safely.
            if existing_ip == external_ip {
                info!(log, "found already-allocated external IP");
                return Ok(true);
            } else {
                return Err(Error::invalid_request(format!(
                    "zone {zone_id} has a different IP \
                    allocated: {existing_ip:?}"
                ))
                .into());
            }
        }

        // Getting here means that there are either zero IPs for the zone, or
        // that the candidate isn't already allocated for it. Both are fine.
        info!(log, "external IP allocation required for zone");
        return Ok(false);
    }

    // Helper function to determine whether a given NIC is already allocated to
    // a specific service zone.
    async fn is_nic_already_allocated(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        zone_id: OmicronZoneUuid,
        nic: &NetworkInterface,
        log: &Logger,
    ) -> Result<bool, TransactionError<Error>> {
        // See the comment in is_external_ip_already_allocated().
        if cfg!(any(test, feature = "testing")) {
            match (
                nic.ip_config.ipv4_addr().map(|ip| ip.is_loopback()),
                nic.ip_config.ipv6_addr().map(|ip| ip.is_loopback()),
            ) {
                (None, Some(true))
                | (Some(true), None)
                | (Some(true), Some(true)) => {
                    // If we have no addresses other than loopbacks, consider
                    // this already allocated and bail out for testing.
                    return Ok(true);
                }
                (_, _) => {} // fallthrough to real impl.
            }
        }

        let allocated_nics = self
            .service_list_network_interfaces_on_connection(
                conn,
                zone_id.into_untyped_uuid(),
            )
            .await?;

        if !allocated_nics.is_empty() {
            // All the service zones that want NICs only expect to have a single
            // one. Bail out here if this zone already has one or more allocated
            // NICs but not the one we think it needs.
            //
            // This doesn't check the allocated NIC's subnet against our NICs,
            // because that would require an extra DB lookup. We'll assume if
            // these main properties are correct, the subnet is too.
            for allocated_nic in &allocated_nics {
                if allocated_nic.ipv4.map(Into::into).as_ref()
                    == nic.ip_config.ipv4_addr()
                    && allocated_nic.ipv6.map(Into::into).as_ref()
                        == nic.ip_config.ipv6_addr()
                    && *allocated_nic.mac == nic.mac
                    && *allocated_nic.slot == nic.slot
                    && allocated_nic.primary == nic.primary
                {
                    info!(log, "found already-allocated NIC");
                    return Ok(true);
                }
            }

            warn!(
                log, "zone has unexpected NICs allocated";
                "allocated_nics" => ?allocated_nics,
            );

            return Err(Error::invalid_request(format!(
                "zone {zone_id} already has {} non-matching NIC(s) allocated",
                allocated_nics.len()
            ))
            .into());
        }

        info!(log, "NIC allocation required for zone");

        Ok(false)
    }

    async fn ensure_external_service_ip(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        pool: &IpPool,
        zone_kind: ZoneKind,
        zone_id: OmicronZoneUuid,
        external_ip: OmicronZoneExternalIp,
        log: &Logger,
    ) -> Result<(), TransactionError<Error>> {
        // Only attempt to allocate `external_ip` if it isn't already assigned
        // to this zone.
        //
        // Checking for the existing of the external IP and then creating it
        // if not found inserts a classic TOCTOU race: what if another Nexus
        // is running concurrently, we both check and see that the IP is not
        // allocated, then both attempt to create it? We believe this is
        // okay: the loser of the race (i.e., the one whose create tries to
        // commit second) will fail to allocate the IP, which will bubble
        // out and prevent realization of the current blueprint. That's
        // exactly what we want if two Nexuses try to realize the same
        // blueprint at the same time.
        if self
            .is_external_ip_already_allocated(conn, zone_id, external_ip, log)
            .await?
        {
            return Ok(());
        }
        let eip = external_ip.ip();
        self.external_ip_allocate_omicron_zone_on_connection(
            conn,
            pool,
            zone_id,
            zone_kind,
            external_ip,
        )
        .await?;

        info!(log, "successfully allocated external IP"; "ip" => %eip);

        Ok(())
    }

    // All service zones with external connectivity get service vNICs.
    async fn ensure_service_nic(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        zone_kind: ZoneKind,
        service_id: OmicronZoneUuid,
        nic: &NetworkInterface,
        log: &Logger,
    ) -> Result<(), TransactionError<Error>> {
        // We don't pass `nic.kind` into the database below, but instead
        // explicitly call `service_create_network_interface`. Ensure this is
        // indeed a service NIC.
        match &nic.kind {
            NetworkInterfaceKind::Instance { .. } => {
                return Err(Error::invalid_request(
                    "invalid NIC kind (expected service, got instance)",
                )
                .into());
            }
            NetworkInterfaceKind::Probe { .. } => {
                return Err(Error::invalid_request(
                    "invalid NIC kind (expected service, got probe)",
                )
                .into());
            }
            NetworkInterfaceKind::Service { .. } => (),
        }

        let nic_subnet = match zone_kind {
            ZoneKind::BoundaryNtp => &*NTP_VPC_SUBNET,
            ZoneKind::ExternalDns => &*DNS_VPC_SUBNET,
            ZoneKind::Nexus => &*NEXUS_VPC_SUBNET,
            ZoneKind::Clickhouse
            | ZoneKind::ClickhouseKeeper
            | ZoneKind::ClickhouseServer
            | ZoneKind::CockroachDb
            | ZoneKind::Crucible
            | ZoneKind::CruciblePantry
            | ZoneKind::InternalDns
            | ZoneKind::InternalNtp
            | ZoneKind::Oximeter => {
                return Err(Error::invalid_request(format!(
                    "no VPC subnet available for {} zone",
                    zone_kind.report_str()
                ))
                .into());
            }
        };

        // Only attempt to allocate `nic` if it isn't already assigned to this
        // zone.
        //
        // This is subject to the same kind of TOCTOU race as described for IP
        // allocation in `ensure_external_service_ip`, and we believe it's okay
        // for the same reasons as described there.
        if self.is_nic_already_allocated(conn, service_id, nic, log).await? {
            return Ok(());
        }

        let ip_config = match &nic.ip_config {
            PrivateIpConfig::V4(ipv4) => {
                PrivateIpStackCreate::from_ipv4(*ipv4.ip())
            }
            PrivateIpConfig::V6(ipv6) => {
                PrivateIpStackCreate::from_ipv6(*ipv6.ip())
            }
            PrivateIpConfig::DualStack { v4, v6 } => {
                PrivateIpStackCreate::new_dual_stack(*v4.ip(), *v6.ip())
            }
        };
        let nic_arg = IncompleteNetworkInterface::new_service(
            nic.id,
            service_id.into_untyped_uuid(),
            nic_subnet.clone(),
            IdentityMetadataCreateParams {
                name: nic.name.clone(),
                description: format!("{} service vNIC", zone_kind.report_str()),
            },
            ip_config,
            nic.mac,
            nic.slot,
        )?;
        let created_nic = self
            .create_network_interface_raw_conn(conn, nic_arg)
            .await
            .map_err(|txn_err| txn_err.map(|err| err.into_external()))?;

        // We don't pass all the properties of `nic` into the create request
        // above. Double-check that the properties the DB assigned match
        // what we expect.
        //
        // We do not check `nic.vni`, because it's not stored in the
        // database. (All services are given the constant vni
        // `Vni::SERVICES_VNI`.)
        if created_nic.primary != nic.primary || *created_nic.slot != nic.slot {
            warn!(
                log, "unexpected property on allocated NIC";
                "allocated_primary" => created_nic.primary,
                "allocated_slot" => *created_nic.slot,
            );

            // Now what? We've allocated a NIC in the database but it's
            // incorrect. Should we try to delete it? That would be best
            // effort (we could fail to delete, or we could crash between
            // creation and deletion).
            //
            // We only expect services to have one NIC, so the only way it
            // should be possible to get a different primary/slot value is
            // if somehow this same service got a _different_ NIC allocated
            // to it in the TOCTOU race window above. That should be
            // impossible with the way we generate blueprints, so we'll just
            // return a scary error here and expect to never see it.
            return Err(Error::invalid_request(format!(
                "database cleanup required: unexpected NIC ({created_nic:?}) \
                 allocated for {} {service_id}",
                zone_kind.report_str(),
            ))
            .into());
        }

        info!(log, "successfully allocated service vNIC");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::datastore::UnicastRange;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::create_service_ip_pool;
    use crate::db::queries::ALLOW_FULL_TABLE_SCAN_SQL;
    use anyhow::Context as _;
    use async_bb8_diesel::AsyncSimpleConnection;
    use chrono::DateTime;
    use chrono::Utc;
    use nexus_config::NUM_INITIAL_RESERVED_IP_ADDRESSES;
    use nexus_db_model::SqlU16;
    use nexus_reconfigurator_planning::blueprint_builder::BlueprintBuilder;
    use nexus_reconfigurator_planning::blueprint_editor::ExternalNetworkingAllocator;
    use nexus_reconfigurator_planning::example::ExampleSystemBuilder;
    use nexus_reconfigurator_planning::planner::PlannerRng;
    use nexus_types::deployment::BlueprintSource;
    use nexus_types::deployment::BlueprintTarget;
    use nexus_types::deployment::BlueprintZoneConfig;
    use nexus_types::deployment::BlueprintZoneDisposition;
    use nexus_types::deployment::BlueprintZoneImageSource;
    use nexus_types::deployment::BlueprintZoneType;
    use nexus_types::deployment::OmicronZoneExternalFloatingAddr;
    use nexus_types::deployment::OmicronZoneExternalFloatingAddrs;
    use nexus_types::deployment::OmicronZoneExternalFloatingIp;
    use nexus_types::deployment::OmicronZoneExternalFloatingIps;
    use nexus_types::deployment::OmicronZoneExternalSnat;
    use nexus_types::deployment::OmicronZoneExternalSnatIp;
    use nexus_types::deployment::ReflectsCollection;
    use nexus_types::deployment::blueprint_zone_type;
    use nexus_types::identity::Resource;
    use omicron_common::address::DNS_OPTE_IPV4_SUBNET;
    use omicron_common::address::IpRange;
    use omicron_common::address::IpRangeIter;
    use omicron_common::address::Ipv4Range;
    use omicron_common::address::NEXUS_OPTE_IPV4_SUBNET;
    use omicron_common::address::NEXUS_OPTE_IPV6_SUBNET;
    use omicron_common::address::NTP_OPTE_IPV4_SUBNET;
    use omicron_common::address::NUM_SOURCE_NAT_PORTS;
    use omicron_common::api::external::MacAddr;
    use omicron_common::api::external::Vni;
    use omicron_common::api::internal::shared::PrivateIpv4Config;
    use omicron_common::api::internal::shared::PrivateIpv6Config;
    use omicron_common::zpool_name::ZpoolName;
    use omicron_generation_kinds::NexusGeneration;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::ExternalIpUuid;
    use omicron_uuid_kinds::ZpoolUuid;
    use sled_agent_types::inventory::OmicronZoneDataset;
    use sled_agent_types::inventory::SourceNatConfigGeneric;
    use std::collections::BTreeSet;
    use std::net::IpAddr;
    use std::net::SocketAddr;
    use uuid::Uuid;

    struct Harness {
        external_ips_range: IpRange,
        external_ips: IpRangeIter,

        nexus_id: OmicronZoneUuid,
        nexus_external_ip: OmicronZoneExternalFloatingIp,
        nexus_nic: NetworkInterface,
        dns_id: OmicronZoneUuid,
        dns_external_addr: OmicronZoneExternalFloatingAddr,
        dns_nic: NetworkInterface,
        ntp_id: OmicronZoneUuid,
        ntp_external_ip: OmicronZoneExternalSnatIp,
        ntp_nic: NetworkInterface,
    }

    impl Harness {
        fn new() -> Self {
            let external_ips_range = IpRange::try_from((
                "192.0.2.1".parse::<IpAddr>().unwrap(),
                "192.0.2.100".parse::<IpAddr>().unwrap(),
            ))
            .expect("bad IP range");
            let mut external_ips = external_ips_range.iter();

            let mut random_system_mac_iter = {
                // Avoid test flakes when we happen to generate two equal MACs
                // at random by just retrying; we only generate a handful of
                // MACs here so there's no concern with this getting stuck.
                let mut already_seen = BTreeSet::new();
                std::iter::from_fn(move || {
                    // Some absurdly high number to bail out if somehow we're
                    // not getting random MACs or we've generated so many that
                    // we're not seeing unique values. Our test harness
                    // currently only needs 3.
                    const MAX_TRIES: usize = 10_000;
                    for _ in 0..MAX_TRIES {
                        let mac = MacAddr::random_system();
                        if already_seen.insert(mac) {
                            return Some(mac);
                        }
                    }
                    panic!(
                        "generated {MAX_TRIES} random mac addresses, \
                         but only got {} unique values",
                        already_seen.len()
                    );
                })
            };

            let nexus_id = OmicronZoneUuid::new_v4();
            let nexus_external_ip = OmicronZoneExternalFloatingIp {
                id: ExternalIpUuid::new_v4(),
                ip: external_ips.next().expect("exhausted external_ips"),
            };
            // Give Nexus a dual-stack NIC so we have a way to exercise the
            // paths allocating / handling those addresses. External DNS and NTP
            // are still single-stack IPv4.
            let nexus_private_ip_config = PrivateIpConfig::DualStack {
                v4: PrivateIpv4Config::new(
                    NEXUS_OPTE_IPV4_SUBNET
                        .nth(NUM_INITIAL_RESERVED_IP_ADDRESSES)
                        .unwrap(),
                    *NEXUS_OPTE_IPV4_SUBNET,
                )
                .unwrap(),
                v6: PrivateIpv6Config::new(
                    NEXUS_OPTE_IPV6_SUBNET
                        .nth(
                            u128::try_from(NUM_INITIAL_RESERVED_IP_ADDRESSES)
                                .unwrap(),
                        )
                        .unwrap(),
                    *NEXUS_OPTE_IPV6_SUBNET,
                )
                .unwrap(),
            };
            let nexus_nic = NetworkInterface {
                id: Uuid::new_v4(),
                kind: NetworkInterfaceKind::Service {
                    id: nexus_id.into_untyped_uuid(),
                },
                name: "test-nexus".parse().expect("bad name"),
                ip_config: nexus_private_ip_config,
                mac: random_system_mac_iter.next().unwrap(),
                vni: Vni::SERVICES_VNI,
                primary: true,
                slot: 0,
            };

            let dns_id = OmicronZoneUuid::new_v4();
            let dns_external_addr = OmicronZoneExternalFloatingAddr {
                id: ExternalIpUuid::new_v4(),
                addr: SocketAddr::new(
                    external_ips.next().expect("exhausted external_ips"),
                    0,
                ),
            };
            let dns_private_ip_config = PrivateIpConfig::new_ipv4(
                DNS_OPTE_IPV4_SUBNET
                    .nth(NUM_INITIAL_RESERVED_IP_ADDRESSES)
                    .unwrap(),
                *DNS_OPTE_IPV4_SUBNET,
            )
            .unwrap();
            let dns_nic = NetworkInterface {
                id: Uuid::new_v4(),
                kind: NetworkInterfaceKind::Service {
                    id: dns_id.into_untyped_uuid(),
                },
                name: "test-external-dns".parse().expect("bad name"),
                ip_config: dns_private_ip_config,
                mac: random_system_mac_iter.next().unwrap(),
                vni: Vni::SERVICES_VNI,
                primary: true,
                slot: 0,
            };

            // Boundary NTP:
            let ntp_id = OmicronZoneUuid::new_v4();
            let ntp_external_ip = OmicronZoneExternalSnatIp {
                id: ExternalIpUuid::new_v4(),
                snat_cfg: SourceNatConfigGeneric::new(
                    external_ips.next().expect("exhausted external_ips"),
                    NUM_SOURCE_NAT_PORTS,
                    2 * NUM_SOURCE_NAT_PORTS - 1,
                )
                .unwrap(),
            };
            let ntp_private_ip_config = PrivateIpConfig::new_ipv4(
                NTP_OPTE_IPV4_SUBNET
                    .nth(NUM_INITIAL_RESERVED_IP_ADDRESSES)
                    .unwrap(),
                *NTP_OPTE_IPV4_SUBNET,
            )
            .unwrap();
            let ntp_nic = NetworkInterface {
                id: Uuid::new_v4(),
                kind: NetworkInterfaceKind::Service {
                    id: ntp_id.into_untyped_uuid(),
                },
                name: "test-external-ntp".parse().expect("bad name"),
                ip_config: ntp_private_ip_config,
                mac: random_system_mac_iter.next().unwrap(),
                vni: Vni::SERVICES_VNI,
                primary: true,
                slot: 0,
            };

            Self {
                external_ips_range,
                external_ips,
                nexus_id,
                nexus_external_ip,
                nexus_nic,
                dns_id,
                dns_external_addr,
                dns_nic,
                ntp_id,
                ntp_external_ip,
                ntp_nic,
            }
        }

        async fn set_up_service_ip_pool(
            &self,
            opctx: &OpContext,
            datastore: &DataStore,
        ) {
            let service_pool = create_service_ip_pool(
                opctx,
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
                    &UnicastRange::new(&self.external_ips_range).unwrap(),
                )
                .await
                .expect("failed to expand service IP pool");
        }

        fn zone_configs(&self) -> Vec<BlueprintZoneConfig> {
            vec![
                BlueprintZoneConfig {
                    disposition: BlueprintZoneDisposition::InService,
                    id: self.nexus_id,
                    filesystem_pool: ZpoolName::new_external(
                        ZpoolUuid::new_v4(),
                    ),
                    zone_type: BlueprintZoneType::Nexus(
                        blueprint_zone_type::Nexus {
                            internal_address: "[::1]:0".parse().unwrap(),
                            lockstep_port: 0,
                            external_ips:
                                OmicronZoneExternalFloatingIps::from_single(
                                    self.nexus_external_ip,
                                ),
                            nic: self.nexus_nic.clone(),
                            external_tls: false,
                            external_dns_servers: Vec::new(),
                            nexus_generation: NexusGeneration::new(),
                        },
                    ),
                    image_source: BlueprintZoneImageSource::InstallDataset,
                },
                BlueprintZoneConfig {
                    disposition: BlueprintZoneDisposition::InService,
                    id: self.dns_id,
                    filesystem_pool: ZpoolName::new_external(
                        ZpoolUuid::new_v4(),
                    ),
                    zone_type: BlueprintZoneType::ExternalDns(
                        blueprint_zone_type::ExternalDns {
                            dataset: OmicronZoneDataset {
                                pool_name: format!("oxp_{}", Uuid::new_v4())
                                    .parse()
                                    .expect("bad name"),
                            },
                            http_address: "[::1]:0".parse().unwrap(),
                            dns_addresses:
                                OmicronZoneExternalFloatingAddrs::from_single(
                                    self.dns_external_addr,
                                ),
                            nic: self.dns_nic.clone(),
                        },
                    ),
                    image_source: BlueprintZoneImageSource::InstallDataset,
                },
                BlueprintZoneConfig {
                    disposition: BlueprintZoneDisposition::InService,
                    id: self.ntp_id,
                    filesystem_pool: ZpoolName::new_external(
                        ZpoolUuid::new_v4(),
                    ),
                    zone_type: BlueprintZoneType::BoundaryNtp(
                        blueprint_zone_type::BoundaryNtp {
                            address: "[::1]:0".parse().unwrap(),
                            ntp_servers: Vec::new(),
                            dns_servers: Vec::new(),
                            domain: None,
                            nic: self.ntp_nic.clone(),
                            external_ip: OmicronZoneExternalSnat::from_single(
                                self.ntp_external_ip,
                            ),
                        },
                    ),
                    image_source: BlueprintZoneImageSource::InstallDataset,
                },
            ]
        }

        async fn assert_ips_exist_in_datastore(&self, datastore: &DataStore) {
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let db_nexus_ips = datastore
                .external_ip_list_service_on_connection(
                    &conn,
                    self.nexus_id.into_untyped_uuid(),
                )
                .await
                .expect("failed to get external IPs");
            assert_eq!(db_nexus_ips.len(), 1);
            assert!(db_nexus_ips[0].is_service);
            assert_eq!(
                db_nexus_ips[0].parent_id,
                Some(self.nexus_id.into_untyped_uuid())
            );
            assert_eq!(
                db_nexus_ips[0].id,
                self.nexus_external_ip.id.into_untyped_uuid()
            );
            assert_eq!(db_nexus_ips[0].ip, self.nexus_external_ip.ip.into());
            assert_eq!(db_nexus_ips[0].first_port, SqlU16(0));
            assert_eq!(db_nexus_ips[0].last_port, SqlU16(65535));

            let db_dns_ips = datastore
                .external_ip_list_service_on_connection(
                    &conn,
                    self.dns_id.into_untyped_uuid(),
                )
                .await
                .expect("failed to get external IPs");
            assert_eq!(db_dns_ips.len(), 1);
            assert!(db_dns_ips[0].is_service);
            assert_eq!(
                db_dns_ips[0].parent_id,
                Some(self.dns_id.into_untyped_uuid())
            );
            assert_eq!(
                db_dns_ips[0].id,
                self.dns_external_addr.id.into_untyped_uuid()
            );
            assert_eq!(
                db_dns_ips[0].ip,
                self.dns_external_addr.addr.ip().into()
            );
            assert_eq!(db_dns_ips[0].first_port, SqlU16(0));
            assert_eq!(db_dns_ips[0].last_port, SqlU16(65535));

            let db_ntp_ips = datastore
                .external_ip_list_service_on_connection(
                    &conn,
                    self.ntp_id.into_untyped_uuid(),
                )
                .await
                .expect("failed to get external IPs");
            assert_eq!(db_ntp_ips.len(), 1);
            assert!(db_ntp_ips[0].is_service);
            assert_eq!(
                db_ntp_ips[0].parent_id,
                Some(self.ntp_id.into_untyped_uuid())
            );
            assert_eq!(
                db_ntp_ips[0].id,
                self.ntp_external_ip.id.into_untyped_uuid()
            );
            assert_eq!(
                db_ntp_ips[0].ip,
                self.ntp_external_ip.snat_cfg.ip.into()
            );
            assert_eq!(
                db_ntp_ips[0].first_port.0..=db_ntp_ips[0].last_port.0,
                self.ntp_external_ip.snat_cfg.port_range()
            );
        }

        async fn assert_nics_exist_in_datastore(&self, datastore: &DataStore) {
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let db_nexus_nics = datastore
                .service_list_network_interfaces_on_connection(
                    &conn,
                    self.nexus_id.into_untyped_uuid(),
                )
                .await
                .expect("failed to get NICs");
            assert_eq!(db_nexus_nics.len(), 1);
            assert_eq!(db_nexus_nics[0].id(), self.nexus_nic.id);
            assert_eq!(
                db_nexus_nics[0].service_id,
                self.nexus_id.into_untyped_uuid()
            );
            assert_eq!(db_nexus_nics[0].vpc_id, NEXUS_VPC_SUBNET.vpc_id);
            assert_eq!(db_nexus_nics[0].subnet_id, NEXUS_VPC_SUBNET.id());
            assert_eq!(*db_nexus_nics[0].mac, self.nexus_nic.mac);
            assert_eq!(
                db_nexus_nics[0].ipv4,
                self.nexus_nic.ip_config.ipv4_addr().copied().map(Into::into),
            );
            assert_eq!(
                db_nexus_nics[0].ipv6,
                self.nexus_nic.ip_config.ipv6_addr().copied().map(Into::into),
            );
            assert_eq!(*db_nexus_nics[0].slot, self.nexus_nic.slot);
            assert_eq!(db_nexus_nics[0].primary, self.nexus_nic.primary);

            let db_dns_nics = datastore
                .service_list_network_interfaces_on_connection(
                    &conn,
                    self.dns_id.into_untyped_uuid(),
                )
                .await
                .expect("failed to get NICs");
            assert_eq!(db_dns_nics.len(), 1);
            assert_eq!(db_dns_nics[0].id(), self.dns_nic.id);
            assert_eq!(
                db_dns_nics[0].service_id,
                self.dns_id.into_untyped_uuid()
            );
            assert_eq!(db_dns_nics[0].vpc_id, DNS_VPC_SUBNET.vpc_id);
            assert_eq!(db_dns_nics[0].subnet_id, DNS_VPC_SUBNET.id());
            assert_eq!(*db_dns_nics[0].mac, self.dns_nic.mac);
            assert_eq!(
                db_dns_nics[0].ipv4,
                self.dns_nic.ip_config.ipv4_addr().copied().map(Into::into),
            );
            assert_eq!(
                db_dns_nics[0].ipv6,
                self.dns_nic.ip_config.ipv6_addr().copied().map(Into::into),
            );
            assert_eq!(*db_dns_nics[0].slot, self.dns_nic.slot);
            assert_eq!(db_dns_nics[0].primary, self.dns_nic.primary);

            let db_ntp_nics = datastore
                .service_list_network_interfaces_on_connection(
                    &conn,
                    self.ntp_id.into_untyped_uuid(),
                )
                .await
                .expect("failed to get NICs");
            assert_eq!(db_ntp_nics.len(), 1);
            assert_eq!(db_ntp_nics[0].id(), self.ntp_nic.id);
            assert_eq!(
                db_ntp_nics[0].service_id,
                self.ntp_id.into_untyped_uuid()
            );
            assert_eq!(db_ntp_nics[0].vpc_id, NTP_VPC_SUBNET.vpc_id);
            assert_eq!(db_ntp_nics[0].subnet_id, NTP_VPC_SUBNET.id());
            assert_eq!(*db_ntp_nics[0].mac, self.ntp_nic.mac);
            assert_eq!(
                db_ntp_nics[0].ipv4,
                self.ntp_nic.ip_config.ipv4_addr().copied().map(Into::into),
            );
            assert_eq!(
                db_ntp_nics[0].ipv6,
                self.ntp_nic.ip_config.ipv6_addr().copied().map(Into::into),
            );
            assert_eq!(*db_ntp_nics[0].slot, self.ntp_nic.slot);
            assert_eq!(db_ntp_nics[0].primary, self.ntp_nic.primary);
        }

        async fn assert_ips_are_deleted_in_datastore(
            &self,
            datastore: &DataStore,
        ) {
            use async_bb8_diesel::AsyncRunQueryDsl;
            use diesel::prelude::*;
            use nexus_db_schema::schema::external_ip::dsl;

            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let ips: Vec<(Uuid, Option<DateTime<Utc>>)> = datastore
                .transaction_retry_wrapper("read_external_ips")
                .transaction(&conn, |conn| async move {
                    conn.batch_execute_async(ALLOW_FULL_TABLE_SCAN_SQL)
                        .await
                        .unwrap();
                    Ok(dsl::external_ip
                        .filter(dsl::parent_id.eq_any([
                            self.nexus_id.into_untyped_uuid(),
                            self.dns_id.into_untyped_uuid(),
                            self.ntp_id.into_untyped_uuid(),
                        ]))
                        .select((dsl::id, dsl::time_deleted))
                        .get_results_async(&conn)
                        .await
                        .unwrap())
                })
                .await
                .unwrap();

            for (id, time_deleted) in &ips {
                eprintln!("{id} {time_deleted:?}");
            }

            // We should have found records for all three zone IPs.
            assert_eq!(ips.len(), 3);
            assert!(ips.iter().any(
                |(id, _)| id == self.nexus_external_ip.id.as_untyped_uuid()
            ));
            assert!(ips.iter().any(
                |(id, _)| id == self.dns_external_addr.id.as_untyped_uuid()
            ));
            assert!(
                ips.iter()
                    .any(|(id, _)| id
                        == self.ntp_external_ip.id.as_untyped_uuid())
            );

            // All rows should indicate deleted records.
            assert!(ips.iter().all(|(_, time_deleted)| time_deleted.is_some()));
        }

        async fn assert_nics_are_deleted_in_datastore(
            &self,
            datastore: &DataStore,
        ) {
            use async_bb8_diesel::AsyncRunQueryDsl;
            use diesel::prelude::*;
            use nexus_db_schema::schema::service_network_interface::dsl;

            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let nics: Vec<(Uuid, Option<DateTime<Utc>>)> = datastore
                .transaction_retry_wrapper("read_external_ips")
                .transaction(&conn, |conn| async move {
                    conn.batch_execute_async(ALLOW_FULL_TABLE_SCAN_SQL)
                        .await
                        .unwrap();
                    Ok(dsl::service_network_interface
                        .filter(dsl::service_id.eq_any([
                            self.nexus_id.into_untyped_uuid(),
                            self.dns_id.into_untyped_uuid(),
                            self.ntp_id.into_untyped_uuid(),
                        ]))
                        .select((dsl::id, dsl::time_deleted))
                        .get_results_async(&conn)
                        .await
                        .unwrap())
                })
                .await
                .unwrap();

            for (id, time_deleted) in &nics {
                eprintln!("{id} {time_deleted:?}");
            }

            // We should have found records for all three zone NICs.
            assert_eq!(nics.len(), 3);
            assert!(nics.iter().any(|(id, _)| *id == self.nexus_nic.id));
            assert!(nics.iter().any(|(id, _)| *id == self.dns_nic.id));
            assert!(nics.iter().any(|(id, _)| *id == self.ntp_nic.id));

            // All rows should indicate deleted records.
            assert!(
                nics.iter().all(|(_, time_deleted)| time_deleted.is_some())
            );
        }
    }

    #[tokio::test]
    async fn test_allocate_external_networking() {
        // Set up.
        let logctx = dev::test_setup_log("test_allocate_external_networking");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Generate the test values we care about.
        let mut harness = Harness::new();
        harness.set_up_service_ip_pool(&opctx, &datastore).await;

        // Build the `zones` map needed by `ensure_zone_resources_allocated`,
        // with an arbitrary sled_id.
        let zones = harness.zone_configs();

        // Initialize resource allocation: this should succeed and create all
        // the relevant db records.
        datastore
            .ensure_zone_external_networking_allocated_on_connection(
                &datastore.pool_connection_for_tests().await.unwrap(),
                &opctx,
                zones.iter(),
            )
            .await
            .with_context(|| format!("{zones:#?}"))
            .unwrap();

        // Check that the external IP and NIC records were created.
        harness.assert_ips_exist_in_datastore(&datastore).await;
        harness.assert_nics_exist_in_datastore(&datastore).await;

        // We should be able to run the function again with the same inputs, and
        // it should succeed without inserting any new records.
        datastore
            .ensure_zone_external_networking_allocated_on_connection(
                &datastore.pool_connection_for_tests().await.unwrap(),
                &opctx,
                zones.iter(),
            )
            .await
            .with_context(|| format!("{zones:#?}"))
            .unwrap();
        harness.assert_ips_exist_in_datastore(&datastore).await;
        harness.assert_nics_exist_in_datastore(&datastore).await;

        // Now that we've tested the happy path, try some requests that ought to
        // fail because the request includes an external IP that doesn't match
        // the already-allocated external IPs from above.
        let bogus_ip =
            harness.external_ips.next().expect("exhausted external_ips");
        for mutate_zones_fn in [
            // non-matching IP on Nexus
            (&|zones: &mut [BlueprintZoneConfig]| {
                for zone in zones {
                    if let BlueprintZoneType::Nexus(
                        blueprint_zone_type::Nexus { external_ips, .. },
                    ) = &mut zone.zone_type
                    {
                        let mut ip =
                            *external_ips.iter().next().expect("has one IP");
                        ip.ip = bogus_ip;
                        *external_ips =
                            OmicronZoneExternalFloatingIps::from_single(ip);
                        return format!(
                            "zone {} has a different IP allocated",
                            zone.id
                        );
                    }
                }

                panic!("didn't find expected zone");
            }) as &dyn Fn(&mut [BlueprintZoneConfig]) -> String,
            // non-matching IP on External DNS
            &|zones| {
                for zone in zones {
                    if let BlueprintZoneType::ExternalDns(
                        blueprint_zone_type::ExternalDns {
                            dns_addresses, ..
                        },
                    ) = &mut zone.zone_type
                    {
                        let mut addr =
                            *dns_addresses.iter().next().expect("has one addr");
                        addr.addr.set_ip(bogus_ip);
                        *dns_addresses =
                            OmicronZoneExternalFloatingAddrs::from_single(addr);
                        return format!(
                            "zone {} has a different IP allocated",
                            zone.id
                        );
                    }
                }
                panic!("didn't find expected zone");
            },
            // non-matching SNAT port range on Boundary NTP
            &|zones| {
                for zone in zones {
                    if let BlueprintZoneType::BoundaryNtp(
                        blueprint_zone_type::BoundaryNtp {
                            external_ip, ..
                        },
                    ) = &mut zone.zone_type
                    {
                        let mut snat =
                            external_ip.iter().next().expect("has one SNAT IP");
                        let (mut first, mut last) =
                            snat.snat_cfg.port_range_raw();
                        first += NUM_SOURCE_NAT_PORTS;
                        last += NUM_SOURCE_NAT_PORTS;
                        snat.snat_cfg = SourceNatConfigGeneric::new(
                            snat.snat_cfg.ip,
                            first,
                            last,
                        )
                        .unwrap();
                        *external_ip =
                            OmicronZoneExternalSnat::from_single(snat);
                        return format!(
                            "zone {} has a different IP allocated",
                            zone.id
                        );
                    }
                }
                panic!("didn't find expected zone");
            },
        ] {
            // Run `mutate_zones_fn` on our config...
            let (mutated_zones, expected_error) = {
                let mut zones = zones.clone();
                let expected_error = mutate_zones_fn(&mut zones);
                (zones, expected_error)
            };

            // and check that we get the error we expect.
            let err = datastore
                .ensure_zone_external_networking_allocated_on_connection(
                    &datastore.pool_connection_for_tests().await.unwrap(),
                    &opctx,
                    mutated_zones.iter(),
                )
                .await
                .expect_err("unexpected success");
            assert!(
                err.to_string().contains(&expected_error),
                "expected {expected_error:?}, got {err:#}"
            );
        }

        // Also try some requests that ought to fail because the request
        // includes a NIC that doesn't match the already-allocated NICs from
        // above.
        //
        // All three zone types have a `nic` property, so here our mutating
        // function only modifies that, and the body of our loop tries it on all
        // three to ensure we get the errors we expect no matter the zone type.
        for mutate_nic_fn in [
            // switch kind from Service to Instance
            (&|_: OmicronZoneUuid, nic: &mut NetworkInterface| {
                match &nic.kind {
                    NetworkInterfaceKind::Instance { .. } => {
                        panic!(
                            "invalid NIC kind (expected service, got instance)"
                        )
                    }
                    NetworkInterfaceKind::Probe { .. } => {
                        panic!(
                            "invalid NIC kind (expected service, got instance)"
                        )
                    }
                    NetworkInterfaceKind::Service { id } => {
                        let id = *id;
                        nic.kind = NetworkInterfaceKind::Instance { id };
                    }
                }
                "invalid NIC kind".to_string()
            })
                as &dyn Fn(OmicronZoneUuid, &mut NetworkInterface) -> String,
            // non-matching IP
            &|zone_id, nic| {
                // Take the last address in each family's subnet.
                let ipv4 = nic.ip_config.ipv4_subnet().map(|subnet| {
                    PrivateIpv4Config::new(subnet.last_addr(), *subnet).unwrap()
                });
                let ipv6 = nic.ip_config.ipv6_subnet().map(|subnet| {
                    PrivateIpv6Config::new(subnet.last_addr(), *subnet).unwrap()
                });
                nic.ip_config = match (ipv4, ipv6) {
                    (Some(v4), None) => PrivateIpConfig::V4(v4),
                    (None, Some(v6)) => PrivateIpConfig::V6(v6),
                    (Some(v4), Some(v6)) => {
                        PrivateIpConfig::DualStack { v4, v6 }
                    }
                    (None, None) => {
                        unreachable!("a NIC always has an IPv4 or IPv6 subnet")
                    }
                };
                format!("zone {zone_id} already has 1 non-matching NIC")
            },
        ] {
            // Try this NIC mutation on Nexus...
            let mut mutated_zones = zones.clone();
            for zone in &mut mutated_zones {
                if let BlueprintZoneType::Nexus(blueprint_zone_type::Nexus {
                    nic,
                    ..
                }) = &mut zone.zone_type
                {
                    let expected_error = mutate_nic_fn(zone.id, nic);

                    let err = datastore.ensure_zone_external_networking_allocated_on_connection(
                        &datastore.pool_connection_for_tests().await.unwrap(),
                        &opctx,
                        mutated_zones.iter(),
                    )
                    .await
                    .expect_err("unexpected success");

                    assert!(
                        err.to_string().contains(&expected_error),
                        "expected {expected_error:?}, got {err:#}"
                    );

                    break;
                }
            }

            // ... and again on ExternalDns
            let mut mutated_zones = zones.clone();
            for zone in &mut mutated_zones {
                if let BlueprintZoneType::ExternalDns(
                    blueprint_zone_type::ExternalDns { nic, .. },
                ) = &mut zone.zone_type
                {
                    let expected_error = mutate_nic_fn(zone.id, nic);

                    let err = datastore.ensure_zone_external_networking_allocated_on_connection(
                        &datastore.pool_connection_for_tests().await.unwrap(),
                        &opctx,
                        mutated_zones.iter(),
                    )
                    .await
                    .expect_err("unexpected success");

                    assert!(
                        err.to_string().contains(&expected_error),
                        "expected {expected_error:?}, got {err:#}"
                    );

                    break;
                }
            }

            // ... and again on BoundaryNtp
            let mut mutated_zones = zones.clone();
            for zone in &mut mutated_zones {
                if let BlueprintZoneType::BoundaryNtp(
                    blueprint_zone_type::BoundaryNtp { nic, .. },
                ) = &mut zone.zone_type
                {
                    let expected_error = mutate_nic_fn(zone.id, nic);

                    let err = datastore.ensure_zone_external_networking_allocated_on_connection(
                        &datastore.pool_connection_for_tests().await.unwrap(),
                        &opctx,
                        mutated_zones.iter(),
                    )
                    .await
                    .expect_err("unexpected success");

                    assert!(
                        err.to_string().contains(&expected_error),
                        "expected {expected_error:?}, got {err:#}"
                    );

                    break;
                }
            }
        }

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_deallocate_external_networking() {
        // Set up.
        let logctx = dev::test_setup_log("test_deallocate_external_networking");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Generate the test values we care about.
        let harness = Harness::new();
        harness.set_up_service_ip_pool(&opctx, &datastore).await;

        // Build the `zones` map needed by `ensure_zone_resources_allocated`,
        // with an arbitrary sled_id.
        let zones = harness.zone_configs();

        // Initialize resource allocation: this should succeed and create all
        // the relevant db records.
        datastore
            .ensure_zone_external_networking_allocated_on_connection(
                &datastore.pool_connection_for_tests().await.unwrap(),
                &opctx,
                zones.iter(),
            )
            .await
            .with_context(|| format!("{zones:#?}"))
            .unwrap();

        // Check that the external IP and NIC records were created.
        harness.assert_ips_exist_in_datastore(&datastore).await;
        harness.assert_nics_exist_in_datastore(&datastore).await;

        // Deallocate resources: this should succeed and mark all relevant db
        // records deleted.
        datastore
            .ensure_zone_external_networking_deallocated_on_connection(
                &datastore.pool_connection_for_tests().await.unwrap(),
                &logctx.log,
                zones.iter(),
            )
            .await
            .with_context(|| format!("{zones:#?}"))
            .unwrap();

        harness.assert_ips_are_deleted_in_datastore(&datastore).await;
        harness.assert_nics_are_deleted_in_datastore(&datastore).await;

        // This operation should be idempotent: we can run it again, and the
        // records remain deleted.
        datastore
            .ensure_zone_external_networking_deallocated_on_connection(
                &datastore.pool_connection_for_tests().await.unwrap(),
                &logctx.log,
                zones.iter(),
            )
            .await
            .with_context(|| format!("{zones:#?}"))
            .unwrap();

        harness.assert_ips_are_deleted_in_datastore(&datastore).await;
        harness.assert_nics_are_deleted_in_datastore(&datastore).await;

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_external_dns_external_ips_specified_by_rack_setup() {
        const TEST_NAME: &str =
            "test_external_dns_external_ips_specified_by_rack_setup";

        // Helper closure to reduce boilerplate below.
        let make_bp_target = |blueprint_id| BlueprintTarget {
            target_id: blueprint_id,
            enabled: false,
            time_made_target: Utc::now(),
        };

        // Set up.
        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a blueprint with no external DNS zones.
        let (example_system, bp1) =
            ExampleSystemBuilder::new(&opctx.log, TEST_NAME)
                .external_dns_count(0)
                .expect("external DNS count can be 0")
                .boundary_ntp_count(1)
                .build();

        // Insert the example system's initial empty blueprint and the one we
        // want to test. Advance the target to point to `blueprint`.
        let bp0 = &example_system.initial_blueprint;
        for bp in [bp0, &bp1] {
            datastore.blueprint_insert(opctx, bp).await.expect("inserted bp");
            datastore
                .blueprint_target_set_current(opctx, make_bp_target(bp.id))
                .await
                .expect("made bp the target");
        }

        // No external DNS zones => no external DNS IPs.
        assert!(
            example_system
                .input
                .external_ip_policy()
                .external_dns_ips()
                .is_empty()
        );
        let external_dns_ips =
            DataStore::blueprint_external_service_networking_config(&bp1)
                .expect("got service networking config")
                .external_dns_external_ips;
        assert_eq!(external_dns_ips, BTreeSet::new());

        // Extend the external IP policy to allow for external DNS.
        let all_external_dns_ips = IpRange::V4(Ipv4Range {
            first: "192.168.1.1".parse().unwrap(),
            last: "192.168.1.5".parse().unwrap(),
        });
        let input = {
            let mut policy_builder = example_system
                .input
                .external_ip_policy()
                .clone()
                .into_builder();
            policy_builder
                .push_service_pool_range(all_external_dns_ips)
                .expect("valid range");
            for ip in all_external_dns_ips.iter() {
                policy_builder.add_external_dns_ip(ip).expect("valid IP");
            }

            let mut input_builder = example_system.input.into_builder();
            input_builder
                .policy_mut()
                .external_service_networking
                .external_ips = policy_builder.build();
            input_builder.build()
        };

        // Add an in-service external DNS zone for each IP.
        let mut builder = BlueprintBuilder::new_based_on(
            &opctx.log,
            &bp1,
            ReflectsCollection::Indeterminate,
            TEST_NAME,
            PlannerRng::from_entropy(),
        )
        .expect("created builder");

        let mut external_networking_alloc =
            ExternalNetworkingAllocator::from_current_zones(
                &builder,
                input.external_ip_policy(),
            )
            .expect("created allocator");

        let sled_id = bp1.sleds().next().expect("at least 1 sled exists");
        for _ in all_external_dns_ips.iter() {
            builder
                .sled_add_zone_external_dns(
                    sled_id,
                    BlueprintZoneImageSource::InstallDataset,
                    external_networking_alloc
                        .for_new_external_dns()
                        .expect("got IP for external DNS"),
                )
                .expect("added external DNS");
        }

        // Insert bp2 and make it the target. Confirm we get back the expected
        // external DNS IPs.
        let bp2 = builder.build(BlueprintSource::Test);
        let expected_ips = all_external_dns_ips.iter().collect::<BTreeSet<_>>();
        datastore.blueprint_insert(opctx, &bp2).await.expect("inserted bp2");
        datastore
            .blueprint_target_set_current(opctx, make_bp_target(bp2.id))
            .await
            .expect("made bp2 the target");
        let external_dns_ips =
            DataStore::blueprint_external_service_networking_config(&bp2)
                .expect("got service networking config")
                .external_dns_external_ips;
        assert_eq!(external_dns_ips, expected_ips);

        // Create a new blueprint that expunges two of those zones.
        let mut builder = BlueprintBuilder::new_based_on(
            &opctx.log,
            &bp2,
            ReflectsCollection::Indeterminate,
            TEST_NAME,
            PlannerRng::from_entropy(),
        )
        .expect("created builder");

        let to_expunge = builder
            .current_in_service_zones()
            .filter_map(|(sled_id, zone)| {
                if zone.zone_type.is_external_dns() {
                    Some((sled_id, zone.id))
                } else {
                    None
                }
            })
            .take(2)
            .collect::<BTreeSet<_>>();
        assert_eq!(to_expunge.len(), 2);

        for (sled_id, zone_id) in to_expunge {
            builder.sled_expunge_zone(sled_id, zone_id).expect("expunged zone");
        }

        // Insert bp3 and make it the target. Confirm we still get back all five
        // external DNS IPs.
        let bp3 = builder.build(BlueprintSource::Test);
        let expected_ips = all_external_dns_ips.iter().collect::<BTreeSet<_>>();
        datastore.blueprint_insert(opctx, &bp3).await.expect("inserted bp3");
        datastore
            .blueprint_target_set_current(opctx, make_bp_target(bp3.id))
            .await
            .expect("made bp3 the target");
        let external_dns_ips =
            DataStore::blueprint_external_service_networking_config(&bp3)
                .expect("got service networking config")
                .external_dns_external_ips;
        assert_eq!(external_dns_ips, expected_ips);

        // Clean up.
        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Verify that upstream NTP and operator Nexus configuration are pulled
    // through every blueprint from rack setup onwards. The `BlueprintBuilder`
    // carries existing boundary NTP and Nexus zones forward unchanged, so a
    // new blueprint based on a populated parent should expose the same
    // upstream values when read back through the datastore.
    #[tokio::test]
    async fn test_upstream_config_propagates_across_blueprints() {
        const TEST_NAME: &str =
            "test_upstream_config_propagates_across_blueprints";

        let make_bp_target = |blueprint_id| BlueprintTarget {
            target_id: blueprint_id,
            enabled: false,
            time_made_target: Utc::now(),
        };

        let logctx = dev::test_setup_log(TEST_NAME);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // The example system, when configured to create boundary NTP zones,
        // populates them with non-empty upstream NTP servers, an upstream
        // DNS server, and a domain; and creates Nexus zones with
        // `external_tls: false`. So the values we read back through the
        // datastore should match what the example system stamped into the
        // blueprint.
        let (example_system, bp1) =
            ExampleSystemBuilder::new(&opctx.log, TEST_NAME)
                .boundary_ntp_count(2)
                .build();

        let bp0 = &example_system.initial_blueprint;
        for bp in [bp0, &bp1] {
            datastore.blueprint_insert(opctx, bp).await.expect("inserted bp");
            datastore
                .blueprint_target_set_current(opctx, make_bp_target(bp.id))
                .await
                .expect("made bp the target");
        }

        // Capture the upstream config from the initial target blueprint.
        let initial =
            DataStore::blueprint_external_service_networking_config(&bp1)
                .expect("got config from initial blueprint");

        // Sanity check: confirm the example system actually populated the
        // upstream values, otherwise the propagation test below would pass
        // trivially.
        assert!(
            !initial.upstream_ntp_servers.is_empty(),
            "example system should populate upstream NTP servers"
        );
        assert!(
            !initial.upstream_dns_servers.is_empty(),
            "example system should populate upstream DNS servers"
        );
        assert!(
            initial.upstream_ntp_domain.is_some(),
            "example system should populate upstream NTP domain"
        );

        // Build a new blueprint based on the current target, with no edits.
        // The existing boundary NTP and Nexus zones carry forward unchanged.
        let bp2 = BlueprintBuilder::new_based_on(
            &opctx.log,
            &bp1,
            ReflectsCollection::Indeterminate,
            TEST_NAME,
            PlannerRng::from_entropy(),
        )
        .expect("created builder")
        .build(BlueprintSource::Test);

        datastore.blueprint_insert(opctx, &bp2).await.expect("inserted bp2");
        datastore
            .blueprint_target_set_current(opctx, make_bp_target(bp2.id))
            .await
            .expect("made bp2 the target");

        // Re-read the config from the new target blueprint and verify it
        // matches the initial values.
        let propagated =
            DataStore::blueprint_external_service_networking_config(&bp2)
                .expect("got config from second blueprint");

        assert_eq!(
            initial.upstream_ntp_servers, propagated.upstream_ntp_servers,
            "upstream NTP servers should propagate"
        );
        assert_eq!(
            initial.upstream_ntp_domain, propagated.upstream_ntp_domain,
            "upstream NTP domain should propagate"
        );
        assert_eq!(
            initial.upstream_dns_servers, propagated.upstream_dns_servers,
            "upstream DNS servers should propagate"
        );
        assert_eq!(
            initial.nexus_external_tls, propagated.nexus_external_tls,
            "Nexus external_tls should propagate"
        );
        assert_eq!(
            initial.external_dns_external_ips,
            propagated.external_dns_external_ips,
            "external DNS IPs should propagate"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
