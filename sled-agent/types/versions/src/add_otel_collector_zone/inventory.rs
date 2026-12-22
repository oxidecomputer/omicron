// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv6Addr, SocketAddrV6};
use std::time::Duration;

use chrono::{DateTime, Utc};
use iddqd::{IdOrdItem, IdOrdMap, id_upcast};
use omicron_common::api::external;
use omicron_common::api::external::ByteCount;
use omicron_common::snake_case_result::{self, SnakeCaseResult};
use omicron_common::zpool_name::ZpoolName;
use omicron_generation_kinds::{Generation, SledConfigGeneration};
use omicron_ledger::Ledgerable;
use omicron_uuid_kinds::{
    DatasetUuid, MupdateOverrideUuid, OmicronZoneUuid, PhysicalDiskUuid,
    RackUuid, SledUuid,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sled_hardware_types::BaseboardId;

use crate::v1::disk::{DatasetConfig, OmicronPhysicalDiskConfig};
use crate::v1::inventory::{
    ConfigReconcilerInventoryResult, InventoryDataset, OmicronZoneDataset,
    OrphanedDataset, RemoveMupdateOverrideInventory, SledCpuFamily, SledRole,
};
use crate::v10::inventory::NetworkInterface;
use crate::v16::inventory::SingleMeasurementInventory;
use crate::v24::inventory::InventoryZpool;
use crate::v40::inventory::{FmdInventory, FmdInventoryError};
use crate::v46::inventory::SvcsEnabledNotOnlineResult;
use crate::v49::inventory::OmicronSledUpdateDisposition;
use crate::v51;
use crate::v51::inventory::{
    ExternalDnsAddrs, NexusExternalIps, ZoneSnatConfig,
};
use crate::v53::inventory::InstanceManagerStatus;
use crate::v55;
use crate::v55::inventory::{
    BootPartitionContents, HostPhase2DesiredSlots,
    OmicronFileSourceResolverInventory, OmicronSingleMeasurement,
    OmicronZoneImageSource,
};
use crate::v65::inventory::InventoryDisk;
use crate::v67;
use crate::v67::inventory::{WicketSshAuth, WicketSshAuthStatus};

/// Describes what kind of zone this is (i.e., what component is running in it)
/// as well as any type-specific configuration
#[derive(
    Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq, Hash,
)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OmicronZoneType {
    BoundaryNtp {
        address: SocketAddrV6,
        ntp_servers: Vec<String>,
        dns_servers: Vec<IpAddr>,
        domain: Option<String>,
        /// The service vNIC providing outbound connectivity using OPTE.
        nic: NetworkInterface,
        /// The SNAT configuration for outbound connections.
        snat: ZoneSnatConfig,
    },

    /// Type of clickhouse zone used for a single node clickhouse deployment
    Clickhouse {
        address: SocketAddrV6,
        dataset: OmicronZoneDataset,
    },

    /// A zone used to run a Clickhouse Keeper node
    ///
    /// Keepers are only used in replicated clickhouse setups
    ClickhouseKeeper {
        address: SocketAddrV6,
        dataset: OmicronZoneDataset,
    },

    /// A zone used to run a Clickhouse Server in a replicated deployment
    ClickhouseServer {
        address: SocketAddrV6,
        dataset: OmicronZoneDataset,
    },

    CockroachDb {
        address: SocketAddrV6,
        dataset: OmicronZoneDataset,
    },

    Crucible {
        address: SocketAddrV6,
        dataset: OmicronZoneDataset,
    },
    CruciblePantry {
        address: SocketAddrV6,
    },
    ExternalDns {
        dataset: OmicronZoneDataset,
        /// The address at which the external DNS server API is reachable.
        http_address: SocketAddrV6,
        /// The addresses at which the external DNS server is reachable.
        dns_addresses: ExternalDnsAddrs,
        /// The service vNIC providing external connectivity using OPTE.
        nic: NetworkInterface,
    },
    InternalDns {
        dataset: OmicronZoneDataset,
        http_address: SocketAddrV6,
        dns_address: SocketAddrV6,
        /// The addresses in the global zone which should be created
        ///
        /// For the DNS service, which exists outside the sleds's typical subnet
        /// - adding an address in the GZ is necessary to allow inter-zone
        /// traffic routing.
        gz_address: Ipv6Addr,

        /// The address is also identified with an auxiliary bit of information
        /// to ensure that the created global zone address can have a unique
        /// name.
        gz_address_index: u32,
    },
    InternalNtp {
        address: SocketAddrV6,
    },
    Nexus {
        /// The address at which the internal nexus server is reachable.
        internal_address: SocketAddrV6,
        /// The port at which the internal lockstep server is reachable. This
        /// shares the same IP address with `internal_address`.
        #[serde(default = "default_nexus_lockstep_port")]
        lockstep_port: u16,
        /// The addresses at which the external nexus server is reachable.
        external_ips: NexusExternalIps,
        /// The service vNIC providing external connectivity using OPTE.
        nic: NetworkInterface,
        /// Whether Nexus's external endpoint should use TLS
        external_tls: bool,
        /// External DNS servers Nexus can use to resolve external hosts.
        external_dns_servers: Vec<IpAddr>,
    },
    OtelCollector {
        /// The address at which the collector receives OTLP over HTTP.
        address: SocketAddrV6,
    },
    Oximeter {
        address: SocketAddrV6,
    },
}

fn default_nexus_lockstep_port() -> u16 {
    omicron_common::address::NEXUS_LOCKSTEP_PORT
}

impl From<v51::inventory::OmicronZoneType> for OmicronZoneType {
    fn from(old: v51::inventory::OmicronZoneType) -> Self {
        use v51::inventory::OmicronZoneType as Prev;
        match old {
            Prev::BoundaryNtp {
                address,
                ntp_servers,
                dns_servers,
                domain,
                nic,
                snat,
            } => Self::BoundaryNtp {
                address,
                ntp_servers,
                dns_servers,
                domain,
                nic,
                snat,
            },
            Prev::Clickhouse { address, dataset } => {
                Self::Clickhouse { address, dataset }
            }
            Prev::ClickhouseKeeper { address, dataset } => {
                Self::ClickhouseKeeper { address, dataset }
            }
            Prev::ClickhouseServer { address, dataset } => {
                Self::ClickhouseServer { address, dataset }
            }
            Prev::CockroachDb { address, dataset } => {
                Self::CockroachDb { address, dataset }
            }
            Prev::Crucible { address, dataset } => {
                Self::Crucible { address, dataset }
            }
            Prev::CruciblePantry { address } => {
                Self::CruciblePantry { address }
            }
            Prev::ExternalDns { dataset, http_address, dns_addresses, nic } => {
                Self::ExternalDns { dataset, http_address, dns_addresses, nic }
            }
            Prev::InternalDns {
                dataset,
                http_address,
                dns_address,
                gz_address,
                gz_address_index,
            } => Self::InternalDns {
                dataset,
                http_address,
                dns_address,
                gz_address,
                gz_address_index,
            },
            Prev::InternalNtp { address } => Self::InternalNtp { address },
            Prev::Nexus {
                internal_address,
                lockstep_port,
                external_ips,
                nic,
                external_tls,
                external_dns_servers,
            } => Self::Nexus {
                internal_address,
                lockstep_port,
                external_ips,
                nic,
                external_tls,
                external_dns_servers,
            },
            Prev::Oximeter { address } => Self::Oximeter { address },
        }
    }
}

impl TryFrom<OmicronZoneType> for v51::inventory::OmicronZoneType {
    type Error = external::Error;

    fn try_from(new: OmicronZoneType) -> Result<Self, Self::Error> {
        match new {
            OmicronZoneType::BoundaryNtp {
                address,
                ntp_servers,
                dns_servers,
                domain,
                nic,
                snat,
            } => Ok(Self::BoundaryNtp {
                address,
                ntp_servers,
                dns_servers,
                domain,
                nic,
                snat,
            }),
            OmicronZoneType::Clickhouse { address, dataset } => {
                Ok(Self::Clickhouse { address, dataset })
            }
            OmicronZoneType::ClickhouseKeeper { address, dataset } => {
                Ok(Self::ClickhouseKeeper { address, dataset })
            }
            OmicronZoneType::ClickhouseServer { address, dataset } => {
                Ok(Self::ClickhouseServer { address, dataset })
            }
            OmicronZoneType::CockroachDb { address, dataset } => {
                Ok(Self::CockroachDb { address, dataset })
            }
            OmicronZoneType::Crucible { address, dataset } => {
                Ok(Self::Crucible { address, dataset })
            }
            OmicronZoneType::CruciblePantry { address } => {
                Ok(Self::CruciblePantry { address })
            }
            OmicronZoneType::ExternalDns {
                dataset,
                http_address,
                dns_addresses,
                nic,
            } => Ok(Self::ExternalDns {
                dataset,
                http_address,
                dns_addresses,
                nic,
            }),
            OmicronZoneType::InternalDns {
                dataset,
                http_address,
                dns_address,
                gz_address,
                gz_address_index,
            } => Ok(Self::InternalDns {
                dataset,
                http_address,
                dns_address,
                gz_address,
                gz_address_index,
            }),
            OmicronZoneType::InternalNtp { address } => {
                Ok(Self::InternalNtp { address })
            }
            OmicronZoneType::Nexus {
                internal_address,
                lockstep_port,
                external_ips,
                nic,
                external_tls,
                external_dns_servers,
            } => Ok(Self::Nexus {
                internal_address,
                lockstep_port,
                external_ips,
                nic,
                external_tls,
                external_dns_servers,
            }),
            OmicronZoneType::OtelCollector { .. } => {
                Err(external::Error::invalid_request(
                    "cannot represent an OpenTelemetry collector zone in this \
                     API version",
                ))
            }
            OmicronZoneType::Oximeter { address } => {
                Ok(Self::Oximeter { address })
            }
        }
    }
}

/// Describes one Omicron-managed zone running on a sled
#[derive(
    Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq, Hash,
)]
pub struct OmicronZoneConfig {
    pub id: OmicronZoneUuid,

    /// The pool on which we'll place this zone's root filesystem.
    ///
    /// Note that the root filesystem is transient -- the sled agent is
    /// permitted to destroy this dataset each time the zone is initialized.
    pub filesystem_pool: Option<ZpoolName>,
    pub zone_type: OmicronZoneType,
    // Use `InstallDataset` if this field is not present in a deserialized
    // blueprint or ledger.
    #[serde(default = "OmicronZoneImageSource::deserialize_default")]
    pub image_source: OmicronZoneImageSource,
}

impl IdOrdItem for OmicronZoneConfig {
    type Key<'a> = OmicronZoneUuid;

    fn key(&self) -> Self::Key<'_> {
        self.id
    }

    id_upcast!();
}

impl From<v55::inventory::OmicronZoneConfig> for OmicronZoneConfig {
    fn from(value: v55::inventory::OmicronZoneConfig) -> Self {
        let v55::inventory::OmicronZoneConfig {
            id,
            filesystem_pool,
            zone_type,
            image_source,
        } = value;

        Self { id, filesystem_pool, zone_type: zone_type.into(), image_source }
    }
}

impl TryFrom<OmicronZoneConfig> for v55::inventory::OmicronZoneConfig {
    type Error = external::Error;

    fn try_from(value: OmicronZoneConfig) -> Result<Self, Self::Error> {
        let OmicronZoneConfig { id, filesystem_pool, zone_type, image_source } =
            value;

        Ok(Self {
            id,
            filesystem_pool,
            zone_type: zone_type.try_into()?,
            image_source,
        })
    }
}

/// Describes the set of Omicron-managed zones running on a sled
#[derive(
    Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq, Hash,
)]
pub struct OmicronZonesConfig {
    /// generation number of this configuration
    ///
    /// This generation number is owned by the control plane (i.e., RSS or
    /// Nexus, depending on whether RSS-to-Nexus handoff has happened).  It
    /// should not be bumped within Sled Agent.
    ///
    /// Sled Agent rejects attempts to set the configuration to a generation
    /// older than the one it's currently running.
    pub generation: Generation,

    /// list of running zones
    pub zones: Vec<OmicronZoneConfig>,
}

impl From<v55::inventory::OmicronZonesConfig> for OmicronZonesConfig {
    fn from(value: v55::inventory::OmicronZonesConfig) -> Self {
        let v55::inventory::OmicronZonesConfig { generation, zones } = value;

        Self { generation, zones: zones.into_iter().map(Into::into).collect() }
    }
}

/// Describes the set of Reconfigurator-managed configuration elements of a sled
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct OmicronSledConfig {
    pub generation: SledConfigGeneration,
    pub disks: IdOrdMap<OmicronPhysicalDiskConfig>,
    pub datasets: IdOrdMap<DatasetConfig>,
    pub zones: IdOrdMap<OmicronZoneConfig>,
    pub remove_mupdate_override: Option<MupdateOverrideUuid>,
    #[serde(default = "HostPhase2DesiredSlots::current_contents")]
    pub host_phase_2: HostPhase2DesiredSlots,
    // We purposely skip a serde default here to work around some ledger
    // versioning quirks
    pub measurements: BTreeSet<OmicronSingleMeasurement>,
    pub update_disposition: OmicronSledUpdateDisposition,
    pub wicket_ssh_auth: WicketSshAuth,
}

// NOTE: Most trait impls live in the `impls` module of this crate and are only
// implemented for the `latest` version of each type. However,
// `OmicronSledConfig` is special: it's not only used in the sled-agent API
// (which would only require trait impls on `latest`); it's also ledgered to
// disk to support cold boot of the rack. In the ledgering case, we have to be
// able to handle reading older versions, which means all the old versions we
// support also need to implement `Ledgerable`. Therefore, we implement this
// trait for this specific version (and do so for every other version of
// `OmicronSledConfig` too).
impl Ledgerable for OmicronSledConfig {
    fn is_newer_than(&self, other: &Self) -> bool {
        self.generation > other.generation
    }

    fn generation_bump(&mut self) {
        // DO NOTHING!
        //
        // Generation bumps must only ever come from nexus and will be encoded
        // in the struct itself
    }
}

impl From<v67::inventory::OmicronSledConfig> for OmicronSledConfig {
    fn from(value: v67::inventory::OmicronSledConfig) -> Self {
        let v67::inventory::OmicronSledConfig {
            generation,
            disks,
            datasets,
            zones,
            remove_mupdate_override,
            host_phase_2,
            measurements,
            update_disposition,
            wicket_ssh_auth,
        } = value;

        Self {
            generation,
            disks,
            datasets,
            zones: zones.into_iter().map(Into::into).collect(),
            remove_mupdate_override,
            host_phase_2,
            measurements,
            update_disposition,
            wicket_ssh_auth,
        }
    }
}

impl TryFrom<OmicronSledConfig> for v67::inventory::OmicronSledConfig {
    type Error = external::Error;

    fn try_from(value: OmicronSledConfig) -> Result<Self, Self::Error> {
        let OmicronSledConfig {
            generation,
            disks,
            datasets,
            zones,
            remove_mupdate_override,
            host_phase_2,
            measurements,
            update_disposition,
            wicket_ssh_auth,
        } = value;

        Ok(Self {
            generation,
            disks,
            datasets,
            zones: zones
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            remove_mupdate_override,
            host_phase_2,
            measurements,
            update_disposition,
            wicket_ssh_auth,
        })
    }
}

/// Describes the last attempt made by the sled-agent-config-reconciler to
/// reconcile the current sled config against the actual state of the sled.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct ConfigReconcilerInventory {
    pub last_reconciled_config: OmicronSledConfig,
    pub external_disks:
        BTreeMap<PhysicalDiskUuid, ConfigReconcilerInventoryResult>,
    pub datasets: BTreeMap<DatasetUuid, ConfigReconcilerInventoryResult>,
    pub orphaned_datasets: IdOrdMap<OrphanedDataset>,
    pub zones: BTreeMap<OmicronZoneUuid, ConfigReconcilerInventoryResult>,
    pub boot_partitions: BootPartitionContents,
    /// The result of removing the mupdate override file on disk.
    ///
    /// `None` if `remove_mupdate_override` was not provided in the sled config.
    pub remove_mupdate_override: Option<RemoveMupdateOverrideInventory>,
}

impl TryFrom<ConfigReconcilerInventory>
    for v67::inventory::ConfigReconcilerInventory
{
    type Error = external::Error;

    fn try_from(value: ConfigReconcilerInventory) -> Result<Self, Self::Error> {
        let ConfigReconcilerInventory {
            last_reconciled_config,
            external_disks,
            datasets,
            orphaned_datasets,
            zones,
            boot_partitions,
            remove_mupdate_override,
        } = value;

        Ok(Self {
            last_reconciled_config: last_reconciled_config.try_into()?,
            external_disks,
            datasets,
            orphaned_datasets,
            zones,
            boot_partitions,
            remove_mupdate_override,
        })
    }
}

/// Status of the sled-agent-config-reconciler task.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ConfigReconcilerInventoryStatus {
    /// The reconciler task has not yet run for the first time since sled-agent
    /// started.
    NotYetRun,
    /// The reconciler task is actively running.
    Running {
        config: Box<OmicronSledConfig>,
        started_at: DateTime<Utc>,
        running_for: Duration,
    },
    /// The reconciler task is currently idle, but previously did complete a
    /// reconciliation attempt.
    ///
    /// This variant does not include the `OmicronSledConfig` used in the last
    /// attempt, because that's always available via
    /// [`ConfigReconcilerInventory::last_reconciled_config`].
    Idle { completed_at: DateTime<Utc>, ran_for: Duration },
}

impl TryFrom<ConfigReconcilerInventoryStatus>
    for v67::inventory::ConfigReconcilerInventoryStatus
{
    type Error = external::Error;

    fn try_from(
        value: ConfigReconcilerInventoryStatus,
    ) -> Result<Self, Self::Error> {
        match value {
            ConfigReconcilerInventoryStatus::NotYetRun => Ok(Self::NotYetRun),
            ConfigReconcilerInventoryStatus::Running {
                config,
                started_at,
                running_for,
            } => Ok(Self::Running {
                config: Box::new((*config).try_into()?),
                started_at,
                running_for,
            }),
            ConfigReconcilerInventoryStatus::Idle { completed_at, ran_for } => {
                Ok(Self::Idle { completed_at, ran_for })
            }
        }
    }
}

/// Identity and basic status information about this sled agent
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
pub struct Inventory {
    pub sled_id: SledUuid,
    pub sled_agent_address: SocketAddrV6,
    pub sled_role: SledRole,
    pub baseboard_id: BaseboardId,
    pub rack_id: RackUuid,
    pub usable_hardware_threads: u32,
    pub usable_physical_ram: ByteCount,
    pub cpu_family: SledCpuFamily,
    pub reservoir_size: ByteCount,
    pub disks: Vec<InventoryDisk>,
    pub zpools: Vec<InventoryZpool>,
    pub datasets: Vec<InventoryDataset>,
    pub ledgered_sled_config: Option<OmicronSledConfig>,
    pub reconciler_status: ConfigReconcilerInventoryStatus,
    pub last_reconciliation: Option<ConfigReconcilerInventory>,
    pub instance_manager_status: InstanceManagerStatus,
    pub file_source_resolver: OmicronFileSourceResolverInventory,
    pub smf_services_enabled_not_online: SvcsEnabledNotOnlineResult,
    pub reference_measurements: IdOrdMap<SingleMeasurementInventory>,
    #[serde(with = "snake_case_result")]
    #[schemars(
        schema_with = "SnakeCaseResult::<FmdInventory, FmdInventoryError>::json_schema"
    )]
    pub fmd: Result<FmdInventory, FmdInventoryError>,
    pub wicket_ssh_auth_status: WicketSshAuthStatus,
}

impl TryFrom<Inventory> for v67::inventory::Inventory {
    type Error = external::Error;

    fn try_from(value: Inventory) -> Result<Self, Self::Error> {
        let Inventory {
            sled_id,
            sled_agent_address,
            sled_role,
            baseboard_id,
            rack_id,
            usable_hardware_threads,
            usable_physical_ram,
            cpu_family,
            reservoir_size,
            disks,
            zpools,
            datasets,
            ledgered_sled_config,
            reconciler_status,
            last_reconciliation,
            instance_manager_status,
            file_source_resolver,
            smf_services_enabled_not_online,
            reference_measurements,
            fmd,
            wicket_ssh_auth_status,
        } = value;

        Ok(Self {
            sled_id,
            sled_agent_address,
            sled_role,
            baseboard_id,
            rack_id,
            usable_hardware_threads,
            usable_physical_ram,
            cpu_family,
            reservoir_size,
            disks,
            zpools,
            datasets,
            ledgered_sled_config: ledgered_sled_config
                .map(TryInto::try_into)
                .transpose()?,
            reconciler_status: reconciler_status.try_into()?,
            last_reconciliation: last_reconciliation
                .map(TryInto::try_into)
                .transpose()?,
            instance_manager_status,
            file_source_resolver,
            smf_services_enabled_not_online,
            reference_measurements,
            fmd,
            wicket_ssh_auth_status,
        })
    }
}
