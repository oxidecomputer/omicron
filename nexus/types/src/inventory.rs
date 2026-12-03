// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Types representing collection of hardware/software inventory
//!
//! This lives in nexus/types because it's used by both nexus/db-model and
//! nexus/inventory.  (It could as well just live in nexus/db-model, but
//! nexus/inventory does not currently know about nexus/db-model and it's
//! convenient to separate these concerns.)

use crate::external_api::multirack::UnadoptedRack;
use crate::external_api::multirack::UnadoptedSled;
use crate::external_api::physical_disk::PhysicalDiskKind;
use chrono::DateTime;
use chrono::Utc;
use clickhouse_admin_types::keeper::ClickhouseKeeperClusterMembership;
use daft::Diffable;
pub use gateway_types::component::PowerState;
pub use gateway_types::component::SpComponentPresence;
pub use gateway_types::component::SpType;
pub use gateway_types::rot::RotImageError;
pub use gateway_types::rot::RotSlot;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use illumos_utils::zone::PROPOLIS_ZONE_PREFIX;
use omicron_common::address::Ipv6Subnet;
use omicron_common::address::{RACK_PREFIX_LENGTH, SLED_PREFIX_LENGTH};
use omicron_common::api::external::ByteCount;
pub use omicron_common::zpool_name::ZpoolName;
use omicron_uuid_kinds::CollectionUuid;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use sled_agent_types::disk::M2Slot;
use sled_agent_types::inventory::WicketSshAuthStatus;
use sled_agent_types_versions::latest::disk::DiskIdentity;
use sled_agent_types_versions::latest::inventory::ConfigReconcilerInventory;
use sled_agent_types_versions::latest::inventory::ConfigReconcilerInventoryResult;
use sled_agent_types_versions::latest::inventory::ConfigReconcilerInventoryStatus;
use sled_agent_types_versions::latest::inventory::FmdInventory;
use sled_agent_types_versions::latest::inventory::FmdInventoryError;
use sled_agent_types_versions::latest::inventory::InstanceManagerStatus;
use sled_agent_types_versions::latest::inventory::InventoryDataset;
use sled_agent_types_versions::latest::inventory::InventoryDisk;
use sled_agent_types_versions::latest::inventory::InventoryZpool;
use sled_agent_types_versions::latest::inventory::NvmeHealth;
use sled_agent_types_versions::latest::inventory::NvmeHealthError;
use sled_agent_types_versions::latest::inventory::NvmeHealthErrorKind;
use sled_agent_types_versions::latest::inventory::OmicronFileSourceResolverInventory;
use sled_agent_types_versions::latest::inventory::OmicronSledConfig;
use sled_agent_types_versions::latest::inventory::OmicronZoneConfig;
use sled_agent_types_versions::latest::inventory::SingleMeasurementInventory;
use sled_agent_types_versions::latest::inventory::SledCpuFamily;
use sled_agent_types_versions::latest::inventory::SledRole;
use sled_agent_types_versions::latest::inventory::SvcsEnabledNotOnlineResult;
pub use sled_agent_types_versions::latest::inventory::ZpoolHealth;
use sled_agent_types_versions::latest::multirack::SledAgentStartState;
use sled_hardware_types::BaseboardId;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::net::Ipv6Addr;
use std::net::SocketAddrV6;
use std::sync::Arc;
use strum::EnumIter;
use thiserror::Error;
use tufaceous_artifact::ArtifactHash;
use tufaceous_artifact::ArtifactVersion;

mod display;

pub use display::*;

/// Results of collecting hardware/software inventory from various Omicron
/// components
///
/// This type is structured so that it's both easy to collect and easy to insert
/// into the database.  This means items that are represented with separate
/// database tables (like service processors and roots of trust) are represented
/// with separate records, even though they might come from the same source
/// (in this case, a single MGS request).
///
/// We make heavy use of maps, sets, and Arcs here because some of these objects
/// are pointed-to by many other objects in the same Collection.  This approach
/// ensures clear ownership.  It also reflects how things will wind up in the
/// database.
///
/// See the documentation in the database schema for more background.
#[serde_as]
#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct Collection {
    /// unique identifier for this collection
    pub id: CollectionUuid,
    /// errors encountered during collection
    pub errors: Vec<String>,
    /// time the collection started
    pub time_started: DateTime<Utc>,
    /// time the collection eneded
    pub time_done: DateTime<Utc>,
    /// name of the agent doing the collecting (generally, this Nexus's uuid)
    pub collector: String,

    /// unique baseboard ids that were found in this collection
    ///
    /// In practice, these will be inserted into the `hw_baseboard_id` table.
    pub baseboards: BTreeSet<Arc<BaseboardId>>,
    /// unique caboose contents that were found in this collection
    ///
    /// In practice, these will be inserted into the `sw_caboose` table.
    pub cabooses: BTreeSet<Arc<Caboose>>,
    /// unique root of trust page contents that were found in this collection
    ///
    /// In practice, these will be inserted into the `sw_root_of_trust_page`
    /// table.
    pub rot_pages: BTreeSet<Arc<RotPage>>,

    /// all service processors, keyed by baseboard id
    ///
    /// In practice, these will be inserted into the `inv_service_processor`
    /// table.
    #[serde_as(as = "Vec<(_, _)>")]
    pub sps: BTreeMap<Arc<BaseboardId>, ServiceProcessor>,
    /// all host phase 1 active slots, keyed by baseboard id
    ///
    /// In practice, these will be inserted into the
    /// `inv_host_phase_1_active_slot` table.
    #[serde_as(as = "Vec<(_, _)>")]
    pub host_phase_1_active_slots:
        BTreeMap<Arc<BaseboardId>, HostPhase1ActiveSlot>,
    /// all host phase 1 flash hashes, keyed first by the phase 1 slot, then the
    /// baseboard id of the sled where they were found
    ///
    /// In practice, these will be inserted into the
    /// `inv_host_phase_1_flash_hash` table.
    #[serde_as(as = "BTreeMap<_, Vec<(_, _)>>")]
    pub host_phase_1_flash_hashes:
        BTreeMap<M2Slot, BTreeMap<Arc<BaseboardId>, HostPhase1FlashHash>>,
    /// all roots of trust, keyed by baseboard id
    ///
    /// In practice, these will be inserted into the `inv_root_of_trust` table.
    #[serde_as(as = "Vec<(_, _)>")]
    pub rots: BTreeMap<Arc<BaseboardId>, RotState>,
    /// all caboose contents found, keyed first by the kind of caboose
    /// (`CabooseWhich`), then the baseboard id of the sled where they were
    /// found
    ///
    /// In practice, these will be inserted into the `inv_caboose` table.
    #[serde_as(as = "BTreeMap<_, Vec<(_, _)>>")]
    pub cabooses_found:
        BTreeMap<CabooseWhich, BTreeMap<Arc<BaseboardId>, CabooseFound>>,
    /// all root of trust page contents found, keyed first by the kind of page
    /// (`RotPageWhich`), then the baseboard id of the sled where they were
    /// found
    ///
    /// In practice, these will be inserted into the `inv_root_of_trust_page`
    /// table.
    #[serde_as(as = "BTreeMap<_, Vec<(_, _)>>")]
    pub rot_pages_found:
        BTreeMap<RotPageWhich, BTreeMap<Arc<BaseboardId>, RotPageFound>>,

    /// all power shelf PSUs found, keyed by rack ID and PSC slot.
    ///
    /// In practice, these will be inserted into the `inv_power_shelf_psu` table.
    pub power_shelves: IdOrdMap<PowerShelf>,

    /// Sled Agent information, by *sled* id
    pub sled_agents: IdOrdMap<SledAgent>,

    /// Other racks we've discovered via DDM that are not *necessarily* part of
    /// the multirack cluster yet.
    ///
    /// This field includes info on both racks and sleds in those racks. Entries
    /// are not immediately cleared when the racks and sleds are adopted into
    /// the cluster, so code that makes use of this data must also consult the
    /// `rack` and `sled` tables to find out what has already been adopted.
    pub discovered_racks: IdOrdMap<DiscoveredRack>,

    /// The raft configuration (cluster membership) of the clickhouse keeper
    /// cluster as returned from each available keeper via `clickhouse-admin` in
    /// the `ClickhouseKeeper` zone
    ///
    /// Each clickhouse keeper is uniquely identified by its `KeeperId`
    /// and deployed to a separate omicron zone. The uniqueness of IDs and
    /// deployments is guaranteed by the reconfigurator. DNS is used to find
    /// `clickhouse-admin-keeper` servers running in the same zone as keepers
    /// and retrieve their local knowledge of the raft cluster. Each keeper
    /// reports its own unique ID along with its membership information. We use
    /// this information to decide upon the most up to date state (which will
    /// eventually be reflected to other keepers), so that we can choose how to
    /// reconfigure our keeper cluster if needed.
    ///
    /// All this data is directly reported from the `clickhouse-keeper-admin`
    /// servers in this format. While we could also cache the zone ID
    /// in the `ClickhouseKeeper` zones, return that along with the
    /// `ClickhouseKeeperClusterMembership`,  and map by zone ID here, the
    /// information would be superfluous. It would be filtered out by the
    /// reconfigurator planner downstream. It is not necessary for the planners
    /// to use this since the blueprints already contain the zone ID/ KeeperId
    /// mappings and guarantee unique pairs.
    pub clickhouse_keeper_cluster_membership:
        BTreeSet<ClickhouseKeeperClusterMembership>,

    /// The status of our cockroachdb cluster, keyed by node identifier
    pub cockroach_status:
        BTreeMap<cockroach_admin_types::node::InternalNodeId, CockroachStatus>,

    /// The status of time synchronization
    pub ntp_timesync: IdOrdMap<TimeSync>,
    /// The generation status of internal DNS servers
    pub internal_dns_generation_status: IdOrdMap<InternalDnsGenerationStatus>,
}

/// Returns whether `zone_name` names a Propolis zone.
///
/// Propolis zones come and go with their VMMs, so SMF services in them are
/// excluded when judging sled health from
/// [`SledAgent::smf_services_enabled_not_online`].
///
/// This matches on the zone name prefix. If that prefix ever changed without
/// [`PROPOLIS_ZONE_PREFIX`] following, Propolis services would be reported as
/// false positives.
pub fn is_propolis_zone(zone_name: &str) -> bool {
    zone_name.starts_with(PROPOLIS_ZONE_PREFIX)
}

impl Collection {
    pub fn host_phase_1_active_slot_for(
        &self,
        baseboard_id: &BaseboardId,
    ) -> Option<&HostPhase1ActiveSlot> {
        self.host_phase_1_active_slots.get(baseboard_id)
    }

    pub fn host_phase_1_flash_hash_for(
        &self,
        slot: M2Slot,
        baseboard_id: &BaseboardId,
    ) -> Option<&HostPhase1FlashHash> {
        self.host_phase_1_flash_hashes
            .get(&slot)
            .and_then(|by_bb| by_bb.get(baseboard_id))
    }

    pub fn caboose_for(
        &self,
        which: CabooseWhich,
        baseboard_id: &BaseboardId,
    ) -> Option<&CabooseFound> {
        self.cabooses_found
            .get(&which)
            .and_then(|by_bb| by_bb.get(baseboard_id))
    }

    pub fn rot_state_for(
        &self,
        baseboard_id: &BaseboardId,
    ) -> Option<&RotState> {
        self.rots.get(baseboard_id)
    }

    pub fn rot_page_for(
        &self,
        which: RotPageWhich,
        baseboard_id: &BaseboardId,
    ) -> Option<&RotPageFound> {
        self.rot_pages_found
            .get(&which)
            .and_then(|by_bb| by_bb.get(baseboard_id))
    }

    /// Returns the SP on `baseboard_id`
    pub fn sp_for(
        &self,
        baseboard_id: &BaseboardId,
    ) -> Result<&ServiceProcessor, NotInInventory> {
        self.sps.get(baseboard_id).ok_or(NotInInventory(InventoryItem::Sp))
    }

    /// Returns caboose `which` on `baseboard_id`, along with the version that
    /// it contains
    pub fn caboose_with_version_for(
        &self,
        which: CabooseWhich,
        baseboard_id: &BaseboardId,
    ) -> Result<CabooseWithVersion<'_>, CabooseVersionError> {
        let Some(found) = self.caboose_for(which, baseboard_id) else {
            return Err(CabooseVersionError::NotInInventory(which));
        };
        let version = found.caboose.version.parse().map_err(|err| {
            CabooseVersionError::Parse {
                caboose: which,
                err: InlineErrorChain::new(&err).to_string(),
            }
        })?;
        Ok(CabooseWithVersion { caboose: &found.caboose, version })
    }

    /// Returns the caboose for the active SP image (slot 0) on
    /// `baseboard_id`, along with the version that it contains
    pub fn active_sp_caboose_for(
        &self,
        baseboard_id: &BaseboardId,
    ) -> Result<CabooseWithVersion<'_>, CabooseVersionError> {
        self.caboose_with_version_for(CabooseWhich::SpSlot0, baseboard_id)
    }

    /// Returns the caboose for the active RoT bootloader image (stage0) on
    /// `baseboard_id`, along with the version that it contains
    pub fn active_rot_bootloader_caboose_for(
        &self,
        baseboard_id: &BaseboardId,
    ) -> Result<CabooseWithVersion<'_>, CabooseVersionError> {
        self.caboose_with_version_for(CabooseWhich::Stage0, baseboard_id)
    }

    /// Returns the hash of the active host phase 1 image on `baseboard_id`
    pub fn active_host_phase_1_hash_for(
        &self,
        baseboard_id: &BaseboardId,
    ) -> Result<ArtifactHash, NotInInventory> {
        let Some(active_slot) =
            self.host_phase_1_active_slot_for(baseboard_id).map(|s| s.slot)
        else {
            return Err(NotInInventory(InventoryItem::HostPhase1ActiveSlot));
        };
        self.host_phase_1_flash_hash_for(active_slot, baseboard_id)
            .map(|h| h.hash)
            .ok_or(NotInInventory(InventoryItem::HostPhase1Hash(active_slot)))
    }

    /// Iterate over all the Omicron zones in the sled-agent ledgers of this
    /// collection
    pub fn all_ledgered_omicron_zones(
        &self,
    ) -> impl Iterator<Item = &OmicronZoneConfig> {
        self.sled_agents
            .iter()
            .filter_map(|sa| sa.ledgered_sled_config.as_ref())
            .flat_map(|config| config.zones.iter())
    }

    /// Iterate over all the successfully-started Omicron zones (as reported by
    /// each sled-agent's last reconciliation attempt)
    pub fn all_running_omicron_zones(
        &self,
    ) -> impl Iterator<Item = &OmicronZoneConfig> {
        self.sled_agents
            .iter()
            .filter_map(|sa| sa.last_reconciliation.as_ref())
            .flat_map(|reconciliation| reconciliation.running_omicron_zones())
    }

    /// Iterate over all the Omicron zones along with their statuses (as
    /// reported by each sled-agent's last reconciliation attempt)
    pub fn all_reconciled_omicron_zones(
        &self,
    ) -> impl Iterator<Item = (&OmicronZoneConfig, &ConfigReconcilerInventoryResult)>
    {
        self.sled_agents
            .iter()
            .filter_map(|sa| sa.last_reconciliation.as_ref())
            .flat_map(|reconciliation| {
                reconciliation.reconciled_omicron_zones()
            })
    }

    /// Iterate over the sled ids of sleds identified as Scrimlets
    pub fn scrimlets(&self) -> impl Iterator<Item = SledUuid> + '_ {
        self.sled_agents.iter().filter_map(|sa| {
            (sa.sled_role == SledRole::Scrimlet).then_some(sa.sled_id)
        })
    }

    /// Return the latest clickhouse keeper configuration in this collection, if
    /// there is one.
    pub fn latest_clickhouse_keeper_membership(
        &self,
    ) -> Option<ClickhouseKeeperClusterMembership> {
        self.clickhouse_keeper_cluster_membership
            .iter()
            .max_by_key(|membership| membership.leader_committed_log_index)
            .map(|membership| membership.clone())
    }

    /// Return all zpools across all sleds whose health is not `Online`,
    /// grouped by the id of the sled that reported them. Sleds with no
    /// unhealthy zpools are omitted.
    pub fn unhealthy_zpools(&self) -> BTreeMap<SledUuid, Vec<&Zpool>> {
        self.sled_agents
            .iter()
            .filter_map(|sled_agent| {
                let unhealthy: Vec<&Zpool> = sled_agent
                    .zpools
                    .iter()
                    .filter(|z| match z.health {
                        ZpoolHealth::Online => false,
                        ZpoolHealth::Degraded
                        | ZpoolHealth::Faulted
                        | ZpoolHealth::Offline
                        | ZpoolHealth::Removed
                        | ZpoolHealth::Unavailable => true,
                    })
                    .collect();
                if unhealthy.is_empty() {
                    None
                } else {
                    Some((sled_agent.sled_id, unhealthy))
                }
            })
            .collect()
    }

    /// Return per-sled SMF service status for any sled that reports an issue:
    /// either an enabled service not in the `online` state, or a failure to
    /// determine status (`svcs` command error or data unavailable). Sleds
    /// reporting no issues on this dimension are omitted.
    pub fn enabled_smf_services_not_online(
        &self,
    ) -> BTreeMap<SledUuid, &SvcsEnabledNotOnlineResult> {
        self.sled_agents
            .iter()
            .filter_map(|sled_agent| {
                match &sled_agent.smf_services_enabled_not_online {
                    SvcsEnabledNotOnlineResult::SvcsEnabledNotOnline(svcs)
                        if svcs.is_empty() =>
                    {
                        None
                    }
                    SvcsEnabledNotOnlineResult::SvcsEnabledNotOnline(_)
                    | SvcsEnabledNotOnlineResult::SvcsCmdError(_)
                    | SvcsEnabledNotOnlineResult::DataUnavailable => Some((
                        sled_agent.sled_id,
                        &sled_agent.smf_services_enabled_not_online,
                    )),
                }
            })
            .collect()
    }

    /// Return a type which can be used to display a collection in a
    /// human-readable format.
    ///
    /// The return [`CollectionDisplay`] has several knobs that can be tweaked
    /// to display part or all of a collection.
    pub fn display(&self) -> CollectionDisplay<'_> {
        CollectionDisplay::new(self)
    }
}

/// An item about a particular baseboard that was not found in an inventory
/// collection
///
/// This does not identify the baseboard.  Callers generally report it in the
/// context of a particular baseboard already.
///
/// This type is not used in the planner's failure reasons (e.g.,
/// `FailedSpUpdateReason`).  Those are part of the planning report's
/// serialized format, and they have their own variant for each kind of
/// missing item (e.g., `SpNotInInventory`).  A missing caboose is reported
/// with `CabooseVersionError::NotInInventory` instead.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{0} is not in inventory")]
pub struct NotInInventory(pub InventoryItem);

/// Describes an item that inventory collects about a baseboard
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InventoryItem {
    /// the baseboard's SP
    Sp,
    /// the active host phase 1 slot of a sled
    HostPhase1ActiveSlot,
    /// the hash of the contents of a sled's host phase 1 slot
    HostPhase1Hash(M2Slot),
}

impl std::fmt::Display for InventoryItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InventoryItem::Sp => write!(f, "SP"),
            InventoryItem::HostPhase1ActiveSlot => {
                write!(f, "active host phase 1 slot")
            }
            InventoryItem::HostPhase1Hash(slot) => {
                write!(f, "host phase 1 hash for slot {slot:?}")
            }
        }
    }
}

/// A caboose found in inventory, along with the version parsed from it
#[derive(Clone, Debug)]
pub struct CabooseWithVersion<'a> {
    /// the caboose
    pub caboose: &'a Caboose,
    /// the version in the caboose
    pub version: ArtifactVersion,
}

/// Reasons that a version could not be determined from a caboose in
/// inventory
#[derive(
    Clone,
    Debug,
    Error,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Deserialize,
    Serialize,
    JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum CabooseVersionError {
    /// the caboose was not in inventory
    #[error("caboose for {0:?} is not in inventory")]
    NotInInventory(CabooseWhich),
    /// the version in the caboose could not be parsed
    // The parse error is stored as a string so that this type can be
    // serialized as part of a planning report.  That is why the message
    // includes it.
    #[error("version from caboose {caboose:?} could not be parsed: {err}")]
    Parse {
        /// the caboose whose version could not be parsed
        caboose: CabooseWhich,
        /// description of the parse error
        err: String,
    },
}

impl IdOrdItem for Collection {
    type Key<'a> = CollectionUuid;

    fn key(&self) -> Self::Key<'_> {
        self.id
    }

    id_upcast!();
}

/// Caboose contents found during a collection
///
/// These are normalized in the database.  Each distinct `Caboose` is assigned a
/// uuid and shared across many possible collections that reference it.
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct Caboose {
    pub board: String,
    pub git_commit: String,
    pub name: String,
    pub version: String,
    // The sign will generally be present for production RoT and RoT bootloader images.
    // It's currently absent from SP images and could be absent from RoT images as well.
    pub sign: Option<String>,
}

impl From<gateway_client::types::SpComponentCaboose> for Caboose {
    fn from(c: gateway_client::types::SpComponentCaboose) -> Self {
        Caboose {
            board: c.board,
            git_commit: c.git_commit,
            name: c.name,
            version: c.version,
            sign: c.sign,
        }
    }
}

/// Indicates that a particular `Caboose` was found (at a particular time from a
/// particular source, but these are only for debugging)
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct CabooseFound {
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub caboose: Arc<Caboose>,
}

/// Describes a service processor found during collection
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct ServiceProcessor {
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub sp_type: SpType,
    pub sp_slot: u16,

    pub baseboard_revision: u32,
    pub hubris_archive: String,
    pub power_state: PowerState,

    /// The rack in which this service processor was found, as determined by
    /// the rack ID of the MGS instance that reported it.
    pub rack_id: RackUuid,
}

/// Describes a power shelf, as reported by its power shelf controller.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct PowerShelf {
    /// The baseboard identity of the power shelf controller.
    pub psc_baseboard_id: Arc<BaseboardId>,

    /// The ID of the rack containing this power shelf.
    ///
    /// This, along with the slot number, is determined based on the PSC record
    /// with the provided `psc_baseboard_id`. they are duplicated here since
    /// they are used as the key to look up the power shelf.
    pub rack_id: RackUuid,

    /// Which power shelf (0 or 1) this is.
    ///
    /// This, along with the rack ID, is determined based on the PSC record
    /// with the provided `psc_baseboard_id`. they are duplicated here since
    /// they are used as the key to look up the power shelf.
    pub slot: u16,

    /// PSU slots reported by the power shelf controller.
    pub psus: IdOrdMap<Psu>,
}

impl IdOrdItem for PowerShelf {
    type Key<'a> = (&'a RackUuid, u16);

    fn key(&self) -> Self::Key<'_> {
        (&self.rack_id, self.slot)
    }

    id_upcast!();
}

/// Identifies a PSU's slot in a power shelf.
#[derive(
    Clone,
    Copy,
    Debug,
    Ord,
    Eq,
    PartialOrd,
    PartialEq,
    Hash,
    strum::EnumString,
    strum::Display,
    strum::IntoStaticStr,
    strum::VariantArray,
    strum::FromRepr,
    serde_with::DeserializeFromStr,
    serde_with::SerializeDisplay,
)]
#[strum(serialize_all = "UPPERCASE")]
#[repr(u8)]
pub enum PsuSlot {
    Psu0 = 0,
    Psu1 = 1,
    Psu2 = 2,
    Psu3 = 3,
    Psu4 = 4,
    Psu5 = 5,
}

impl PsuSlot {
    pub const ALL: &[Self] = <Self as strum::VariantArray>::VARIANTS;

    /// Returns the SP component ID for the PSU in this slot.
    pub fn as_component_id(&self) -> &'static str {
        <&'static str>::from(self)
    }
}

/// Describes a power supply unit (PSU) observed in a power shelf.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct Psu {
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub slot: PsuSlot,
    /// The Hubris device type string in the SP's inventory. This identifies
    /// which Hubris driver is used to communicate with the PSU, and is a
    /// property of the SP's Hubris image, not a value reported by the PSU
    /// itself.
    ///
    /// For the model number reported by the PSU, use [`PsuIdentity::mfr_model`]
    /// instead.
    pub hubris_device_type: String,
    /// Data describing the state of the PSU, or `None` if the SP reported that
    /// no PSU is present in this slot.
    pub state: Option<PsuState>,
}

impl Psu {
    /// Returns the presence of this PSU, as reported by the SP.
    pub fn presence(&self) -> SpComponentPresence {
        match &self.state {
            None => SpComponentPresence::NotPresent,
            Some(state) => state.status.into(),
        }
    }

    /// Returns the result of reading this PSU's identity, or
    /// [`PsuIdentityResult::NotPresent`] if the SP indicated that no PSU is
    /// present in this slot.
    pub fn identity(&self) -> PsuIdentityResult<'_> {
        match self.state {
            None => PsuIdentityResult::NotPresent,
            Some(PsuState { identity: Ok(ref identity), .. }) => {
                PsuIdentityResult::Present(identity)
            }
            Some(PsuState { identity: Err(ref error), .. }) => {
                PsuIdentityResult::Error(error)
            }
        }
    }

    /// Parses the [`PsuFirmwareRevisions`] from this PSU's VPD identity, if a
    /// PSU is present in this slot.
    ///
    /// # Returns
    ///
    /// - [`None`] if no PSU is present in this slot.
    /// - [`Some`]`(`[`Ok`]`(`[`PsuFirmwareRevisions`]`))` if the `MFR_REVISION`
    ///   string was read sucessfully and the firmware revisions could be
    ///   parsed.
    /// - [`Some`]`(`[`Err`]`(`[`anyhow::Error`]`))` if they could not, either
    ///   because the PSU's `MFR_REVISION` was not read successfully, or because
    ///   it did not contain a valid muRata firmware revision string.
    pub fn firmware_revs(
        &self,
    ) -> Option<Result<PsuFirmwareRevisions<'_>, anyhow::Error>> {
        match self.identity() {
            PsuIdentityResult::NotPresent => None,
            PsuIdentityResult::Present(identity) => {
                Some(identity.firmware_revs())
            }
            PsuIdentityResult::Error(err) => Some(Err(anyhow::anyhow!(
                "no MFR_REVISION was read from this PSU: {err}"
            ))),
        }
    }
}

impl IdOrdItem for Psu {
    type Key<'a> = PsuSlot;

    fn key(&self) -> Self::Key<'_> {
        self.slot
    }

    id_upcast!();
}

/// The SP-reported status of a PSU slot which was not reported as empty.
///
/// This is [`SpComponentPresence`] without
/// [`NotPresent`](SpComponentPresence::NotPresent), which is represented by
/// [`Psu::state`] being `None`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum PsuStatus {
    /// The SP reports that the PSU is present.
    Present,
    /// The SP reports that the PSU is present but in a failed or faulty state.
    Failed,
    /// The SP was unable to determine whether a PSU is present.
    PresenceUnavailable,
    /// The SP's attempt to determine whether a PSU is present timed out.
    PresenceTimeout,
    /// The SP encountered an error while determining whether a PSU is present.
    PresenceError,
}

impl PsuStatus {
    /// Converts an SP-reported component presence into a `PsuStatus`.
    ///
    /// Returns `None` if the presence is
    /// [`NotPresent`](SpComponentPresence::NotPresent).
    pub fn from_presence(presence: SpComponentPresence) -> Option<Self> {
        match presence {
            SpComponentPresence::NotPresent => None,
            SpComponentPresence::Present => Some(Self::Present),
            SpComponentPresence::Failed => Some(Self::Failed),
            SpComponentPresence::Unavailable => Some(Self::PresenceUnavailable),
            SpComponentPresence::Timeout => Some(Self::PresenceTimeout),
            SpComponentPresence::Error => Some(Self::PresenceError),
        }
    }
}

impl From<PsuStatus> for SpComponentPresence {
    fn from(status: PsuStatus) -> Self {
        match status {
            PsuStatus::Present => Self::Present,
            PsuStatus::Failed => Self::Failed,
            PsuStatus::PresenceUnavailable => Self::Unavailable,
            PsuStatus::PresenceTimeout => Self::Timeout,
            PsuStatus::PresenceError => Self::Error,
        }
    }
}

/// The state of a PSU slot which the SP did not report as empty.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct PsuState {
    /// The SP-reported status of this PSU.
    pub status: PsuStatus,
    /// The PSU's PMBus identity, or an error describing why it could not be
    /// read.
    pub identity: Result<PsuIdentity, String>,
}

/// Values returned by [`Psu::identity`].
#[derive(Copy, Clone, Debug, Eq, PartialOrd, PartialEq)]
pub enum PsuIdentityResult<'psu> {
    /// The VPD identity of the PSU was not read because no PSU was present in
    /// this slot.
    NotPresent,
    /// The VPD identity of the PSU was successfully read.
    Present(&'psu PsuIdentity),
    /// The PSU was not determined to be not present, but an error occurred
    /// while reading its VPD identity.
    Error(&'psu str),
}

impl<'psu> PsuIdentityResult<'psu> {
    /// Returns [`Some`]`(`[`PsuIdentity`]`)` if the PSU was present and its VPD
    /// identity was read successfully, or [`None`] if no PSU was present or an
    /// error occurred while reading its VPD identity.
    pub fn ok(self) -> Option<&'psu PsuIdentity> {
        match self {
            PsuIdentityResult::Present(identity) => Some(identity),
            _ => None,
        }
    }

    pub fn is_present(&self) -> bool {
        matches!(self, PsuIdentityResult::Present(_))
    }

    pub fn is_error(&self) -> bool {
        matches!(self, PsuIdentityResult::Error(_))
    }

    pub fn is_not_present(&self) -> bool {
        matches!(self, PsuIdentityResult::NotPresent)
    }
}

/// The identity of a muRata PSU in the power shelf, as reported over PMBus.
///
/// The combination of `mfr_model` and `mfr_serial` identifies the PSU.
#[derive(Clone, Debug, Eq, PartialOrd, PartialEq, Deserialize, Serialize)]
pub struct PsuIdentity {
    /// `MFR_ID` (PMBus command 0x99).
    pub mfr_id: String,
    /// `MFR_MODEL` (PMBus command 0x9A).
    pub mfr_model: String,
    /// `MFR_REVISION` (PMBus command 0x9B).
    ///
    /// Note that muRata uses this command to represent the *firmware revision*
    /// of the PSU, rather than a hardware revision.
    pub mfr_revision: String,
    /// `MFR_LOCATION` (PMBus command 0x9C).
    pub mfr_location: String,
    /// `MFR_DATE` (PMBus command 0x9D).
    pub mfr_date: String,
    /// `MFR_SERIAL` (PMBus command 0x9E).
    pub mfr_serial: String,
}

impl PsuIdentity {
    /// Attempt to parse this PSU's [firmware revision
    /// numbers](PsuFirmwareRevisions) from its [`PsuIdentity::mfr_revision`]
    /// string.
    pub fn firmware_revs(
        &self,
    ) -> Result<PsuFirmwareRevisions<'_>, anyhow::Error> {
        PsuFirmwareRevisions::try_from(self.mfr_revision.as_str())
    }
}

/// The firmware revisions of a muRata PSU.
///
/// These are parsed from the PSU's [`PsuIdentity::mfr_revision`].
#[derive(Clone, Debug, Eq, PartialOrd, PartialEq, Deserialize, Serialize)]
pub struct PsuFirmwareRevisions<'rev> {
    /// The firmware revision on the primary MCU (AC input side).
    pub primary: &'rev str,
    /// The firmware revision on the secondary MCU (DC output side).
    pub secondary: &'rev str,
}

impl<'rev> TryFrom<&'rev str> for PsuFirmwareRevisions<'rev> {
    type Error = anyhow::Error;

    fn try_from(s: &'rev str) -> Result<Self, Self::Error> {
        // Per muRata's documentation in ACAN-114 and ACAN-157, the response to
        // the PMBus `MFR_REVISION` command is expected to be of the format:
        //
        //     XXXX-YYYY-0000
        //
        // Where XXXX is the firmware revision on the primary MCU (AC input
        // side) and YYYY is the firmware revision on the secondary MCU (DC
        // output side). See also:
        // https://github.com/oxidecomputer/hubris/blob/929f0d3709025c33cd3ad51c09df6c2fbb55047d/drv/i2c-devices/src/mwocp6x.rs#L202-L209
        let cx = format_args!(
            "failed to parse firmware revisions from MFR_REVISION {s:?}:"
        );

        let mut parts = s.split("-");
        let primary = parts
            .next()
            .ok_or_else(|| anyhow::anyhow!("{cx} missing primary revision"))?;
        anyhow::ensure!(
            primary.len() == 4,
            "{cx} expected primary MCU firmware revision to be 4 characters, \
             but found: {primary:?}"
        );
        let secondary = parts.next().ok_or_else(|| {
            anyhow::anyhow!("{cx} missing secondary revision")
        })?;
        anyhow::ensure!(
            secondary.len() == 4,
            "{cx} expected secondary MCU firmware revision to be 4 characters, \
             but found: {secondary:?}"
        );
        let zeroes = parts.next().ok_or_else(|| {
            anyhow::anyhow!("{cx} expected firmware revision to end with 0000")
        })?;
        anyhow::ensure!(
            zeroes == "0000",
            "{cx} expected \"0000\" but found: {zeroes:?}"
        );
        let rest = parts.collect::<Vec<_>>();
        anyhow::ensure!(
            rest.is_empty(),
            "{cx} expected firmware revision to end after \"0000\", but found \
             trailing {:?}",
            rest.join("-"),
        );
        Ok(Self { primary, secondary })
    }
}

/// Describes the root of trust state found (from a service processor) during
/// collection
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct RotState {
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub active_slot: RotSlot,
    pub persistent_boot_preference: RotSlot,
    pub pending_persistent_boot_preference: Option<RotSlot>,
    pub transient_boot_preference: Option<RotSlot>,
    pub slot_a_sha3_256_digest: Option<String>,
    pub slot_b_sha3_256_digest: Option<String>,
    pub stage0_digest: Option<String>,
    pub stage0next_digest: Option<String>,

    pub slot_a_error: Option<RotImageError>,
    pub slot_b_error: Option<RotImageError>,
    pub stage0_error: Option<RotImageError>,
    pub stage0next_error: Option<RotImageError>,
}

/// Describes a host phase 1 flash active slot found from a service processor
/// during collection
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct HostPhase1ActiveSlot {
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub slot: M2Slot,
}

/// Describes a host phase 1 flash hash found from a service processor
/// during collection
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct HostPhase1FlashHash {
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub slot: M2Slot,
    pub hash: ArtifactHash,
}

/// Describes which caboose this is (which component, which slot)
#[derive(
    Clone,
    Copy,
    Debug,
    EnumIter,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Deserialize,
    Serialize,
    JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum CabooseWhich {
    SpSlot0,
    SpSlot1,
    RotSlotA,
    RotSlotB,
    Stage0,
    Stage0Next,
}

impl CabooseWhich {
    pub fn toggled_slot(&self) -> Self {
        match self {
            CabooseWhich::RotSlotA => CabooseWhich::RotSlotB,
            CabooseWhich::RotSlotB => CabooseWhich::RotSlotA,
            CabooseWhich::SpSlot0 => CabooseWhich::SpSlot1,
            CabooseWhich::SpSlot1 => CabooseWhich::SpSlot0,
            CabooseWhich::Stage0 => CabooseWhich::Stage0Next,
            CabooseWhich::Stage0Next => CabooseWhich::Stage0,
        }
    }

    pub fn from_rot_slot(slot: RotSlot) -> Self {
        match slot {
            RotSlot::A => CabooseWhich::RotSlotA,
            RotSlot::B => CabooseWhich::RotSlotB,
        }
    }
}

/// Root of trust page contents found during a collection
///
/// These are normalized in the database.  Each distinct `RotPage` is assigned a
/// uuid and shared across many possible collections that reference it.
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct RotPage {
    pub data_base64: String,
}

/// Indicates that a particular `RotPage` was found (at a particular time from a
/// particular source, but these are only for debugging)
#[derive(
    Clone, Debug, Ord, Eq, PartialOrd, PartialEq, Deserialize, Serialize,
)]
pub struct RotPageFound {
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub page: Arc<RotPage>,
}

/// Describes which root of trust page this is
#[derive(
    Clone,
    Copy,
    Debug,
    EnumIter,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Deserialize,
    Serialize,
)]
pub enum RotPageWhich {
    Cmpa,
    CfpaActive,
    CfpaInactive,
    CfpaScratch,
}

/// Trait to convert between the two MGS root of trust page types and a tuple of
/// `([RotPageWhich], [RotPage])`.
///
/// This cannot use the standard `From` trait due to orphan rules: we do not own
/// the `gateway_client` type, and tuples are always considered foreign.
pub trait IntoRotPage {
    fn into_rot_page(self) -> (RotPageWhich, RotPage);
}

impl IntoRotPage for gateway_client::types::RotCmpa {
    fn into_rot_page(self) -> (RotPageWhich, RotPage) {
        (RotPageWhich::Cmpa, RotPage { data_base64: self.base64_data })
    }
}

impl IntoRotPage for gateway_client::types::RotCfpa {
    fn into_rot_page(self) -> (RotPageWhich, RotPage) {
        use gateway_client::types::RotCfpaSlot;
        let which = match self.slot {
            RotCfpaSlot::Active => RotPageWhich::CfpaActive,
            RotCfpaSlot::Inactive => RotPageWhich::CfpaInactive,
            RotCfpaSlot::Scratch => RotPageWhich::CfpaScratch,
        };
        (which, RotPage { data_base64: self.base64_data })
    }
}

/// Firmware reported for a physical NVMe disk.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct NvmeFirmware {
    pub active_slot: u8,
    pub next_active_slot: Option<u8>,
    pub number_of_slots: u8,
    pub slot1_is_read_only: bool,
    pub slot_firmware_versions: Vec<Option<String>>,
}

/// Firmware reported by sled agent for a particular disk format.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum PhysicalDiskFirmware {
    Unknown,
    Nvme(NvmeFirmware),
}

/// A physical disk reported by a sled agent.
///
/// This identifies that a physical disk appears in a Sled.
/// The existence of this object does not necessarily imply that
/// the disk is being actively managed by the control plane.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct PhysicalDisk {
    // XXX: Should this just be InventoryDisk? Do we need a separation between
    // InventoryDisk and PhysicalDisk? The types are structurally the same, but
    // maybe the separation is useful to indicate that a `PhysicalDisk` doesn't
    // always show up in the inventory.
    pub identity: DiskIdentity,
    pub variant: PhysicalDiskKind,
    /// PCIe physical slot number of the bridge above this disk, as reported
    /// by sled-agent.
    ///
    /// This is the `physical-slot#` of the parent `pcieb` device. It is
    /// internal to the board's PCIe topology and board-specific: the same
    /// U.2 bay is numbered differently on Gimlet and Cosmo. It is not the
    /// location label printed on the chassis; see `location` for that.
    /// Nothing guarantees the numbering stays the same across host OS
    /// versions either, so anything that needs a stable identifier should
    /// use `location`.
    //
    // Older serialized state (support bundles, `omdb` exports) called this
    // field `slot`. Accepting that name lets us still deserialize those files.
    // The format is documented as unstable, so this isn't strictly necessary,
    // but it is cheap and fail-safe.
    #[serde(alias = "slot")]
    pub pcie_slot: i64,
    /// Where this disk sits in the chassis, as labelled by the platform's
    /// hardware topology: "N5" for a U.2 bay, "M.2 East" for a boot device.
    ///
    /// This is the operator-facing position, matching what is printed on the
    /// sled. It is best-effort: `None` means the sled's topology had no label
    /// for the disk or could not be read.
    //
    // Older serialized state had no such field; treating its absence as
    // `None` accurately represents that nothing recorded a location.
    #[serde(default)]
    pub location: Option<String>,
    pub firmware: PhysicalDiskFirmware,
    /// The disk's health as its NVMe controller reported it to sled-agent, or
    /// why there is no reading of it.
    //
    // Older serialized state had no such field.
    #[serde(default = "PhysicalDisk::nvme_health_not_recorded")]
    pub nvme_health: Result<NvmeHealth, NvmeHealthError>,
}

impl PhysicalDisk {
    /// The `nvme_health` of a disk whose inventory was recorded before
    /// sled-agent reported NVMe health.
    pub fn nvme_health_not_recorded() -> Result<NvmeHealth, NvmeHealthError> {
        Err(NvmeHealthError {
            kind: NvmeHealthErrorKind::NotPolled,
            message: "this inventory was recorded before NVMe health was \
                      collected"
                .to_string(),
        })
    }
}

impl From<InventoryDisk> for PhysicalDisk {
    fn from(disk: InventoryDisk) -> PhysicalDisk {
        PhysicalDisk {
            identity: disk.identity,
            variant: disk.variant.into(),
            pcie_slot: disk.pcie_slot,
            location: disk.location,
            nvme_health: disk.nvme_health,
            firmware: PhysicalDiskFirmware::Nvme(NvmeFirmware {
                active_slot: disk.active_firmware_slot,
                next_active_slot: disk.next_active_firmware_slot,
                number_of_slots: disk.number_of_firmware_slots,
                slot1_is_read_only: disk.slot1_is_read_only,
                slot_firmware_versions: disk.slot_firmware_versions,
            }),
        }
    }
}

/// A zpool reported by a sled agent.
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize,
)]
pub struct Zpool {
    pub time_collected: DateTime<Utc>,
    pub id: ZpoolUuid,
    pub total_size: ByteCount,
    pub health: ZpoolHealth,
}

impl Zpool {
    pub fn new(time_collected: DateTime<Utc>, pool: InventoryZpool) -> Zpool {
        Zpool {
            time_collected,
            id: pool.id,
            total_size: pool.total_size,
            health: pool.health,
        }
    }
}

/// A dataset reported by a sled agent.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Dataset {
    /// Although datasets mandated by the control plane will have UUIDs,
    /// datasets can be created (and have been created) without UUIDs.
    pub id: Option<DatasetUuid>,

    /// This name is the full path of the dataset.
    pub name: String,

    /// The amount of remaining space usable by the dataset (and children)
    /// assuming there is no other activity within the pool.
    pub available: ByteCount,

    /// The amount of space consumed by this dataset and descendents.
    pub used: ByteCount,

    /// The maximum amount of space usable by a dataset and all descendents.
    pub quota: Option<ByteCount>,

    /// The minimum amount of space guaranteed to a dataset and descendents.
    pub reservation: Option<ByteCount>,

    /// The compression algorithm used for this dataset, if any.
    pub compression: String,
}

// TODO: Rather than converting, I think these types can be de-duplicated
impl From<InventoryDataset> for Dataset {
    fn from(disk: InventoryDataset) -> Self {
        Self {
            id: disk.id,
            name: disk.name,
            available: disk.available,
            used: disk.used,
            quota: disk.quota,
            reservation: disk.reservation,
            compression: disk.compression,
        }
    }
}

/// Inventory reported by sled agent
///
/// This is a software notion of a sled, distinct from an underlying baseboard.
/// A sled may be on a PC (in dev/test environments) and have no associated
/// baseboard.  There might also be baseboards with no associated sled (if
/// they have not been formally added to the control plane).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SledAgent {
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub sled_id: SledUuid,
    pub baseboard_id: Option<Arc<BaseboardId>>,
    pub rack_id: RackUuid,
    pub sled_agent_address: SocketAddrV6,
    pub sled_role: SledRole,
    pub usable_hardware_threads: u32,
    pub usable_physical_ram: ByteCount,
    pub cpu_family: SledCpuFamily,
    pub reservoir_size: ByteCount,
    pub disks: Vec<PhysicalDisk>,
    pub zpools: Vec<Zpool>,
    pub datasets: Vec<Dataset>,
    pub ledgered_sled_config: Option<OmicronSledConfig>,
    pub reconciler_status: ConfigReconcilerInventoryStatus,
    pub instance_manager_status: InstanceManagerStatus,
    pub last_reconciliation: Option<ConfigReconcilerInventory>,
    pub file_source_resolver: OmicronFileSourceResolverInventory,
    pub smf_services_enabled_not_online: SvcsEnabledNotOnlineResult,
    pub reference_measurements: IdOrdMap<SingleMeasurementInventory>,
    pub fmd: Result<FmdInventory, FmdInventoryError>,
    pub wicket_ssh_auth_status: WicketSshAuthStatus,
}

impl IdOrdItem for SledAgent {
    type Key<'a> = SledUuid;
    fn key(&self) -> Self::Key<'_> {
        self.sled_id
    }
    id_upcast!();
}

#[derive(
    Clone, Default, Debug, Hash, PartialEq, Eq, Deserialize, Serialize,
)]
pub struct CockroachStatus {
    pub ranges_underreplicated: Option<u64>,
    pub liveness_live_nodes: Option<u64>,
}

/// Inventory representation of whether an NTP service reports time to be synced
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
pub struct TimeSync {
    /// Zone ID of the NTP admin server contacted
    pub zone_id: OmicronZoneUuid,

    /// Whether or not the service claims time is synchronized
    pub synced: bool,
}

impl IdOrdItem for TimeSync {
    type Key<'a> = OmicronZoneUuid;
    fn key(&self) -> Self::Key<'_> {
        self.zone_id
    }
    id_upcast!();
}

#[derive(
    Clone, Debug, Diffable, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
pub struct InternalDnsGenerationStatus {
    /// Zone ID of the internal DNS server contacted
    pub zone_id: OmicronZoneUuid,
    /// Generation number of the DNS configuration
    pub generation: omicron_generation_kinds::Generation,
}

impl IdOrdItem for InternalDnsGenerationStatus {
    type Key<'a> = OmicronZoneUuid;
    fn key(&self) -> Self::Key<'_> {
        self.zone_id
    }
    id_upcast!();
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DiscoveredRack {
    /// ID of the rack, which will be the same ID used in the `rack` table
    /// if/when the discovered rack is adopted into the cluster.
    pub rack_id: RackUuid,
    /// Rack subnet prefix on the underlay network.
    pub rack_subnet: Ipv6Subnet<RACK_PREFIX_LENGTH>,
    /// Underlay address of the sled running the multirack join service.
    pub join_service_ip: Ipv6Addr,
    /// Listen port of the sled agent running the multirack join service.
    pub join_service_port: u16,
    /// Sleds on this rack that we've discovered via the join service.
    pub discovered_sleds: IdOrdMap<DiscoveredSled>,
}

impl IdOrdItem for DiscoveredRack {
    type Key<'a> = RackUuid;
    fn key(&self) -> Self::Key<'_> {
        self.rack_id
    }
    id_upcast!();
}

impl From<DiscoveredRack> for UnadoptedRack {
    fn from(value: DiscoveredRack) -> Self {
        Self {
            rack_id: value.rack_id,
            rack_subnet: value.rack_subnet.net(),
            unadopted_sleds: value
                .discovered_sleds
                .into_iter()
                .map(UnadoptedSled::from)
                .collect(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DiscoveredSled {
    /// ID of the sled, which will be the same ID used by the sled-agent to
    /// upsert itself into the `sled` table if/when the sled is adopted:
    pub sled_id: SledUuid,
    /// Baseboard ID reported by the join service:
    pub baseboard_id: BaseboardId,
    /// Underlay subnet prefix of the sled:
    pub sled_subnet: Ipv6Subnet<SLED_PREFIX_LENGTH>,
    /// Status field indicating whether the sled-agent has started, including
    /// the most recent error seen, if any:
    pub sled_agent_start_state: SledAgentStartState,
}

impl IdOrdItem for DiscoveredSled {
    type Key<'a> = SledUuid;
    fn key(&self) -> Self::Key<'_> {
        self.sled_id
    }
    id_upcast!();
}

impl From<DiscoveredSled> for UnadoptedSled {
    fn from(value: DiscoveredSled) -> Self {
        let (sled_agent_started, last_start_err) =
            match value.sled_agent_start_state {
                SledAgentStartState::Started => (true, None),
                SledAgentStartState::InProgress { last_error } => {
                    (false, last_error)
                }
            };
        Self {
            sled_id: value.sled_id,
            baseboard_id: value.baseboard_id,
            sled_agent_started,
            last_start_err,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Reconfigurator state files written before `PhysicalDisk` gained
    // `location` and `nvme_health` (and renamed `slot` to `pcie_slot`) must
    // still deserialize.
    #[test]
    fn physical_disk_loads_older_serialized_form() {
        let disk = PhysicalDisk {
            identity: DiskIdentity {
                vendor: "vendor".to_string(),
                model: "model".to_string(),
                serial: "serial".to_string(),
            },
            variant: PhysicalDiskKind::U2,
            pcie_slot: 5,
            location: Some("N5".to_string()),
            firmware: PhysicalDiskFirmware::Unknown,
            nvme_health: Ok(NvmeHealth::new_fake(Utc::now())),
        };

        // The current form round-trips and uses the new field name.
        let mut current = serde_json::to_value(&disk).unwrap();
        assert_eq!(current["pcie_slot"], 5);
        assert_eq!(current["location"], "N5");
        assert_eq!(
            serde_json::from_value::<PhysicalDisk>(current.clone()).unwrap(),
            disk
        );

        // Rewrite it into the older form: `slot` instead of `pcie_slot`, and
        // no `location` or `nvme_health` at all.
        let object = current.as_object_mut().unwrap();
        let slot = object.remove("pcie_slot").unwrap();
        object.insert("slot".to_string(), slot);
        object.remove("location").unwrap();
        object.remove("nvme_health").unwrap();

        let loaded: PhysicalDisk = serde_json::from_value(current).unwrap();
        assert_eq!(
            loaded,
            PhysicalDisk {
                location: None,
                nvme_health: PhysicalDisk::nvme_health_not_recorded(),
                ..disk
            }
        );
    }

    #[test]
    fn test_parse_psu_firmware_revisions() {
        // This is the `MFR_REVISION` value reported by a real MWOCP68.
        let revs = PsuFirmwareRevisions::try_from("0762-0701-0000").unwrap();
        assert_eq!(
            revs,
            PsuFirmwareRevisions { primary: "0762", secondary: "0701" }
        );

        // Values that are not of the form `XXXX-YYYY-0000` must be rejected,
        // rather than producing firmware revisions that misrepresent the PSU.
        for invalid in [
            "",
            "0762",
            "0762-0701",
            "0762-0701-",
            "0762-0701-0001",
            "0762-0701-0000-0000",
            "762-0701-0000",
            "0762-07010-0000",
            "07620701-0000",
        ] {
            assert!(
                PsuFirmwareRevisions::try_from(invalid).is_err(),
                "{invalid:?} should not parse as PSU firmware revisions",
            );
        }
    }
}
