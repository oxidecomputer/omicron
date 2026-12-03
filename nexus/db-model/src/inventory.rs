// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Types for representing the hardware/software inventory in the database

use crate::ArtifactHash;
use crate::Generation;
use crate::PhysicalDiskKind;
use crate::omicron_zone_config::{self, OmicronZoneNic};
use crate::sled_cpu_family::SledCpuFamily;
use crate::to_db_typed_uuid;
use crate::typed_generation::DbTypedGeneration;
use crate::typed_uuid::DbTypedUuid;
use crate::{
    ByteCount, MacAddr, Name, ServiceKind, SqlU8, SqlU16, SqlU32,
    impl_enum_type, ipv6,
};
use anyhow::{Context, Result, anyhow, bail};
use chrono::DateTime;
use chrono::Utc;
use clickhouse_admin_types::keeper::{
    ClickhouseKeeperClusterMembership, KeeperId,
};
use diesel::backend::Backend;
use diesel::deserialize::{self, FromSql};
use diesel::expression::AsExpression;
use diesel::pg::Pg;
use diesel::serialize::ToSql;
use diesel::{serialize, sql_types};
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use ipnetwork::IpNetwork;
use nexus_db_schema::schema::inv_zone_manifest_non_boot;
use nexus_db_schema::schema::inv_zone_manifest_zone;
use nexus_db_schema::schema::{
    hw_baseboard_id, inv_caboose, inv_clickhouse_keeper_membership,
    inv_cockroachdb_status, inv_collection, inv_collection_error, inv_dataset,
    inv_discovered_rack, inv_discovered_sled, inv_fmd_host_case,
    inv_fmd_resource, inv_fmd_status, inv_host_phase_1_active_slot,
    inv_host_phase_1_flash_hash, inv_internal_dns,
    inv_last_reconciliation_dataset_result,
    inv_last_reconciliation_disk_result,
    inv_last_reconciliation_orphaned_dataset,
    inv_last_reconciliation_zone_result, inv_measurement_manifest_non_boot,
    inv_mupdate_override_non_boot, inv_ntp_timesync, inv_nvme_disk_firmware,
    inv_omicron_sled_config, inv_omicron_sled_config_dataset,
    inv_omicron_sled_config_disk, inv_omicron_sled_config_zone,
    inv_omicron_sled_config_zone_external_ip, inv_omicron_sled_config_zone_nic,
    inv_physical_disk, inv_power_shelf_psu, inv_root_of_trust,
    inv_root_of_trust_page, inv_service_processor, inv_single_measurements,
    inv_sled_agent, inv_sled_boot_partition, inv_sled_config_reconciler,
    inv_svc_enabled_not_online, inv_svc_enabled_not_online_parse_error,
    inv_svc_enabled_not_online_service, inv_zone_manifest_measurement,
    inv_zpool, sw_caboose, sw_root_of_trust_page,
};
use nexus_types::inventory::HostPhase1ActiveSlot;
use nexus_types::inventory::{
    self, Caboose, CockroachStatus, Collection, DiscoveredRack, DiscoveredSled,
    InternalDnsGenerationStatus, NvmeFirmware, PowerState, PsuSlot, RotPage,
    RotSlot, TimeSync,
};
use omicron_common::address::{
    Ipv6Subnet, RACK_PREFIX_LENGTH, SLED_PREFIX_LENGTH,
};
use omicron_common::disk::DatasetName;
use omicron_common::update::OmicronInstallManifestSource;
use omicron_common::zpool_name::ZpoolName;
use omicron_generation_kinds::SledConfigGenerationKind;
use omicron_generation_kinds::WicketSshAuthGenerationKind;
use omicron_uuid_kinds::DatasetKind;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::DbBaseboardKind;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::FmdHostCaseKind;
use omicron_uuid_kinds::FmdResourceKind;
use omicron_uuid_kinds::InternalZpoolKind;
use omicron_uuid_kinds::MupdateKind;
use omicron_uuid_kinds::MupdateOverrideKind;
use omicron_uuid_kinds::OmicronSledConfigKind;
use omicron_uuid_kinds::OmicronSledConfigUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::RackKind;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledKind;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::SvcEnabledNotOnlineKind;
use omicron_uuid_kinds::SvcEnabledNotOnlineParseErrorKind;
use omicron_uuid_kinds::SvcEnabledNotOnlineParseErrorUuid;
use omicron_uuid_kinds::SvcEnabledNotOnlineServiceKind;
use omicron_uuid_kinds::SvcEnabledNotOnlineServiceUuid;
use omicron_uuid_kinds::SvcEnabledNotOnlineUuid;
use omicron_uuid_kinds::ZpoolKind;
use omicron_uuid_kinds::{CollectionKind, OmicronZoneKind};
use omicron_uuid_kinds::{CollectionUuid, OmicronZoneUuid};
use sled_agent_types::disk::DatasetConfig;
use sled_agent_types::disk::DiskIdentity;
use sled_agent_types::disk::M2Slot;
use sled_agent_types::disk::OmicronPhysicalDiskConfig;
use sled_agent_types::disk::SharedDatasetConfig;
use sled_agent_types::inventory::BootImageHeader;
use sled_agent_types::inventory::BootPartitionDetails;
use sled_agent_types::inventory::ConfigReconcilerInventoryStatus;
use sled_agent_types::inventory::CurrentUpdateDisposition;
use sled_agent_types::inventory::ExternalDnsAddrs;
use sled_agent_types::inventory::FmdHostCase;
use sled_agent_types::inventory::FmdInventory;
use sled_agent_types::inventory::FmdInventoryError;
use sled_agent_types::inventory::FmdResource;
use sled_agent_types::inventory::HostPhase2DesiredContents;
use sled_agent_types::inventory::HostPhase2DesiredSlots;
use sled_agent_types::inventory::InstanceManagerStatus;
use sled_agent_types::inventory::ManifestBootInventory;
use sled_agent_types::inventory::ManifestInventory;
use sled_agent_types::inventory::ManifestNonBootInventory;
use sled_agent_types::inventory::MupdateOverrideBootInventory;
use sled_agent_types::inventory::MupdateOverrideInventory;
use sled_agent_types::inventory::MupdateOverrideNonBootInventory;
use sled_agent_types::inventory::NetworkInterface;
use sled_agent_types::inventory::NexusExternalIps;
use sled_agent_types::inventory::NvmeHealth;
use sled_agent_types::inventory::NvmeHealthError;
use sled_agent_types::inventory::OmicronFileSourceResolverInventory;
use sled_agent_types::inventory::OmicronSingleMeasurement;
use sled_agent_types::inventory::OmicronSledUpdateDisposition;
use sled_agent_types::inventory::OrphanedDataset;
use sled_agent_types::inventory::RemoveMupdateOverrideBootSuccessInventory;
use sled_agent_types::inventory::RemoveMupdateOverrideInventory;
use sled_agent_types::inventory::SingleMeasurementInventory;
use sled_agent_types::inventory::SourceNatConfig;
use sled_agent_types::inventory::SvcEnabledNotOnline;
use sled_agent_types::inventory::SvcEnabledNotOnlineState;
use sled_agent_types::inventory::WicketSshAuthStatus;
use sled_agent_types::inventory::ZoneArtifactInventory;
use sled_agent_types::inventory::ZoneSnatConfig;
use sled_agent_types::inventory::ZpoolHealth;
use sled_agent_types::inventory::{
    ConfigReconcilerInventoryResult, OmicronSledConfig, OmicronZoneConfig,
    OmicronZoneDataset, OmicronZoneImageSource, OmicronZoneType,
};
use sled_agent_types::multirack::SledAgentStartState;
use sled_hardware_types::BaseboardId;
use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr, SocketAddrV6};
use std::time::Duration;
use thiserror::Error;
use tufaceous_artifact::ArtifactHash as ExternalArtifactHash;
use uuid::Uuid;

// See [`nexus_types::inventory::PowerState`].
impl_enum_type!(
    HwPowerStateEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum HwPowerState;

    // Enum values
    A0 => b"A0"
    A1 => b"A1"
    A2 => b"A2"
);

impl From<PowerState> for HwPowerState {
    fn from(p: PowerState) -> Self {
        match p {
            PowerState::A0 => HwPowerState::A0,
            PowerState::A1 => HwPowerState::A1,
            PowerState::A2 => HwPowerState::A2,
        }
    }
}

impl From<HwPowerState> for PowerState {
    fn from(value: HwPowerState) -> Self {
        match value {
            HwPowerState::A0 => PowerState::A0,
            HwPowerState::A1 => PowerState::A1,
            HwPowerState::A2 => PowerState::A2,
        }
    }
}

// See [`nexus_types::inventory::RotSlot`].
impl_enum_type!(
    HwRotSlotEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum HwRotSlot;

    // Enum values
    A => b"A"
    B => b"B"
);

impl From<RotSlot> for HwRotSlot {
    fn from(value: RotSlot) -> Self {
        match value {
            RotSlot::A => HwRotSlot::A,
            RotSlot::B => HwRotSlot::B,
        }
    }
}

impl From<HwRotSlot> for RotSlot {
    fn from(value: HwRotSlot) -> RotSlot {
        match value {
            HwRotSlot::A => RotSlot::A,
            HwRotSlot::B => RotSlot::B,
        }
    }
}

// See [`M2Slot`].
impl_enum_type!(
    HwM2SlotEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum HwM2Slot;

    // Enum values
    A => b"A"
    B => b"B"
);

impl From<HwM2Slot> for M2Slot {
    fn from(value: HwM2Slot) -> Self {
        match value {
            HwM2Slot::A => Self::A,
            HwM2Slot::B => Self::B,
        }
    }
}

impl From<M2Slot> for HwM2Slot {
    fn from(value: M2Slot) -> Self {
        match value {
            M2Slot::A => Self::A,
            M2Slot::B => Self::B,
        }
    }
}

// See [`nexus_types::inventory::CabooseWhich`].
impl_enum_type!(
    CabooseWhichEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum CabooseWhich;

    // Enum values
    SpSlot0 => b"sp_slot_0"
    SpSlot1 => b"sp_slot_1"
    RotSlotA => b"rot_slot_A"
    RotSlotB => b"rot_slot_B"
    Stage0 => b"stage0"
    Stage0Next => b"stage0next"
);

impl From<nexus_types::inventory::CabooseWhich> for CabooseWhich {
    fn from(c: nexus_types::inventory::CabooseWhich) -> Self {
        use nexus_types::inventory as nexus_inventory;
        match c {
            nexus_inventory::CabooseWhich::SpSlot0 => CabooseWhich::SpSlot0,
            nexus_inventory::CabooseWhich::SpSlot1 => CabooseWhich::SpSlot1,
            nexus_inventory::CabooseWhich::RotSlotA => CabooseWhich::RotSlotA,
            nexus_inventory::CabooseWhich::RotSlotB => CabooseWhich::RotSlotB,
            nexus_inventory::CabooseWhich::Stage0 => CabooseWhich::Stage0,
            nexus_inventory::CabooseWhich::Stage0Next => {
                CabooseWhich::Stage0Next
            }
        }
    }
}

impl From<CabooseWhich> for nexus_types::inventory::CabooseWhich {
    fn from(row: CabooseWhich) -> Self {
        use nexus_types::inventory as nexus_inventory;
        match row {
            CabooseWhich::SpSlot0 => nexus_inventory::CabooseWhich::SpSlot0,
            CabooseWhich::SpSlot1 => nexus_inventory::CabooseWhich::SpSlot1,
            CabooseWhich::RotSlotA => nexus_inventory::CabooseWhich::RotSlotA,
            CabooseWhich::RotSlotB => nexus_inventory::CabooseWhich::RotSlotB,
            CabooseWhich::Stage0 => nexus_inventory::CabooseWhich::Stage0,
            CabooseWhich::Stage0Next => {
                nexus_inventory::CabooseWhich::Stage0Next
            }
        }
    }
}

// See [`nexus_types::inventory::RotPageWhich`].
impl_enum_type!(
    RotPageWhichEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum RotPageWhich;

    // Enum values
    Cmpa => b"cmpa"
    CfpaActive => b"cfpa_active"
    CfpaInactive => b"cfpa_inactive"
    CfpaScratch => b"cfpa_scratch"
);

impl From<nexus_types::inventory::RotPageWhich> for RotPageWhich {
    fn from(c: nexus_types::inventory::RotPageWhich) -> Self {
        use nexus_types::inventory as nexus_inventory;
        match c {
            nexus_inventory::RotPageWhich::Cmpa => RotPageWhich::Cmpa,
            nexus_inventory::RotPageWhich::CfpaActive => {
                RotPageWhich::CfpaActive
            }
            nexus_inventory::RotPageWhich::CfpaInactive => {
                RotPageWhich::CfpaInactive
            }
            nexus_inventory::RotPageWhich::CfpaScratch => {
                RotPageWhich::CfpaScratch
            }
        }
    }
}

impl From<RotPageWhich> for nexus_types::inventory::RotPageWhich {
    fn from(row: RotPageWhich) -> Self {
        use nexus_types::inventory as nexus_inventory;
        match row {
            RotPageWhich::Cmpa => nexus_inventory::RotPageWhich::Cmpa,
            RotPageWhich::CfpaActive => {
                nexus_inventory::RotPageWhich::CfpaActive
            }
            RotPageWhich::CfpaInactive => {
                nexus_inventory::RotPageWhich::CfpaInactive
            }
            RotPageWhich::CfpaScratch => {
                nexus_inventory::RotPageWhich::CfpaScratch
            }
        }
    }
}

// See [`nexus_types::inventory::RotImageError`].
impl_enum_type!(
    RotImageErrorEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum RotImageError;

    // Enum values
    Unchecked => b"unchecked"
    FirstPageErased => b"first_page_erased"
    PartiallyProgrammed => b"partially_programmed"
    InvalidLength => b"invalid_length"
    HeaderNotProgrammed => b"header_not_programmed"
    BootloaderTooSmall => b"bootloader_too_small"
    BadMagic => b"bad_magic"
    HeaderImageSize => b"header_image_size"
    UnalignedLength => b"unaligned_length"
    UnsupportedType => b"unsupported_type"
    ResetVectorNotThumb2 => b"not_thumb2"
    ResetVector => b"reset_vector"
    Signature => b"signature"

);

impl From<nexus_types::inventory::RotImageError> for RotImageError {
    fn from(c: nexus_types::inventory::RotImageError) -> Self {
        match c {
            nexus_types::inventory::RotImageError::Unchecked => {
                RotImageError::Unchecked
            }
            nexus_types::inventory::RotImageError::FirstPageErased => {
                RotImageError::FirstPageErased
            }
            nexus_types::inventory::RotImageError::PartiallyProgrammed => {
                RotImageError::PartiallyProgrammed
            }
            nexus_types::inventory::RotImageError::InvalidLength => {
                RotImageError::InvalidLength
            }
            nexus_types::inventory::RotImageError::HeaderNotProgrammed => {
                RotImageError::HeaderNotProgrammed
            }
            nexus_types::inventory::RotImageError::BootloaderTooSmall => {
                RotImageError::BootloaderTooSmall
            }
            nexus_types::inventory::RotImageError::BadMagic => {
                RotImageError::BadMagic
            }
            nexus_types::inventory::RotImageError::HeaderImageSize => {
                RotImageError::HeaderImageSize
            }
            nexus_types::inventory::RotImageError::UnalignedLength => {
                RotImageError::UnalignedLength
            }
            nexus_types::inventory::RotImageError::UnsupportedType => {
                RotImageError::UnsupportedType
            }
            nexus_types::inventory::RotImageError::ResetVectorNotThumb2 => {
                RotImageError::ResetVectorNotThumb2
            }
            nexus_types::inventory::RotImageError::ResetVector => {
                RotImageError::ResetVector
            }
            nexus_types::inventory::RotImageError::Signature => {
                RotImageError::Signature
            }
        }
    }
}

impl From<RotImageError> for nexus_types::inventory::RotImageError {
    fn from(row: RotImageError) -> Self {
        match row {
            RotImageError::Unchecked => {
                nexus_types::inventory::RotImageError::Unchecked
            }
            RotImageError::FirstPageErased => {
                nexus_types::inventory::RotImageError::FirstPageErased
            }
            RotImageError::PartiallyProgrammed => {
                nexus_types::inventory::RotImageError::PartiallyProgrammed
            }
            RotImageError::InvalidLength => {
                nexus_types::inventory::RotImageError::InvalidLength
            }
            RotImageError::HeaderNotProgrammed => {
                nexus_types::inventory::RotImageError::HeaderNotProgrammed
            }
            RotImageError::BootloaderTooSmall => {
                nexus_types::inventory::RotImageError::BootloaderTooSmall
            }
            RotImageError::BadMagic => {
                nexus_types::inventory::RotImageError::BadMagic
            }
            RotImageError::HeaderImageSize => {
                nexus_types::inventory::RotImageError::HeaderImageSize
            }
            RotImageError::UnalignedLength => {
                nexus_types::inventory::RotImageError::UnalignedLength
            }
            RotImageError::UnsupportedType => {
                nexus_types::inventory::RotImageError::UnsupportedType
            }
            RotImageError::ResetVectorNotThumb2 => {
                nexus_types::inventory::RotImageError::ResetVectorNotThumb2
            }
            RotImageError::ResetVector => {
                nexus_types::inventory::RotImageError::ResetVector
            }
            RotImageError::Signature => {
                nexus_types::inventory::RotImageError::Signature
            }
        }
    }
}

// See [`nexus_types::inventory::SpType`].
impl_enum_type!(
    SpTypeEnum:

    #[derive(
        Copy,
        Clone,
        Debug,
        AsExpression,
        FromSqlRow,
        PartialOrd,
        Ord,
        PartialEq,
        Eq
    )]
    pub enum SpType;

    // Enum values
    Sled => b"sled"
    Switch =>  b"switch"
    Power => b"power"
);

impl From<nexus_types::inventory::SpType> for SpType {
    fn from(value: nexus_types::inventory::SpType) -> Self {
        match value {
            nexus_types::inventory::SpType::Sled => SpType::Sled,
            nexus_types::inventory::SpType::Power => SpType::Power,
            nexus_types::inventory::SpType::Switch => SpType::Switch,
        }
    }
}

impl From<SpType> for nexus_types::inventory::SpType {
    fn from(value: SpType) -> Self {
        match value {
            SpType::Sled => nexus_types::inventory::SpType::Sled,
            SpType::Switch => nexus_types::inventory::SpType::Switch,
            SpType::Power => nexus_types::inventory::SpType::Power,
        }
    }
}

/// See [`nexus_types::inventory::Collection`].
#[derive(Queryable, Insertable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_collection)]
pub struct InvCollection {
    pub id: DbTypedUuid<CollectionKind>,
    pub time_started: DateTime<Utc>,
    pub time_done: DateTime<Utc>,
    pub collector: String,
}

impl InvCollection {
    /// Creates a new `InvCollection`.
    pub fn new(
        id: CollectionUuid,
        time_started: DateTime<Utc>,
        time_done: DateTime<Utc>,
        collector: String,
    ) -> Self {
        InvCollection { id: id.into(), time_started, time_done, collector }
    }

    /// Returns the ID.
    pub fn id(&self) -> CollectionUuid {
        self.id.into()
    }
}

impl<'a> From<&'a Collection> for InvCollection {
    fn from(c: &'a Collection) -> Self {
        InvCollection {
            id: c.id.into(),
            time_started: c.time_started,
            time_done: c.time_done,
            collector: c.collector.clone(),
        }
    }
}

/// See [`sled_hardware_types::BaseboardId`].
#[derive(Queryable, Insertable, Clone, Debug, Selectable, PartialEq, Eq)]
#[diesel(table_name = hw_baseboard_id)]
pub struct HwBaseboardId {
    pub id: DbTypedUuid<DbBaseboardKind>,
    pub part_number: String,
    pub serial_number: String,
}

impl HwBaseboardId {
    pub fn id(&self) -> DbBaseboardUuid {
        self.id.into()
    }
}

impl IdOrdItem for HwBaseboardId {
    type Key<'a> = DbBaseboardUuid;

    fn key(&self) -> Self::Key<'_> {
        self.id()
    }

    id_upcast!();
}

impl From<BaseboardId> for HwBaseboardId {
    fn from(c: BaseboardId) -> Self {
        HwBaseboardId {
            id: DbBaseboardUuid::new_v4().into(),
            part_number: c.part_number,
            serial_number: c.serial_number,
        }
    }
}

impl From<HwBaseboardId> for BaseboardId {
    fn from(row: HwBaseboardId) -> Self {
        BaseboardId {
            part_number: row.part_number,
            serial_number: row.serial_number,
        }
    }
}

/// See [`nexus_types::inventory::Caboose`].
#[derive(
    Queryable,
    Insertable,
    Clone,
    Debug,
    Selectable,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
)]
#[diesel(table_name = sw_caboose)]
pub struct SwCaboose {
    pub id: Uuid,
    pub board: String,
    pub git_commit: String,
    pub name: String,
    pub version: String,
    pub sign: Option<String>,
}

impl From<Caboose> for SwCaboose {
    fn from(c: Caboose) -> Self {
        SwCaboose {
            id: Uuid::new_v4(),
            board: c.board,
            git_commit: c.git_commit,
            name: c.name,
            version: c.version,
            sign: c.sign,
        }
    }
}

impl From<SwCaboose> for Caboose {
    fn from(row: SwCaboose) -> Self {
        Self {
            board: row.board,
            git_commit: row.git_commit,
            name: row.name,
            version: row.version,
            sign: row.sign,
        }
    }
}

/// See [`nexus_types::inventory::RotPage`].
#[derive(
    Queryable,
    Insertable,
    Clone,
    Debug,
    Selectable,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
)]
#[diesel(table_name = sw_root_of_trust_page)]
pub struct SwRotPage {
    pub id: Uuid,
    pub data_base64: String,
}

impl From<RotPage> for SwRotPage {
    fn from(p: RotPage) -> Self {
        Self { id: Uuid::new_v4(), data_base64: p.data_base64 }
    }
}

impl From<SwRotPage> for RotPage {
    fn from(row: SwRotPage) -> Self {
        Self { data_base64: row.data_base64 }
    }
}

/// See [`nexus_types::inventory::Collection`].
#[derive(Queryable, Insertable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_collection_error)]
pub struct InvCollectionError {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub idx: SqlU16,
    pub message: String,
}

impl InvCollectionError {
    pub fn new(
        inv_collection_id: CollectionUuid,
        idx: u16,
        message: String,
    ) -> Self {
        InvCollectionError {
            inv_collection_id: inv_collection_id.into(),
            idx: SqlU16::from(idx),
            message,
        }
    }

    pub fn inv_collection_id(&self) -> CollectionUuid {
        self.inv_collection_id.into()
    }
}

/// See [`nexus_types::inventory::ServiceProcessor`].
#[derive(Queryable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_service_processor)]
pub struct InvServiceProcessor {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub sp_type: SpType,
    pub sp_slot: SpMgsSlot,

    pub baseboard_revision: BaseboardRevision,
    pub hubris_archive_id: String,
    pub power_state: HwPowerState,

    pub rack_id: DbTypedUuid<RackKind>,
}

impl From<InvServiceProcessor> for nexus_types::inventory::ServiceProcessor {
    fn from(row: InvServiceProcessor) -> Self {
        Self {
            time_collected: row.time_collected,
            source: row.source,
            sp_type: nexus_types::inventory::SpType::from(row.sp_type),
            sp_slot: **row.sp_slot,
            baseboard_revision: **row.baseboard_revision,
            hubris_archive: row.hubris_archive_id,
            power_state: PowerState::from(row.power_state),
            rack_id: row.rack_id.into(),
        }
    }
}

/// Newtype wrapping the MGS-reported slot number for an SP
///
/// Current racks only have 32 slots for any given SP type.  MGS represents the
/// slot number with a u32.  We truncate it to a u16 (which still requires
/// storing it as an i32 in the database, since the database doesn't natively
/// support signed integers).
#[derive(Copy, Clone, Debug, PartialEq, Eq, AsExpression, FromSqlRow)]
#[diesel(sql_type = sql_types::Int4)]
pub struct SpMgsSlot(SqlU16);

NewtypeFrom! { () pub struct SpMgsSlot(SqlU16); }
NewtypeDeref! { () pub struct SpMgsSlot(SqlU16); }
NewtypeDisplay! { () pub struct SpMgsSlot(SqlU16); }

impl ToSql<sql_types::Int4, Pg> for SpMgsSlot {
    fn to_sql<'a>(
        &'a self,
        out: &mut serialize::Output<'a, '_, Pg>,
    ) -> serialize::Result {
        <SqlU16 as ToSql<sql_types::Int4, Pg>>::to_sql(
            &self.0,
            &mut out.reborrow(),
        )
    }
}

impl<DB> FromSql<sql_types::Int4, DB> for SpMgsSlot
where
    DB: Backend,
    SqlU16: FromSql<sql_types::Int4, DB>,
{
    fn from_sql(bytes: DB::RawValue<'_>) -> deserialize::Result<Self> {
        Ok(SpMgsSlot(SqlU16::from_sql(bytes)?))
    }
}

impl From<u16> for SpMgsSlot {
    fn from(slot: u16) -> Self {
        Self(SqlU16::new(slot))
    }
}

/// Newtype wrapping the revision number for a particular baseboard
///
/// MGS reports this as a u32 and we represent it the same way, though that
/// would be quite a lot of hardware revisions to go through!
#[derive(Copy, Clone, Debug, AsExpression, FromSqlRow)]
#[diesel(sql_type = sql_types::Int8)]
pub struct BaseboardRevision(SqlU32);

NewtypeFrom! { () pub struct BaseboardRevision(SqlU32); }
NewtypeDeref! { () pub struct BaseboardRevision(SqlU32); }
NewtypeDisplay! { () pub struct BaseboardRevision(SqlU32); }

impl ToSql<sql_types::Int8, Pg> for BaseboardRevision {
    fn to_sql<'a>(
        &'a self,
        out: &mut serialize::Output<'a, '_, Pg>,
    ) -> serialize::Result {
        <SqlU32 as ToSql<sql_types::Int8, Pg>>::to_sql(
            &self.0,
            &mut out.reborrow(),
        )
    }
}

impl<DB> FromSql<sql_types::Int8, DB> for BaseboardRevision
where
    DB: Backend,
    SqlU32: FromSql<sql_types::Int8, DB>,
{
    fn from_sql(bytes: DB::RawValue<'_>) -> deserialize::Result<Self> {
        Ok(BaseboardRevision(SqlU32::from_sql(bytes)?))
    }
}

/// See [`nexus_types::inventory::RotState`].
#[derive(Queryable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_root_of_trust)]
pub struct InvRootOfTrust {
    pub inv_collection_id: Uuid,
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub slot_active: HwRotSlot,
    pub slot_boot_pref_transient: Option<HwRotSlot>,
    pub slot_boot_pref_persistent: HwRotSlot,
    pub slot_boot_pref_persistent_pending: Option<HwRotSlot>,
    pub slot_a_sha3_256: Option<String>,
    pub slot_b_sha3_256: Option<String>,
    pub stage0_fwid: Option<String>,
    pub stage0next_fwid: Option<String>,

    pub slot_a_error: Option<RotImageError>,
    pub slot_b_error: Option<RotImageError>,
    pub stage0_error: Option<RotImageError>,
    pub stage0next_error: Option<RotImageError>,
}

impl From<InvRootOfTrust> for nexus_types::inventory::RotState {
    fn from(row: InvRootOfTrust) -> Self {
        Self {
            time_collected: row.time_collected,
            source: row.source,
            active_slot: RotSlot::from(row.slot_active),
            persistent_boot_preference: RotSlot::from(
                row.slot_boot_pref_persistent,
            ),
            pending_persistent_boot_preference: row
                .slot_boot_pref_persistent_pending
                .map(RotSlot::from),
            transient_boot_preference: row
                .slot_boot_pref_transient
                .map(RotSlot::from),
            slot_a_sha3_256_digest: row.slot_a_sha3_256,
            slot_b_sha3_256_digest: row.slot_b_sha3_256,
            stage0_digest: row.stage0_fwid,
            stage0next_digest: row.stage0next_fwid,

            slot_a_error: row
                .slot_a_error
                .map(nexus_types::inventory::RotImageError::from),
            slot_b_error: row
                .slot_b_error
                .map(nexus_types::inventory::RotImageError::from),
            stage0_error: row
                .stage0_error
                .map(nexus_types::inventory::RotImageError::from),
            stage0next_error: row
                .stage0next_error
                .map(nexus_types::inventory::RotImageError::from),
        }
    }
}

/// See [`nexus_types::inventory::HostPhase1ActiveSlot`].
#[derive(Queryable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_host_phase_1_active_slot)]
pub struct InvHostPhase1ActiveSlot {
    pub inv_collection_id: Uuid,
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub slot: HwM2Slot,
}

impl From<InvHostPhase1ActiveSlot> for HostPhase1ActiveSlot {
    fn from(value: InvHostPhase1ActiveSlot) -> Self {
        Self {
            time_collected: value.time_collected,
            source: value.source,
            slot: value.slot.into(),
        }
    }
}

/// See [`nexus_types::inventory::HostPhase1FlashHash`].
#[derive(Queryable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_host_phase_1_flash_hash)]
pub struct InvHostPhase1FlashHash {
    pub inv_collection_id: Uuid,
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub slot: HwM2Slot,
    pub hash: ArtifactHash,
}

/// See [`nexus_types::inventory::CabooseFound`].
#[derive(Queryable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_caboose)]
pub struct InvCaboose {
    pub inv_collection_id: Uuid,
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub which: CabooseWhich,
    pub sw_caboose_id: Uuid,
}

/// See [`nexus_types::inventory::RotPageFound`].
#[derive(Queryable, Clone, Debug, Selectable)]
#[diesel(table_name = inv_root_of_trust_page)]
pub struct InvRotPage {
    pub inv_collection_id: Uuid,
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,

    pub which: RotPageWhich,
    pub sw_root_of_trust_page_id: Uuid,
}

// See [`nexus_types::inventory::SledRole`].
impl_enum_type!(
    SledRoleEnum:

    #[derive(
        Copy,
        Clone,
        Debug,
        AsExpression,
        FromSqlRow,
        PartialOrd,
        Ord,
        PartialEq,
        Eq
    )]
    pub enum SledRole;

    // Enum values
    Gimlet => b"gimlet"
    Scrimlet =>  b"scrimlet"
);

impl From<sled_agent_types::inventory::SledRole> for SledRole {
    fn from(value: sled_agent_types::inventory::SledRole) -> Self {
        match value {
            sled_agent_types::inventory::SledRole::Gimlet => SledRole::Gimlet,
            sled_agent_types::inventory::SledRole::Scrimlet => {
                SledRole::Scrimlet
            }
        }
    }
}

impl From<SledRole> for sled_agent_types::inventory::SledRole {
    fn from(value: SledRole) -> Self {
        match value {
            SledRole::Gimlet => sled_agent_types::inventory::SledRole::Gimlet,
            SledRole::Scrimlet => {
                sled_agent_types::inventory::SledRole::Scrimlet
            }
        }
    }
}

/// See [`nexus_types::inventory::SledAgent`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_sled_agent)]
pub struct InvSledAgent {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,
    pub sled_id: DbTypedUuid<SledKind>,
    pub hw_baseboard_id: Option<DbTypedUuid<DbBaseboardKind>>,
    pub sled_agent_ip: ipv6::Ipv6Addr,
    pub sled_agent_port: SqlU16,
    pub sled_role: SledRole,
    pub usable_hardware_threads: SqlU32,
    pub usable_physical_ram: ByteCount,
    pub cpu_family: SledCpuFamily,
    pub reservoir_size: ByteCount,
    // Soft foreign key to an `InvOmicronSledConfig`
    pub ledgered_sled_config: Option<DbTypedUuid<OmicronSledConfigKind>>,

    #[diesel(embed)]
    pub reconciler_status: InvConfigReconcilerStatus,

    #[diesel(embed)]
    pub file_source_resolver: InvOmicronFileSourceResolver,

    instance_manager_update_disposition: Option<DbInvSledUpdateDisposition>,
    instance_manager_num_registered_vmms: SqlU32,

    pub rack_id: DbTypedUuid<RackKind>,

    // database representation of `WicketSshAuthStatus`:
    //
    // `WicketSshAuthStatus::NoSwitchZone` <=> (None, None)
    // `WicketSshAuthStatus::SwitchZone { gen, err }` => (Some(gen), err)
    //
    // db constraint rejects (None, Some(_))
    wicket_ssh_auth_effective_gen:
        Option<DbTypedGeneration<WicketSshAuthGenerationKind>>,
    wicket_ssh_auth_last_error: Option<String>,
}

/// Helper for breaking a [`WicketSshAuthStatus`] up into its DB columns.
#[derive(Debug, Clone)]
pub struct InvWicketSshAuthStatusCols {
    pub wicket_ssh_auth_effective_gen:
        Option<DbTypedGeneration<WicketSshAuthGenerationKind>>,
    pub wicket_ssh_auth_last_error: Option<String>,
}

impl From<WicketSshAuthStatus> for InvWicketSshAuthStatusCols {
    fn from(status: WicketSshAuthStatus) -> Self {
        match status {
            WicketSshAuthStatus::NoSwitchZone => Self {
                wicket_ssh_auth_effective_gen: None,
                wicket_ssh_auth_last_error: None,
            },
            WicketSshAuthStatus::SwitchZone {
                effective_auth_gen,
                last_error,
            } => Self {
                wicket_ssh_auth_effective_gen: Some(effective_auth_gen.into()),
                wicket_ssh_auth_last_error: last_error,
            },
        }
    }
}

/// Helper for breaking an [`InstanceManagerStatus`] up into its DB columns.
#[derive(Debug, Clone, Copy)]
pub struct InvInstanceManagerStatusCols {
    pub update_disposition: Option<DbInvSledUpdateDisposition>,
    pub num_registered_vmms: SqlU32,
}

impl TryFrom<InstanceManagerStatus> for InvInstanceManagerStatusCols {
    type Error = anyhow::Error;

    fn try_from(status: InstanceManagerStatus) -> Result<Self, Self::Error> {
        let InstanceManagerStatus { update_disposition, num_registered_vmms } =
            status;

        // "no config" becomes NULL; `Known(_)` becomes non-NULL.
        let update_disposition = match update_disposition {
            CurrentUpdateDisposition::ConfigNotAvailable => None,
            CurrentUpdateDisposition::Known(disposition) => {
                Some(disposition.into())
            }
        };

        // We never expect this to fail; there are many practial limits to the
        // number of VMMs registered on a sled far lower than `u32::MAX`.
        let num_registered_vmms =
            SqlU32::new(u32::try_from(num_registered_vmms).map_err(|_| {
                anyhow!(
                    "inventory claims there are {num_registered_vmms} \
                     on a sled; this doesn't fit in a SqlU32"
                )
            })?);

        Ok(Self { update_disposition, num_registered_vmms })
    }
}

impl From<InvInstanceManagerStatusCols> for InstanceManagerStatus {
    fn from(cols: InvInstanceManagerStatusCols) -> Self {
        let InvInstanceManagerStatusCols {
            update_disposition,
            num_registered_vmms,
        } = cols;

        // See the comments in the `From<InstanceManagerStatus>` impl; we do the
        // reverse here.
        let update_disposition = match update_disposition {
            None => CurrentUpdateDisposition::ConfigNotAvailable,
            Some(disposition) => {
                CurrentUpdateDisposition::Known(disposition.into())
            }
        };

        // usize can always contain a u32; saturate instead of unwrapping to
        // suppress the error branch.
        let num_registered_vmms: u32 = *num_registered_vmms;
        let num_registered_vmms =
            usize::try_from(num_registered_vmms).unwrap_or(usize::MAX);

        InstanceManagerStatus { update_disposition, num_registered_vmms }
    }
}

/// See [`sled_agent_types::inventory::ConfigReconcilerInventoryStatus`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_sled_agent)]
pub struct InvConfigReconcilerStatus {
    pub reconciler_status_kind: InvConfigReconcilerStatusKind,
    // Soft foreign key to an `InvOmicronSledConfig`. May or may not be the same
    // as either of the other sled config keys above. Only populated if
    // `reconciler_status_kind` is `Running`.
    pub reconciler_status_sled_config:
        Option<DbTypedUuid<OmicronSledConfigKind>>,
    // Interpretation varies based on `reconciler_status_kind`:
    //
    // * `NotYetRun` - always `None`
    // * `Running` - `started_at` time
    // * `Idle` - `completed_at` time
    pub reconciler_status_timestamp: Option<DateTime<Utc>>,
    // Interpretation varies based on `reconciler_status_kind`:
    //
    // * `NotYetRun` - always `None`
    // * `Running` - `running_for` duration
    // * `Idle` - `ran_for` duration
    pub reconciler_status_duration_secs: Option<f64>,
}

impl InvConfigReconcilerStatus {
    /// Convert `self` to a [`ConfigReconcilerInventoryStatus`].
    ///
    /// `get_config` should perform the lookup of a serialized
    /// `OmicronSledConfig` given its ID. It will be called only if `self.kind`
    /// is `InvConfigReconcilerStatusKind::Running`; the other variants do not
    /// carry a sled config ID.
    pub fn to_status<F>(
        &self,
        get_config: F,
    ) -> anyhow::Result<ConfigReconcilerInventoryStatus>
    where
        F: FnOnce(&OmicronSledConfigUuid) -> Option<OmicronSledConfig>,
    {
        let status = match self.reconciler_status_kind {
            InvConfigReconcilerStatusKind::NotYetRun => {
                ConfigReconcilerInventoryStatus::NotYetRun
            }
            InvConfigReconcilerStatusKind::Running => {
                let config_id = self.reconciler_status_sled_config.context(
                    "missing reconciler status sled config for kind 'running'",
                )?;
                let config = get_config(&config_id.into())
                    .context("missing sled config we should have fetched")?;
                ConfigReconcilerInventoryStatus::Running {
                    config: Box::new(config),
                    started_at: self.reconciler_status_timestamp.context(
                        "missing reconciler status timestamp \
                         for kind 'running'",
                    )?,
                    running_for: Duration::from_secs_f64(
                        self.reconciler_status_duration_secs.context(
                            "missing reconciler status duration \
                             for kind 'running'",
                        )?,
                    ),
                }
            }
            InvConfigReconcilerStatusKind::Idle => {
                ConfigReconcilerInventoryStatus::Idle {
                    completed_at: self.reconciler_status_timestamp.context(
                        "missing reconciler status timestamp for kind 'idle'",
                    )?,
                    ran_for: Duration::from_secs_f64(
                        self.reconciler_status_duration_secs.context(
                            "missing reconciler status duration \
                             for kind 'idle'",
                        )?,
                    ),
                }
            }
        };
        Ok(status)
    }
}

// See [`sled_agent_types::inventory::ConfigReconcilerInventoryStatus`].
impl_enum_type!(
    InvConfigReconcilerStatusKindEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum InvConfigReconcilerStatusKind;

    // Enum values
    NotYetRun => b"not-yet-run"
    Running => b"running"
    Idle => b"idle"
);

/// See [`sled_agent_types::inventory::ConfigReconcilerInventory`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_sled_config_reconciler)]
pub struct InvSledConfigReconciler {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub last_reconciled_config: DbTypedUuid<OmicronSledConfigKind>,
    boot_disk_slot: Option<SqlU8>,
    boot_disk_error: Option<String>,
    pub boot_partition_a_error: Option<String>,
    pub boot_partition_b_error: Option<String>,
    #[diesel(embed)]
    pub remove_mupdate_override: InvRemoveMupdateOverride,
}

impl InvSledConfigReconciler {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        last_reconciled_config: OmicronSledConfigUuid,
        boot_disk: Result<M2Slot, String>,
        boot_partition_a_error: Option<String>,
        boot_partition_b_error: Option<String>,
        remove_mupdate_override: InvRemoveMupdateOverride,
    ) -> Self {
        // TODO-cleanup We should use `HwM2Slot` instead of integers for this
        // column: https://github.com/oxidecomputer/omicron/issues/8642
        let (boot_disk_slot, boot_disk_error) = match boot_disk {
            Ok(M2Slot::A) => (Some(SqlU8(0)), None),
            Ok(M2Slot::B) => (Some(SqlU8(1)), None),
            Err(err) => (None, Some(err)),
        };

        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            last_reconciled_config: last_reconciled_config.into(),
            boot_disk_slot,
            boot_disk_error,
            boot_partition_a_error,
            boot_partition_b_error,
            remove_mupdate_override,
        }
    }

    pub fn boot_disk(&self) -> anyhow::Result<Result<M2Slot, String>> {
        match (self.boot_disk_slot.as_deref(), self.boot_disk_error.as_ref()) {
            (Some(0), None) => Ok(Ok(M2Slot::A)),
            (Some(1), None) => Ok(Ok(M2Slot::B)),
            (Some(n), None) => {
                bail!(
                    "inv_sled_config_reconciler CHECK constraint violated \
                     (collection {}, sled {}): \
                     boot_disk_slot other than 0 or 1: {n}",
                    self.inv_collection_id,
                    self.sled_id,
                );
            }
            (None, Some(err)) => Ok(Err(err.clone())),
            (None, None) => {
                bail!(
                    "inv_sled_config_reconciler CHECK constraint violated \
                     (collection {}, sled {}): \
                     neither boot_disk_slot nor boot_disk_error set",
                    self.inv_collection_id,
                    self.sled_id,
                );
            }
            (Some(_), Some(_)) => {
                bail!(
                    "inv_sled_config_reconciler CHECK constraint violated \
                     (collection {}, sled {}): \
                     both boot_disk_slot and boot_disk_error set",
                    self.inv_collection_id,
                    self.sled_id,
                );
            }
        }
    }
}

// See [`sled_agent_types::inventory::DbRemoveMupdateOverrideBootSuccess`].
impl_enum_type!(
    RemoveMupdateOverrideBootSuccessEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum DbRemoveMupdateOverrideBootSuccess;

    // Enum values
    Cleared => b"cleared"
    NoOverride => b"no-override"
);

impl From<RemoveMupdateOverrideBootSuccessInventory>
    for DbRemoveMupdateOverrideBootSuccess
{
    fn from(value: RemoveMupdateOverrideBootSuccessInventory) -> Self {
        match value {
            RemoveMupdateOverrideBootSuccessInventory::Removed => Self::Cleared,
            RemoveMupdateOverrideBootSuccessInventory::NoOverride => {
                Self::NoOverride
            }
        }
    }
}

impl From<DbRemoveMupdateOverrideBootSuccess>
    for RemoveMupdateOverrideBootSuccessInventory
{
    fn from(value: DbRemoveMupdateOverrideBootSuccess) -> Self {
        match value {
            DbRemoveMupdateOverrideBootSuccess::Cleared => Self::Removed,
            DbRemoveMupdateOverrideBootSuccess::NoOverride => Self::NoOverride,
        }
    }
}

/// See [`sled_agent_types::inventory::RemoveMupdateOverrideInventory`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_sled_config_reconciler)]
pub struct InvRemoveMupdateOverride {
    // NOTE: the column names start with "clear_" for legacy reasons. Prefer
    // "remove" in the future.
    #[diesel(column_name = clear_mupdate_override_boot_success)]
    pub boot_success: Option<DbRemoveMupdateOverrideBootSuccess>,

    #[diesel(column_name = clear_mupdate_override_boot_error)]
    pub boot_error: Option<String>,

    #[diesel(column_name = clear_mupdate_override_non_boot_message)]
    pub non_boot_message: Option<String>,
}

impl InvRemoveMupdateOverride {
    pub fn new(
        remove_mupdate_override: Option<&RemoveMupdateOverrideInventory>,
    ) -> Self {
        let boot_success = remove_mupdate_override.and_then(|inv| {
            inv.boot_disk_result.as_ref().ok().map(|v| v.clone().into())
        });
        let boot_error = remove_mupdate_override
            .and_then(|inv| inv.boot_disk_result.as_ref().err().cloned());
        let non_boot_message =
            remove_mupdate_override.map(|inv| inv.non_boot_message.clone());

        Self { boot_success, boot_error, non_boot_message }
    }

    pub fn into_inventory(
        self,
    ) -> anyhow::Result<Option<RemoveMupdateOverrideInventory>> {
        match self {
            Self {
                boot_success: Some(success),
                boot_error: None,
                non_boot_message: Some(non_boot_message),
            } => Ok(Some(RemoveMupdateOverrideInventory {
                boot_disk_result: Ok(success.into()),
                non_boot_message,
            })),
            Self {
                boot_success: None,
                boot_error: Some(boot_error),
                non_boot_message: Some(non_boot_message),
            } => Ok(Some(RemoveMupdateOverrideInventory {
                boot_disk_result: Err(boot_error),
                non_boot_message,
            })),
            Self {
                boot_success: None,
                boot_error: None,
                non_boot_message: None,
            } => Ok(None),
            this => Err(anyhow!(
                "inv_sled_config_reconciler CHECK constraint violated: \
                 clear mupdate override columns are not consistent: {this:?}"
            )),
        }
    }
}

/// See [`sled_agent_types::inventory::BootPartitionDetails`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_sled_boot_partition)]
pub struct InvSledBootPartition {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    /// This field is `pub` so `nexus-db-queries` can use it during pagination;
    /// consumers of this type probably want the `slot()` method instead to
    /// convert this value to an [`M2Slot`].
    pub boot_disk_slot: SqlU8,
    artifact_hash: ArtifactHash,
    artifact_size: i64,
    header_flags: i64,
    header_data_size: i64,
    header_image_size: i64,
    header_target_size: i64,
    header_sha256: ArtifactHash,
    header_image_name: String,
}

impl InvSledBootPartition {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        boot_disk_slot: M2Slot,
        details: BootPartitionDetails,
    ) -> Self {
        let boot_disk_slot = match boot_disk_slot {
            M2Slot::A => 0,
            M2Slot::B => 1,
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            boot_disk_slot: SqlU8(boot_disk_slot),
            artifact_hash: ArtifactHash(details.artifact_hash),
            // We use `as i64` because we don't want to throw errors if any of
            // these fields happen to have their high bit set, and we don't care
            // that that might produce negative numbers in the DB. E.g., we
            // never need to order columns based on any of these values; we only
            // want to faithfully store and load them. My kingdom for unsigned
            // integers in SQL.
            artifact_size: details.artifact_size as i64,
            header_flags: details.header.flags as i64,
            header_data_size: details.header.data_size as i64,
            header_image_size: details.header.image_size as i64,
            header_target_size: details.header.target_size as i64,
            header_sha256: ArtifactHash(ExternalArtifactHash(
                details.header.sha256,
            )),
            header_image_name: details.header.image_name,
        }
    }

    pub fn slot(&self) -> anyhow::Result<M2Slot> {
        match *self.boot_disk_slot {
            0 => Ok(M2Slot::A),
            1 => Ok(M2Slot::B),
            n => bail!(
                "inv_sled_boot_partition CHECK constraint violated \
                 (collection {}, sled {}): \
                 boot_disk_slot other than 0 or 1: {n}",
                self.inv_collection_id,
                self.sled_id,
            ),
        }
    }
}

impl From<InvSledBootPartition> for BootPartitionDetails {
    fn from(value: InvSledBootPartition) -> Self {
        Self {
            artifact_hash: *value.artifact_hash,
            artifact_size: value.artifact_size as usize,
            header: BootImageHeader {
                flags: value.header_flags as u64,
                data_size: value.header_data_size as u64,
                image_size: value.header_image_size as u64,
                target_size: value.header_target_size as u64,
                sha256: value.header_sha256.0.0,
                image_name: value.header_image_name,
            },
        }
    }
}

impl InvSledAgent {
    /// Construct a new `InvSledAgent`.
    pub fn new_without_baseboard(
        collection_id: CollectionUuid,
        sled_agent: &nexus_types::inventory::SledAgent,
        ledgered_sled_config: Option<OmicronSledConfigUuid>,
        reconciler_status: InvConfigReconcilerStatus,
        file_source_resolver: InvOmicronFileSourceResolver,
        rack_id: DbTypedUuid<RackKind>,
    ) -> Result<InvSledAgent, anyhow::Error> {
        // It's irritating to have to check this case at runtime.  The challenge
        // is that if this sled agent does have a baseboard id, we don't know
        // what its (SQL) id is.  The only way to get it is to query it from
        // the database.  As a result, the caller takes a wholly different code
        // path for that case that doesn't even involve constructing one of
        // these objects.  (In fact, we never see the id in Rust.)
        //
        // To check this at compile time, we'd have to bifurcate
        // `nexus_types::inventory::SledAgent` into an enum with two variants:
        // one with a baseboard id and one without.  This would muck up all the
        // other consumers of this type, just for a highly database-specific
        // concern.
        if sled_agent.baseboard_id.is_some() {
            Err(anyhow!(
                "attempted to directly insert InvSledAgent with \
                non-null baseboard id"
            ))
        } else {
            let InvInstanceManagerStatusCols {
                update_disposition: instance_manager_update_disposition,
                num_registered_vmms: instance_manager_num_registered_vmms,
            } = sled_agent.instance_manager_status.try_into()?;

            let InvWicketSshAuthStatusCols {
                wicket_ssh_auth_effective_gen,
                wicket_ssh_auth_last_error,
            } = sled_agent.wicket_ssh_auth_status.clone().into();

            Ok(InvSledAgent {
                inv_collection_id: collection_id.into(),
                time_collected: sled_agent.time_collected,
                source: sled_agent.source.clone(),
                sled_id: sled_agent.sled_id.into(),
                hw_baseboard_id: None,
                sled_agent_ip: ipv6::Ipv6Addr::from(
                    *sled_agent.sled_agent_address.ip(),
                ),
                sled_agent_port: SqlU16(sled_agent.sled_agent_address.port()),
                sled_role: SledRole::from(sled_agent.sled_role),
                usable_hardware_threads: SqlU32(
                    sled_agent.usable_hardware_threads,
                ),
                usable_physical_ram: ByteCount::from(
                    sled_agent.usable_physical_ram,
                ),
                cpu_family: sled_agent.cpu_family.into(),
                reservoir_size: ByteCount::from(sled_agent.reservoir_size),
                ledgered_sled_config: ledgered_sled_config.map(From::from),
                reconciler_status,
                file_source_resolver,
                instance_manager_update_disposition,
                instance_manager_num_registered_vmms,
                rack_id,
                wicket_ssh_auth_effective_gen,
                wicket_ssh_auth_last_error,
            })
        }
    }

    /// Reassemble an [`InstanceManagerStatus`] from the database
    /// representation held by `self`.
    pub fn instance_manager_status(&self) -> InstanceManagerStatus {
        InvInstanceManagerStatusCols {
            update_disposition: self.instance_manager_update_disposition,
            num_registered_vmms: self.instance_manager_num_registered_vmms,
        }
        .into()
    }

    /// Reassemble a [`WicketSshAuthStatus`] from the database representation
    /// held by `self`.
    pub fn wicket_ssh_auth_status(&self) -> WicketSshAuthStatus {
        match self.wicket_ssh_auth_effective_gen {
            None => WicketSshAuthStatus::NoSwitchZone,
            Some(effective_auth_gen) => WicketSshAuthStatus::SwitchZone {
                effective_auth_gen: effective_auth_gen.into(),
                last_error: self.wicket_ssh_auth_last_error.clone(),
            },
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_last_reconciliation_disk_result)]
pub struct InvLastReconciliationDiskResult {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub disk_id: DbTypedUuid<omicron_uuid_kinds::PhysicalDiskKind>,
    pub error_message: Option<String>,
}

impl InvLastReconciliationDiskResult {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        disk_id: PhysicalDiskUuid,
        result: ConfigReconcilerInventoryResult,
    ) -> Self {
        let error_message = match result {
            ConfigReconcilerInventoryResult::Ok => None,
            ConfigReconcilerInventoryResult::Err { message } => Some(message),
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            disk_id: disk_id.into(),
            error_message,
        }
    }
}

impl From<InvLastReconciliationDiskResult> for ConfigReconcilerInventoryResult {
    fn from(result: InvLastReconciliationDiskResult) -> Self {
        match result.error_message {
            None => Self::Ok,
            Some(message) => Self::Err { message },
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_single_measurements)]
pub struct InvSingleMeasurements {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,

    pub path: String,
    pub error_message: Option<String>,
}

impl InvSingleMeasurements {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        path: String,
        result: ConfigReconcilerInventoryResult,
    ) -> Self {
        let error_message = match result {
            ConfigReconcilerInventoryResult::Ok => None,
            ConfigReconcilerInventoryResult::Err { message } => Some(message),
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),

            path,
            error_message,
        }
    }
}

impl From<InvSingleMeasurements> for SingleMeasurementInventory {
    fn from(row: InvSingleMeasurements) -> Self {
        Self {
            path: row.path.into(),
            result: match row.error_message {
                None => ConfigReconcilerInventoryResult::Ok,
                Some(message) => {
                    ConfigReconcilerInventoryResult::Err { message }
                }
            },
        }
    }
}

impl From<InvSingleMeasurements> for ConfigReconcilerInventoryResult {
    fn from(result: InvSingleMeasurements) -> Self {
        match result.error_message {
            None => Self::Ok,
            Some(message) => Self::Err { message },
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_last_reconciliation_dataset_result)]
pub struct InvLastReconciliationDatasetResult {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub dataset_id: DbTypedUuid<DatasetKind>,
    pub error_message: Option<String>,
}

impl InvLastReconciliationDatasetResult {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        dataset_id: DatasetUuid,
        result: ConfigReconcilerInventoryResult,
    ) -> Self {
        let error_message = match result {
            ConfigReconcilerInventoryResult::Ok => None,
            ConfigReconcilerInventoryResult::Err { message } => Some(message),
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            dataset_id: dataset_id.into(),
            error_message,
        }
    }
}

impl From<InvLastReconciliationDatasetResult>
    for ConfigReconcilerInventoryResult
{
    fn from(result: InvLastReconciliationDatasetResult) -> Self {
        match result.error_message {
            None => Self::Ok,
            Some(message) => Self::Err { message },
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_last_reconciliation_orphaned_dataset)]
pub struct InvLastReconciliationOrphanedDataset {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pool_id: DbTypedUuid<ZpoolKind>,
    kind: crate::DatasetKind,
    zone_name: String,
    pub reason: String,
    pub id: Option<DbTypedUuid<DatasetKind>>,
    pub mounted: bool,
    pub available: ByteCount,
    pub used: ByteCount,
}

impl InvLastReconciliationOrphanedDataset {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        orphan: OrphanedDataset,
    ) -> Self {
        let OrphanedDataset { name, reason, id, mounted, available, used } =
            orphan;
        let (pool, kind) = name.into_parts();

        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            pool_id: pool.id().into(),
            kind: (&kind).into(),
            zone_name: kind.zone_name().map(String::from).unwrap_or_default(),
            reason,
            id: id.map(From::from),
            mounted,
            available: ByteCount(available),
            used: ByteCount(used),
        }
    }
}

impl TryFrom<InvLastReconciliationOrphanedDataset> for OrphanedDataset {
    type Error = omicron_common::api::external::Error;

    fn try_from(
        row: InvLastReconciliationOrphanedDataset,
    ) -> Result<Self, Self::Error> {
        let pool = ZpoolName::new_external(row.pool_id.into());
        // See comment in `dbinit.sql`; we treat the empty string as "no zone
        // name" so the zone name can be a part of the primary key, but need to
        // convert that back into an option here for `try_into_api()`.
        let zone_name =
            if row.zone_name.is_empty() { None } else { Some(row.zone_name) };
        let kind = crate::DatasetKind::try_into_api(row.kind, zone_name)?;
        let name = DatasetName::new(pool, kind);
        Ok(Self {
            name,
            reason: row.reason,
            id: row.id.map(From::from),
            mounted: row.mounted,
            available: *row.available,
            used: *row.used,
        })
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_last_reconciliation_zone_result)]
pub struct InvLastReconciliationZoneResult {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub zone_id: DbTypedUuid<omicron_uuid_kinds::OmicronZoneKind>,
    pub error_message: Option<String>,
}

impl InvLastReconciliationZoneResult {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        zone_id: OmicronZoneUuid,
        result: ConfigReconcilerInventoryResult,
    ) -> Self {
        let error_message = match result {
            ConfigReconcilerInventoryResult::Ok => None,
            ConfigReconcilerInventoryResult::Err { message } => Some(message),
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            zone_id: zone_id.into(),
            error_message,
        }
    }
}

impl From<InvLastReconciliationZoneResult> for ConfigReconcilerInventoryResult {
    fn from(result: InvLastReconciliationZoneResult) -> Self {
        match result.error_message {
            None => Self::Ok,
            Some(message) => Self::Err { message },
        }
    }
}

// See [`omicron_common::update::OmicronInstallManifestSource`].
impl_enum_type!(
    InvZoneManifestSourceEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum InvZoneManifestSourceEnum;

    // Enum values
    Installinator => b"installinator"
    SledAgent => b"sled-agent"
);

/// Rows corresponding to the zone image resolver in `inv_sled_agent`.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_sled_agent)]
pub struct InvOmicronFileSourceResolver {
    pub zone_manifest_boot_disk_path: String,
    pub zone_manifest_source: Option<InvZoneManifestSourceEnum>,
    pub zone_manifest_mupdate_id: Option<DbTypedUuid<MupdateKind>>,
    pub zone_manifest_boot_disk_error: Option<String>,

    pub measurement_manifest_boot_disk_path: String,
    pub measurement_manifest_source: Option<InvZoneManifestSourceEnum>,
    pub measurement_manifest_mupdate_id: Option<DbTypedUuid<MupdateKind>>,
    pub measurement_manifest_boot_disk_error: Option<String>,

    pub mupdate_override_boot_disk_path: String,
    pub mupdate_override_id: Option<DbTypedUuid<MupdateOverrideKind>>,
    pub mupdate_override_boot_disk_error: Option<String>,
}

impl InvOmicronFileSourceResolver {
    /// Construct a new `InvOmicronFileSourceResolver`.
    pub fn new(inv: &OmicronFileSourceResolverInventory) -> Self {
        let zone_manifest_boot_disk_path =
            inv.zone_manifest.boot_disk_path.clone().into();
        let (
            zone_manifest_source,
            zone_manifest_mupdate_id,
            zone_manifest_boot_disk_error,
        ) = match &inv.zone_manifest.boot_inventory {
            Ok(manifest) => match manifest.source {
                OmicronInstallManifestSource::Installinator { mupdate_id } => (
                    Some(InvZoneManifestSourceEnum::Installinator),
                    Some(mupdate_id.into()),
                    None,
                ),
                OmicronInstallManifestSource::SledAgent => {
                    (Some(InvZoneManifestSourceEnum::SledAgent), None, None)
                }
            },
            Err(error) => (None, None, Some(error.to_string())),
        };

        let measurement_manifest_boot_disk_path =
            inv.measurement_manifest.boot_disk_path.clone().into();
        let (
            measurement_manifest_source,
            measurement_manifest_mupdate_id,
            measurement_manifest_boot_disk_error,
        ) = match &inv.measurement_manifest.boot_inventory {
            Ok(manifest) => match manifest.source {
                OmicronInstallManifestSource::Installinator { mupdate_id } => (
                    Some(InvZoneManifestSourceEnum::Installinator),
                    Some(mupdate_id.into()),
                    None,
                ),
                OmicronInstallManifestSource::SledAgent => {
                    (Some(InvZoneManifestSourceEnum::SledAgent), None, None)
                }
            },
            Err(error) => (None, None, Some(error.to_string())),
        };

        let mupdate_override_boot_disk_path =
            inv.mupdate_override.boot_disk_path.clone().into();
        let mupdate_override_id = inv
            .mupdate_override
            .boot_override
            .as_ref()
            .ok()
            .cloned()
            .flatten()
            .map(|inv| inv.mupdate_override_id.into());
        let mupdate_override_boot_disk_error =
            inv.mupdate_override.boot_override.as_ref().err().cloned();

        Self {
            zone_manifest_boot_disk_path,
            zone_manifest_source,
            zone_manifest_mupdate_id,
            zone_manifest_boot_disk_error,
            measurement_manifest_boot_disk_path,
            measurement_manifest_source,
            measurement_manifest_mupdate_id,
            measurement_manifest_boot_disk_error,
            mupdate_override_boot_disk_path,
            mupdate_override_id,
            mupdate_override_boot_disk_error,
        }
    }

    /// Convert self into the inventory type.
    pub fn into_inventory(
        self,
        artifacts: Option<IdOrdMap<ZoneArtifactInventory>>,
        measurement_artifacts: Option<IdOrdMap<ZoneArtifactInventory>>,
        zone_manifest_non_boot: Option<IdOrdMap<ManifestNonBootInventory>>,
        measurement_manifest_non_boot: Option<
            IdOrdMap<ManifestNonBootInventory>,
        >,
        mupdate_override_non_boot: Option<
            IdOrdMap<MupdateOverrideNonBootInventory>,
        >,
    ) -> anyhow::Result<OmicronFileSourceResolverInventory> {
        // Build up the ManifestInventory struct.
        let zone_manifest = {
            let boot_inventory = if let Some(error) =
                self.zone_manifest_boot_disk_error
            {
                Err(error)
            } else {
                let source = match self.zone_manifest_source {
                    Some(InvZoneManifestSourceEnum::Installinator) => {
                        OmicronInstallManifestSource::Installinator {
                            mupdate_id: self
                                .zone_manifest_mupdate_id
                                .context(
                                    "illegal database state (CHECK constraint broken?!): \
                                     if the source is Installinator, then the \
                                     db schema guarantees that mupdate_id is Some",
                                )?
                                .into(),
                        }
                    }
                    Some(InvZoneManifestSourceEnum::SledAgent) => {
                        OmicronInstallManifestSource::SledAgent
                    }
                    None => {
                        bail!(
                            "illegal database state (CHECK constraint broken?!): \
                             if the source is None, then the db schema guarantees \
                             that there was an error",
                        )
                    }
                };

                Ok(ManifestBootInventory {
                    source,
                    // Artifacts might really be None in case no zones were found.
                    // (This is unusual but permitted by the data model, so any
                    // checks around this should happen at a higher level.)
                    artifacts: artifacts.unwrap_or_default(),
                })
            };

            ManifestInventory {
                boot_disk_path: self.zone_manifest_boot_disk_path.into(),
                boot_inventory,
                // This might be None if no non-boot disks were found.
                non_boot_status: zone_manifest_non_boot.unwrap_or_default(),
            }
        };

        let measurement_manifest = {
            let boot_inventory = if let Some(error) =
                self.measurement_manifest_boot_disk_error
            {
                Err(error)
            } else {
                let source = match self.measurement_manifest_source {
                    Some(InvZoneManifestSourceEnum::Installinator) => {
                        OmicronInstallManifestSource::Installinator {
                            mupdate_id: self
                                .measurement_manifest_mupdate_id
                                .context(
                                    "illegal database state (CHECK constraint broken?!): \
                                     if the source is Installinator, then the \
                                     db schema guarantees that mupdate_id is Some",
                                )?
                                .into(),
                        }
                    }
                    Some(InvZoneManifestSourceEnum::SledAgent) => {
                        OmicronInstallManifestSource::SledAgent
                    }
                    None => {
                        bail!(
                            "illegal database state (CHECK constraint broken?!): \
                             if the source is None, then the db schema guarantees \
                             that there was an error",
                        )
                    }
                };

                Ok(ManifestBootInventory {
                    source,
                    // Artifacts might really be None in case no zones were found.
                    // (This is unusual but permitted by the data model, so any
                    // checks around this should happen at a higher level.)
                    artifacts: measurement_artifacts.unwrap_or_default(),
                })
            };

            ManifestInventory {
                boot_disk_path: self.measurement_manifest_boot_disk_path.into(),
                boot_inventory,
                // This might be None if no non-boot disks were found.
                non_boot_status: measurement_manifest_non_boot
                    .unwrap_or_default(),
            }
        };

        // Build up the mupdate override struct.
        let boot_override = if let Some(error) =
            self.mupdate_override_boot_disk_error
        {
            Err(error)
        } else {
            let info = self.mupdate_override_id.map(|id| {
                MupdateOverrideBootInventory { mupdate_override_id: id.into() }
            });
            Ok(info)
        };

        let mupdate_override = MupdateOverrideInventory {
            boot_disk_path: self.mupdate_override_boot_disk_path.into(),
            boot_override,
            // This might be None if no non-boot disks were found.
            non_boot_status: mupdate_override_non_boot.unwrap_or_default(),
        };

        Ok(OmicronFileSourceResolverInventory {
            zone_manifest,
            measurement_manifest,
            mupdate_override,
        })
    }
}

/// Represents a measurement file entry from the measurement manifest on a sled.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_zone_manifest_measurement)]
pub struct InvZoneManifestMeasurement {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub measurement_file_name: String,
    pub path: String,
    pub expected_size: i64,
    pub expected_sha256: ArtifactHash,
    pub error: Option<String>,
}

impl InvZoneManifestMeasurement {
    pub fn new(
        collection_id: CollectionUuid,
        sled_id: SledUuid,
        artifact: &ZoneArtifactInventory,
    ) -> Self {
        Self {
            inv_collection_id: collection_id.into(),
            sled_id: sled_id.into(),
            measurement_file_name: artifact.file_name.clone(),
            path: artifact.path.clone().into(),
            expected_size: artifact.expected_size.try_into().unwrap(),
            expected_sha256: artifact.expected_hash.into(),
            error: artifact.status.as_ref().err().cloned(),
        }
    }
}

impl From<InvZoneManifestMeasurement> for ZoneArtifactInventory {
    fn from(row: InvZoneManifestMeasurement) -> Self {
        Self {
            file_name: row.measurement_file_name,
            path: row.path.into(),
            expected_size: row.expected_size.try_into().unwrap(),
            expected_hash: row.expected_sha256.into(),
            status: match row.error {
                None => Ok(()),
                Some(error) => Err(error),
            },
        }
    }
}

/// Represents a zone file entry from the zone manifest on a sled.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_zone_manifest_zone)]
pub struct InvZoneManifestZone {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub zone_file_name: String,
    pub path: String,
    pub expected_size: i64,
    pub expected_sha256: ArtifactHash,
    pub error: Option<String>,
}

impl InvZoneManifestZone {
    pub fn new(
        collection_id: CollectionUuid,
        sled_id: SledUuid,
        artifact: &ZoneArtifactInventory,
    ) -> Result<Self, anyhow::Error> {
        Ok(Self {
            inv_collection_id: collection_id.into(),
            sled_id: sled_id.into(),
            zone_file_name: artifact.file_name.clone(),
            path: artifact.path.clone().into(),
            expected_size: artifact.expected_size.try_into()?,
            expected_sha256: artifact.expected_hash.into(),
            error: artifact.status.as_ref().err().cloned(),
        })
    }
}

impl TryFrom<InvZoneManifestZone> for ZoneArtifactInventory {
    type Error = anyhow::Error;

    fn try_from(row: InvZoneManifestZone) -> Result<Self, Self::Error> {
        Ok(Self {
            file_name: row.zone_file_name,
            path: row.path.into(),
            expected_size: row.expected_size.try_into()?,
            expected_hash: row.expected_sha256.into(),
            status: match row.error {
                None => Ok(()),
                Some(error) => Err(error),
            },
        })
    }
}

/// Represents a non-boot zpool entry from the zone manifest on a sled.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_measurement_manifest_non_boot)]
pub struct InvMeasurementManifestNonBoot {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub non_boot_zpool_id: DbTypedUuid<InternalZpoolKind>,
    pub path: String,
    pub is_valid: bool,
    pub message: String,
}

impl InvMeasurementManifestNonBoot {
    pub fn new(
        collection_id: CollectionUuid,
        sled_id: SledUuid,
        non_boot: &ManifestNonBootInventory,
    ) -> Self {
        Self {
            inv_collection_id: collection_id.into(),
            sled_id: sled_id.into(),
            non_boot_zpool_id: non_boot.zpool_id.into(),
            path: non_boot.path.clone().into(),
            is_valid: non_boot.is_valid,
            message: non_boot.message.clone(),
        }
    }
}

impl From<InvMeasurementManifestNonBoot> for ManifestNonBootInventory {
    fn from(row: InvMeasurementManifestNonBoot) -> Self {
        Self {
            zpool_id: row.non_boot_zpool_id.into(),
            path: row.path.into(),
            is_valid: row.is_valid,
            message: row.message,
        }
    }
}

/// Represents a non-boot zpool entry from the zone manifest on a sled.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_zone_manifest_non_boot)]
pub struct InvZoneManifestNonBoot {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub non_boot_zpool_id: DbTypedUuid<InternalZpoolKind>,
    pub path: String,
    pub is_valid: bool,
    pub message: String,
}

impl InvZoneManifestNonBoot {
    pub fn new(
        collection_id: CollectionUuid,
        sled_id: SledUuid,
        non_boot: &ManifestNonBootInventory,
    ) -> Self {
        Self {
            inv_collection_id: collection_id.into(),
            sled_id: sled_id.into(),
            non_boot_zpool_id: non_boot.zpool_id.into(),
            path: non_boot.path.clone().into(),
            is_valid: non_boot.is_valid,
            message: non_boot.message.clone(),
        }
    }
}

impl From<InvZoneManifestNonBoot> for ManifestNonBootInventory {
    fn from(row: InvZoneManifestNonBoot) -> Self {
        Self {
            zpool_id: row.non_boot_zpool_id.into(),
            path: row.path.into(),
            is_valid: row.is_valid,
            message: row.message,
        }
    }
}

/// Represents a non-boot zpool entry from the mupdate override on a sled.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_mupdate_override_non_boot)]
pub struct InvMupdateOverrideNonBoot {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub non_boot_zpool_id: DbTypedUuid<InternalZpoolKind>,
    pub path: String,
    pub is_valid: bool,
    pub message: String,
}

impl InvMupdateOverrideNonBoot {
    pub fn new(
        collection_id: CollectionUuid,
        sled_id: SledUuid,
        non_boot: &MupdateOverrideNonBootInventory,
    ) -> Self {
        Self {
            inv_collection_id: collection_id.into(),
            sled_id: sled_id.into(),
            non_boot_zpool_id: non_boot.zpool_id.into(),
            path: non_boot.path.clone().into(),
            is_valid: non_boot.is_valid,
            message: non_boot.message.clone(),
        }
    }
}

impl From<InvMupdateOverrideNonBoot> for MupdateOverrideNonBootInventory {
    fn from(row: InvMupdateOverrideNonBoot) -> Self {
        Self {
            zpool_id: row.non_boot_zpool_id.into(),
            path: row.path.into(),
            is_valid: row.is_valid,
            message: row.message,
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_svc_enabled_not_online)]
pub struct InvSvcEnabledNotOnline {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub id: DbTypedUuid<SvcEnabledNotOnlineKind>,
    pub svcs_cmd_error: Option<String>,
    pub time_of_status: DateTime<Utc>,
}

impl InvSvcEnabledNotOnline {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        svcs_cmd_error: Option<String>,
        time_of_status: DateTime<Utc>,
    ) -> Self {
        // This ID is only used as a primary key, it's fine to generate it here.
        let id = to_db_typed_uuid(SvcEnabledNotOnlineUuid::new_v4());

        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            id,
            svcs_cmd_error,
            time_of_status,
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_svc_enabled_not_online_service)]
pub struct InvSvcEnabledNotOnlineService {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub id: DbTypedUuid<SvcEnabledNotOnlineServiceKind>,
    pub fmri: String,
    pub zone: String,
    pub state: InvSvcEnabledNotOnlineState,
}

impl InvSvcEnabledNotOnlineService {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        svc: SvcEnabledNotOnline,
    ) -> Self {
        let SvcEnabledNotOnline { fmri, zone, state } = svc;

        // This ID is only used as a primary key, it's fine to generate it here.
        let id = to_db_typed_uuid(SvcEnabledNotOnlineServiceUuid::new_v4());

        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            id,
            fmri,
            zone,
            state: state.into(),
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_svc_enabled_not_online_parse_error)]
pub struct InvSvcEnabledNotOnlineParseError {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub id: DbTypedUuid<SvcEnabledNotOnlineParseErrorKind>,
    pub error_message: String,
}

impl InvSvcEnabledNotOnlineParseError {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        error_message: String,
    ) -> Self {
        // This ID is only used as a primary key, it's fine to generate it here.
        let id = to_db_typed_uuid(SvcEnabledNotOnlineParseErrorUuid::new_v4());

        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            id,
            error_message,
        }
    }
}

impl_enum_type!(
    FmdInventoryErrorKindEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum FmdInventoryErrorKind;

    // Enum values
    FmdError => b"fmd_error"
    TooManyCases => b"too_many_cases"
    TooManyResources => b"too_many_resources"
);

impl From<sled_agent_types::inventory::FmdInventoryErrorKind>
    for FmdInventoryErrorKind
{
    fn from(value: sled_agent_types::inventory::FmdInventoryErrorKind) -> Self {
        use sled_agent_types::inventory::FmdInventoryErrorKind as ApiKind;
        match value {
            ApiKind::FmdError => FmdInventoryErrorKind::FmdError,
            ApiKind::TooManyCases => FmdInventoryErrorKind::TooManyCases,
            ApiKind::TooManyResources => {
                FmdInventoryErrorKind::TooManyResources
            }
        }
    }
}

impl From<FmdInventoryErrorKind>
    for sled_agent_types::inventory::FmdInventoryErrorKind
{
    fn from(value: FmdInventoryErrorKind) -> Self {
        use sled_agent_types::inventory::FmdInventoryErrorKind as ApiKind;
        match value {
            FmdInventoryErrorKind::FmdError => ApiKind::FmdError,
            FmdInventoryErrorKind::TooManyCases => ApiKind::TooManyCases,
            FmdInventoryErrorKind::TooManyResources => {
                ApiKind::TooManyResources
            }
        }
    }
}

/// One row per (collection, sled) recording the outcome of FMD inventory
/// collection. Both `error_kind` and `error_message` are `NULL` when the
/// daemon was queried successfully; both are set when collection failed.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_fmd_status)]
pub struct InvFmdStatus {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub error_kind: Option<FmdInventoryErrorKind>,
    pub error_message: Option<String>,
}

impl InvFmdStatus {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        result: &Result<FmdInventory, FmdInventoryError>,
    ) -> Self {
        let (error_kind, error_message) = match result {
            Ok(_) => (None, None),
            Err(err) => (Some(err.kind.into()), Some(err.message.clone())),
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            error_kind,
            error_message,
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_fmd_host_case)]
pub struct InvFmdHostCase {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub case_id: DbTypedUuid<FmdHostCaseKind>,
    pub code: String,
    pub url: String,
    pub event: Option<serde_json::Value>,
}

impl InvFmdHostCase {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        case: &FmdHostCase,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            case_id: case.uuid.into(),
            code: case.code.clone(),
            url: case.url.clone(),
            event: case.event.clone(),
        }
    }
}

impl From<InvFmdHostCase> for FmdHostCase {
    fn from(row: InvFmdHostCase) -> Self {
        Self {
            uuid: row.case_id.into(),
            code: row.code,
            url: row.url,
            event: row.event,
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_fmd_resource)]
pub struct InvFmdResource {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub resource_id: DbTypedUuid<FmdResourceKind>,
    pub fmri: String,
    pub case_id: DbTypedUuid<FmdHostCaseKind>,
    pub faulty: bool,
    pub unusable: bool,
    pub invisible: bool,
}

impl InvFmdResource {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        resource: &FmdResource,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            resource_id: resource.uuid.into(),
            fmri: resource.fmri.clone(),
            case_id: resource.case_id.into(),
            faulty: resource.faulty,
            unusable: resource.unusable,
            invisible: resource.invisible,
        }
    }
}

impl From<InvFmdResource> for FmdResource {
    fn from(row: InvFmdResource) -> Self {
        Self {
            uuid: row.resource_id.into(),
            fmri: row.fmri,
            case_id: row.case_id.into(),
            faulty: row.faulty,
            unusable: row.unusable,
            invisible: row.invisible,
        }
    }
}

// See [`nexus_types::inventory::PsuSlot`].
impl_enum_type!(
    InvPsuSlotEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum InvPsuSlot;

    Psu0 => b"PSU0"
    Psu1 => b"PSU1"
    Psu2 => b"PSU2"
    Psu3 => b"PSU3"
    Psu4 => b"PSU4"
    Psu5 => b"PSU5"
);

impl From<PsuSlot> for InvPsuSlot {
    fn from(value: PsuSlot) -> Self {
        match value {
            PsuSlot::Psu0 => Self::Psu0,
            PsuSlot::Psu1 => Self::Psu1,
            PsuSlot::Psu2 => Self::Psu2,
            PsuSlot::Psu3 => Self::Psu3,
            PsuSlot::Psu4 => Self::Psu4,
            PsuSlot::Psu5 => Self::Psu5,
        }
    }
}

impl From<InvPsuSlot> for PsuSlot {
    fn from(value: InvPsuSlot) -> Self {
        match value {
            InvPsuSlot::Psu0 => Self::Psu0,
            InvPsuSlot::Psu1 => Self::Psu1,
            InvPsuSlot::Psu2 => Self::Psu2,
            InvPsuSlot::Psu3 => Self::Psu3,
            InvPsuSlot::Psu4 => Self::Psu4,
            InvPsuSlot::Psu5 => Self::Psu5,
        }
    }
}

/// Represents a PSU observed in a PSC's inventory of the power shelf.
///
/// This record may represent one of the following possible states:
///
/// 1. `presence` is `NotPresent`, in which case, all the PMBus VPD fields *and*
///    `vpd_error` will be `None` (indicating that the inventory collector did
///    not attempt to read the device's VPD because it was not present),
/// 2. the PMBus VPD was read successfully, in which case the VPD fields will be
///    `Some`, and `vpd_error` will be `None`,
/// 3. the PSU was not `NotPresent`, but reading the PMBus VPD failed, in which
///    case, the VPD fields will be `None` and `vpd_error` will be `Some`.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_power_shelf_psu)]
pub struct InvPowerShelfPsu {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub time_collected: DateTime<Utc>,
    pub source: String,
    /// Baseboard ID of the PSC.
    pub psc_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    pub location: InvPsuSlot,
    pub presence: SpComponentPresence,
    /// The Hubris device type string in the SP's inventory. This identifies
    /// which Hubris driver is used to communicate with the PSU, and is a
    /// property of the SP's Hubris image, not a value reported by the PSU
    /// itself.
    ///
    /// For the model number reported by the PSU, use
    /// [`InvPowerShelfPsu::mfr_model`].
    pub hubris_device_type: String,

    // PMBus VPD fields
    pub mfr_id: Option<String>,
    pub mfr_model: Option<String>,
    pub mfr_location: Option<String>,
    pub mfr_revision: Option<String>,
    pub mfr_date: Option<String>,
    pub mfr_serial: Option<String>,

    /// `Some` if the inventory collector requested PMBus VPD from this PSU and
    /// the request failed. If this is `Some`, the VPD fields will be `None`.
    pub vpd_error: Option<String>,
}

impl TryFrom<InvPowerShelfPsu> for inventory::Psu {
    type Error = anyhow::Error;

    fn try_from(row: InvPowerShelfPsu) -> Result<Self> {
        let InvPowerShelfPsu {
            inv_collection_id: _,
            time_collected,
            source,
            psc_baseboard_id,
            location,
            presence,
            hubris_device_type,
            mfr_id,
            mfr_model,
            mfr_location,
            mfr_revision,
            mfr_date,
            mfr_serial,
            vpd_error,
        } = row;
        let slot = PsuSlot::from(location);

        let identity = match (
            mfr_id,
            mfr_model,
            mfr_location,
            mfr_revision,
            mfr_date,
            mfr_serial,
            vpd_error,
        ) {
            (
                Some(mfr_id),
                Some(mfr_model),
                Some(mfr_location),
                Some(mfr_revision),
                Some(mfr_date),
                Some(mfr_serial),
                None,
            ) => Some(Ok(inventory::PsuIdentity {
                mfr_id,
                mfr_model,
                mfr_revision,
                mfr_location,
                mfr_date,
                mfr_serial,
            })),
            (None, None, None, None, None, None, Some(error)) => {
                Some(Err(error))
            }
            (None, None, None, None, None, None, None) => None,
            _ => bail!(
                "inv_power_shelf_psu row for PSC {psc_baseboard_id} {slot} \
                 violates vpd_result_valid constraint: VPD fields and \
                 vpd_error are partially populated",
            ),
        };

        let status = inventory::PsuStatus::from_presence(presence.into());
        let state = match (status, identity) {
            (Some(status), Some(identity)) => {
                Some(inventory::PsuState { status, identity })
            }
            (None, None) => None,
            (Some(_), None) => bail!(
                "inv_power_shelf_psu row for PSC {psc_baseboard_id} {slot} \
                 violates vpd_result_valid constraint: presence is \
                 {presence:?}, but neither VPD nor vpd_error is present",
            ),
            (None, Some(_)) => bail!(
                "inv_power_shelf_psu row for PSC {psc_baseboard_id} {slot} \
                 violates vpd_result_valid constraint: presence is \
                 {presence:?}, but VPD or vpd_error is present",
            ),
        };

        Ok(Self { time_collected, source, slot, hubris_device_type, state })
    }
}

// See [`gateway_types::component::SpComponentPresence`].
impl_enum_type!(
    SpComponentPresenceEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum SpComponentPresence;

    // Enum values
    Present => b"present"
    NotPresent => b"not_present"
    Failed => b"failed"
    Unavailable => b"unavailable"
    Timeout => b"timeout"
    Error => b"error"
);

impl From<inventory::SpComponentPresence> for SpComponentPresence {
    fn from(value: inventory::SpComponentPresence) -> Self {
        match value {
            inventory::SpComponentPresence::Present => Self::Present,
            inventory::SpComponentPresence::NotPresent => Self::NotPresent,
            inventory::SpComponentPresence::Failed => Self::Failed,
            inventory::SpComponentPresence::Unavailable => Self::Unavailable,
            inventory::SpComponentPresence::Timeout => Self::Timeout,
            inventory::SpComponentPresence::Error => Self::Error,
        }
    }
}

impl From<SpComponentPresence> for inventory::SpComponentPresence {
    fn from(value: SpComponentPresence) -> Self {
        match value {
            SpComponentPresence::Present => Self::Present,
            SpComponentPresence::NotPresent => Self::NotPresent,
            SpComponentPresence::Failed => Self::Failed,
            SpComponentPresence::Unavailable => Self::Unavailable,
            SpComponentPresence::Timeout => Self::Timeout,
            SpComponentPresence::Error => Self::Error,
        }
    }
}

// See [`sled_agent_types::inventory::SvcEnabledNotOnlineState`].
impl_enum_type!(
    InvSvcEnabledNotOnlineStateEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum InvSvcEnabledNotOnlineState;

    // Enum values
    Offline => b"offline"
    Degraded => b"degraded"
    Maintenance => b"maintenance"
    Unrecognized => b"unrecognized"
);

impl From<SvcEnabledNotOnlineState> for InvSvcEnabledNotOnlineState {
    fn from(value: SvcEnabledNotOnlineState) -> Self {
        match value {
            SvcEnabledNotOnlineState::Degraded => {
                InvSvcEnabledNotOnlineState::Degraded
            }
            SvcEnabledNotOnlineState::Offline => {
                InvSvcEnabledNotOnlineState::Offline
            }
            SvcEnabledNotOnlineState::Maintenance => {
                InvSvcEnabledNotOnlineState::Maintenance
            }
            SvcEnabledNotOnlineState::Unrecognized => {
                InvSvcEnabledNotOnlineState::Unrecognized
            }
        }
    }
}

impl From<InvSvcEnabledNotOnlineState> for SvcEnabledNotOnlineState {
    fn from(value: InvSvcEnabledNotOnlineState) -> Self {
        match value {
            InvSvcEnabledNotOnlineState::Degraded => {
                SvcEnabledNotOnlineState::Degraded
            }
            InvSvcEnabledNotOnlineState::Offline => {
                SvcEnabledNotOnlineState::Offline
            }
            InvSvcEnabledNotOnlineState::Maintenance => {
                SvcEnabledNotOnlineState::Maintenance
            }
            InvSvcEnabledNotOnlineState::Unrecognized => {
                SvcEnabledNotOnlineState::Unrecognized
            }
        }
    }
}

/// See [`nexus_types::inventory::PhysicalDisk`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_physical_disk)]
pub struct InvPhysicalDisk {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    /// See [`nexus_types::inventory::PhysicalDisk::pcie_slot`]. The column
    /// was originally named `slot`, but we try to reference it as `pcie_slot`
    /// to disambiguate it from `location`. It cannot be actually renamed,
    /// however, because columns cannot be renamed idempotently.
    #[diesel(column_name = slot)]
    pub pcie_slot: i64,
    pub vendor: String,
    pub model: String,
    pub serial: String,
    pub variant: PhysicalDiskKind,
    /// The location of the disk in the chassis, as identified by libtopo.
    pub location: Option<String>,
    // The `nvme_health_*` columns hold either a reading (the first three) or
    // an error (the last two). All are NULL in rows written before sled-agent
    // reported NVMe health. See [`InvPhysicalDisk::nvme_health`].
    pub nvme_health_time_collected: Option<DateTime<Utc>>,
    pub nvme_health_reliability_degraded: Option<bool>,
    pub nvme_health_read_only: Option<bool>,
    pub nvme_health_error_kind: Option<NvmeHealthErrorKind>,
    pub nvme_health_error_message: Option<String>,
}

impl InvPhysicalDisk {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        disk: nexus_types::inventory::PhysicalDisk,
    ) -> Self {
        let (reading, error) = match disk.nvme_health {
            Ok(health) => (Some(health), None),
            Err(error) => (None, Some(error)),
        };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            pcie_slot: disk.pcie_slot,
            vendor: disk.identity.vendor,
            model: disk.identity.model,
            serial: disk.identity.serial,
            variant: disk.variant.into(),
            location: disk.location,
            nvme_health_time_collected: reading
                .as_ref()
                .map(|health| health.time_collected),
            nvme_health_reliability_degraded: reading
                .as_ref()
                .map(|health| health.reliability_degraded),
            nvme_health_read_only: reading
                .as_ref()
                .map(|health| health.read_only),
            nvme_health_error_kind: error
                .as_ref()
                .map(|error| error.kind.into()),
            nvme_health_error_message: error.map(|error| error.message),
        }
    }

    /// See [`nexus_types::inventory::PhysicalDisk::nvme_health`].
    pub fn nvme_health(&self) -> Result<NvmeHealth, NvmeHealthError> {
        match (
            self.nvme_health_time_collected,
            self.nvme_health_reliability_degraded,
            self.nvme_health_read_only,
            self.nvme_health_error_kind,
            &self.nvme_health_error_message,
        ) {
            (
                Some(time_collected),
                Some(reliability_degraded),
                Some(read_only),
                None,
                None,
            ) => Ok(NvmeHealth {
                time_collected,
                reliability_degraded,
                read_only,
            }),
            (None, None, None, Some(kind), Some(message)) => {
                Err(NvmeHealthError {
                    kind: kind.into(),
                    message: message.clone(),
                })
            }
            // The row predates NVMe health. A CHECK constraint rules out
            // every other combination.
            _ => {
                nexus_types::inventory::PhysicalDisk::nvme_health_not_recorded()
            }
        }
    }
}

impl_enum_type!(
    NvmeHealthErrorKindEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum NvmeHealthErrorKind;

    // Enum values
    LogPageReadFailed => b"log_page_read_failed"
    NotPolled => b"not_polled"
);

impl From<sled_agent_types::inventory::NvmeHealthErrorKind>
    for NvmeHealthErrorKind
{
    fn from(value: sled_agent_types::inventory::NvmeHealthErrorKind) -> Self {
        use sled_agent_types::inventory::NvmeHealthErrorKind as ApiKind;
        match value {
            ApiKind::LogPageReadFailed => {
                NvmeHealthErrorKind::LogPageReadFailed
            }
            ApiKind::NotPolled => NvmeHealthErrorKind::NotPolled,
        }
    }
}

impl From<NvmeHealthErrorKind>
    for sled_agent_types::inventory::NvmeHealthErrorKind
{
    fn from(value: NvmeHealthErrorKind) -> Self {
        use sled_agent_types::inventory::NvmeHealthErrorKind as ApiKind;
        match value {
            NvmeHealthErrorKind::LogPageReadFailed => {
                ApiKind::LogPageReadFailed
            }
            NvmeHealthErrorKind::NotPolled => ApiKind::NotPolled,
        }
    }
}

#[derive(Clone, Debug, Error)]
pub enum InvNvmeDiskFirmwareError {
    #[error("active slot must be between 1 and 7, found `{0}`")]
    InvalidActiveSlot(u8),
    #[error("next active slot must be between 1 and 7, found `{0}`")]
    InvalidNextActiveSlot(u8),
    #[error("number of slots must be between 1 and 7, found `{0}`")]
    InvalidNumberOfSlots(u8),
    #[error("`{slots}` slots should match `{len}` firmware version entries")]
    SlotFirmwareVersionsLengthMismatch { slots: u8, len: usize },
    #[error("firmware version string `{0}` contains non ascii characters")]
    FirmwareVersionNotAscii(String),
    #[error("firmware version string `{0}` must be 8 bytes or less")]
    FirmwareVersionTooLong(String),
    #[error("active firmware at slot `{0}` maps to empty slot")]
    InvalidActiveSlotFirmware(u8),
    #[error("next active firmware at slot `{0}` maps to empty slot")]
    InvalidNextActiveSlotFirmware(u8),
}

/// See [`nexus_types::inventory::PhysicalDiskFirmware::Nvme`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_nvme_disk_firmware)]
pub struct InvNvmeDiskFirmware {
    inv_collection_id: DbTypedUuid<CollectionKind>,
    sled_id: DbTypedUuid<SledKind>,
    /// The PCIe slot number for the disk.
    ///
    /// Note that PCIe slots are specific to the board topology,
    /// and are unrelated to NVMe firmware slots.
    #[diesel(column_name = slot)]
    pcie_slot: i64,
    /// The NVMe firmware slot being used.
    active_slot: SqlU8,
    /// The next NVMe firmware slot to be used after a reset.
    next_active_slot: Option<SqlU8>,
    /// The number of NVMe firmware slots that are accessible.
    number_of_slots: SqlU8,
    /// Returns true if the first firmware slot is locked-down
    /// as read-only. (This is sometimes the case for locked-down
    /// factory firmware slots).
    slot1_is_read_only: bool,
    /// The per-slot version string list.
    ///
    /// NVMe slots are generally one-indexed, but this Vec is zero-indexed.
    /// Be aware that NVMe slot N is stored in slot_firmware_versions[N - 1].
    slot_firmware_versions: Vec<Option<String>>,
}

impl InvNvmeDiskFirmware {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        pcie_slot: i64,
        firmware: &NvmeFirmware,
    ) -> Result<Self, InvNvmeDiskFirmwareError> {
        // NB: We first validate that the data given to us from an NVMe disk
        // actually makes sense. For the purposes of testing we ensure that
        // number of slots is validated first before any other field.

        // Valid NVMe slots are between 1 and 7.
        let valid_slot = 1..=7;
        if !valid_slot.contains(&firmware.number_of_slots) {
            return Err(InvNvmeDiskFirmwareError::InvalidNumberOfSlots(
                firmware.number_of_slots,
            ));
        }
        if usize::from(firmware.number_of_slots)
            != firmware.slot_firmware_versions.len()
        {
            return Err(
                InvNvmeDiskFirmwareError::SlotFirmwareVersionsLengthMismatch {
                    slots: firmware.number_of_slots,
                    len: firmware.slot_firmware_versions.len(),
                },
            );
        }
        if !valid_slot.contains(&firmware.active_slot) {
            return Err(InvNvmeDiskFirmwareError::InvalidActiveSlot(
                firmware.active_slot,
            ));
        }
        // active_slot maps to a populated version
        let Some(Some(_fw_string)) = firmware
            .slot_firmware_versions
            .get(usize::from(firmware.active_slot) - 1)
        else {
            return Err(InvNvmeDiskFirmwareError::InvalidActiveSlotFirmware(
                firmware.active_slot,
            ));
        };
        if let Some(next_active_slot) = firmware.next_active_slot {
            if !valid_slot.contains(&next_active_slot) {
                return Err(InvNvmeDiskFirmwareError::InvalidNextActiveSlot(
                    next_active_slot,
                ));
            }

            // next_active_slot maps to a populated version
            let Some(Some(_fw_string)) = firmware
                .slot_firmware_versions
                .get(usize::from(next_active_slot) - 1)
            else {
                return Err(
                    InvNvmeDiskFirmwareError::InvalidNextActiveSlotFirmware(
                        next_active_slot,
                    ),
                );
            };
        }
        // slot fw strings must be a max of 8 bytes and must be ascii characters
        for fw_string in firmware.slot_firmware_versions.iter().flatten() {
            if !fw_string.is_ascii() {
                return Err(InvNvmeDiskFirmwareError::FirmwareVersionNotAscii(
                    fw_string.clone(),
                ));
            }
            if fw_string.len() > 8 {
                return Err(InvNvmeDiskFirmwareError::FirmwareVersionTooLong(
                    fw_string.clone(),
                ));
            }
        }

        Ok(Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),
            pcie_slot,
            active_slot: firmware.active_slot.into(),
            next_active_slot: firmware.next_active_slot.map(|nas| nas.into()),
            number_of_slots: firmware.number_of_slots.into(),
            slot1_is_read_only: firmware.slot1_is_read_only,
            slot_firmware_versions: firmware.slot_firmware_versions.clone(),
        })
    }

    /// Attempt to read the current firmware version.
    pub fn current_version(&self) -> Option<&str> {
        match self.active_slot.0 {
            // be paranoid that we have a value within the NVMe spec
            slot @ 1..=7 => self
                .slot_firmware_versions
                .get(usize::from(slot) - 1)
                .and_then(|v| v.as_deref()),
            _ => None,
        }
    }

    /// Attempt to read the staged firmware version that will be active upon
    /// next device reset.
    pub fn next_version(&self) -> Option<&str> {
        match self.next_active_slot {
            // be paranoid that we have a value within the NVMe spec
            Some(slot) if slot.0 <= 7 && slot.0 >= 1 => self
                .slot_firmware_versions
                .get(usize::from(slot.0) - 1)
                .and_then(|v| v.as_deref()),
            _ => None,
        }
    }

    pub fn inv_collection_id(&self) -> DbTypedUuid<CollectionKind> {
        self.inv_collection_id
    }

    pub fn sled_id(&self) -> DbTypedUuid<SledKind> {
        self.sled_id
    }

    pub fn pcie_slot(&self) -> i64 {
        self.pcie_slot
    }

    pub fn number_of_slots(&self) -> SqlU8 {
        self.number_of_slots
    }

    pub fn active_slot(&self) -> SqlU8 {
        self.active_slot
    }

    pub fn next_active_slot(&self) -> Option<SqlU8> {
        self.next_active_slot
    }

    pub fn slot1_is_read_only(&self) -> bool {
        self.slot1_is_read_only
    }

    pub fn slot_firmware_versions(&self) -> &[Option<String>] {
        &self.slot_firmware_versions
    }
}

impl From<InvNvmeDiskFirmware>
    for nexus_types::inventory::PhysicalDiskFirmware
{
    fn from(
        nvme_firmware: InvNvmeDiskFirmware,
    ) -> nexus_types::inventory::PhysicalDiskFirmware {
        use nexus_types::inventory as nexus_inventory;

        nexus_inventory::PhysicalDiskFirmware::Nvme(
            nexus_inventory::NvmeFirmware {
                active_slot: nvme_firmware.active_slot.0,
                next_active_slot: nvme_firmware
                    .next_active_slot
                    .map(|nas| nas.0),
                number_of_slots: nvme_firmware.number_of_slots.0,
                slot1_is_read_only: nvme_firmware.slot1_is_read_only,
                slot_firmware_versions: nvme_firmware.slot_firmware_versions,
            },
        )
    }
}

// See [`sled_agent_types::inventory::ZpoolHealth`].
impl_enum_type!(
    InvZpoolHealthEnum:

    #[derive(Copy, Clone, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum InvZpoolHealth;

    // Enum values
    Online => b"online"
    Degraded => b"degraded"
    Faulted => b"faulted"
    Offline => b"offline"
    Removed => b"removed"
    Unavailable => b"unavailable"
);

impl From<ZpoolHealth> for InvZpoolHealth {
    fn from(value: ZpoolHealth) -> Self {
        match value {
            ZpoolHealth::Online => InvZpoolHealth::Online,
            ZpoolHealth::Degraded => InvZpoolHealth::Degraded,
            ZpoolHealth::Faulted => InvZpoolHealth::Faulted,
            ZpoolHealth::Offline => InvZpoolHealth::Offline,
            ZpoolHealth::Removed => InvZpoolHealth::Removed,
            ZpoolHealth::Unavailable => InvZpoolHealth::Unavailable,
        }
    }
}

impl From<InvZpoolHealth> for ZpoolHealth {
    fn from(value: InvZpoolHealth) -> Self {
        match value {
            InvZpoolHealth::Online => ZpoolHealth::Online,
            InvZpoolHealth::Degraded => ZpoolHealth::Degraded,
            InvZpoolHealth::Faulted => ZpoolHealth::Faulted,
            InvZpoolHealth::Offline => ZpoolHealth::Offline,
            InvZpoolHealth::Removed => ZpoolHealth::Removed,
            InvZpoolHealth::Unavailable => ZpoolHealth::Unavailable,
        }
    }
}

/// See [`nexus_types::inventory::Zpool`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_zpool)]
pub struct InvZpool {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub time_collected: DateTime<Utc>,
    pub id: DbTypedUuid<ZpoolKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub total_size: ByteCount,
    pub health: InvZpoolHealth,
}

impl InvZpool {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        zpool: &nexus_types::inventory::Zpool,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            time_collected: zpool.time_collected,
            id: zpool.id.into(),
            sled_id: sled_id.into(),
            total_size: zpool.total_size.into(),
            health: zpool.health.into(),
        }
    }
}

impl From<InvZpool> for nexus_types::inventory::Zpool {
    fn from(pool: InvZpool) -> Self {
        Self {
            time_collected: pool.time_collected,
            id: pool.id.into(),
            total_size: *pool.total_size,
            health: pool.health.into(),
        }
    }
}

/// See [`nexus_types::inventory::Dataset`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_dataset)]
pub struct InvDataset {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    pub id: Option<DbTypedUuid<DatasetKind>>,
    pub name: String,
    pub available: ByteCount,
    pub used: ByteCount,
    pub quota: Option<ByteCount>,
    pub reservation: Option<ByteCount>,
    pub compression: String,
}

impl InvDataset {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_id: SledUuid,
        dataset: &nexus_types::inventory::Dataset,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled_id.into(),

            id: dataset.id.map(|id| id.into()),
            name: dataset.name.clone(),
            available: dataset.available.into(),
            used: dataset.used.into(),
            quota: dataset.quota.map(|q| q.into()),
            reservation: dataset.reservation.map(|r| r.into()),
            compression: dataset.compression.clone(),
        }
    }
}

impl From<InvDataset> for nexus_types::inventory::Dataset {
    fn from(dataset: InvDataset) -> Self {
        Self {
            id: dataset.id.map(|id| id.0),
            name: dataset.name,
            available: *dataset.available,
            used: *dataset.used,
            quota: dataset.quota.map(|q| *q),
            reservation: dataset.reservation.map(|r| *r),
            compression: dataset.compression,
        }
    }
}

impl_enum_type!(
    InvSledUpdateDispositionEnum:

    /// Database representation of a sled's `update_disposition`.
    #[derive(
        Copy,
        Clone,
        Debug,
        PartialEq,
        AsExpression,
        FromSqlRow,
    )]
    pub enum DbInvSledUpdateDisposition;

    Available => b"available"
    Evacuating => b"evacuating"
);

impl From<OmicronSledUpdateDisposition> for DbInvSledUpdateDisposition {
    fn from(value: OmicronSledUpdateDisposition) -> Self {
        match value {
            OmicronSledUpdateDisposition::Available => Self::Available,
            OmicronSledUpdateDisposition::Evacuating => Self::Evacuating,
        }
    }
}

impl From<DbInvSledUpdateDisposition> for OmicronSledUpdateDisposition {
    fn from(value: DbInvSledUpdateDisposition) -> Self {
        match value {
            DbInvSledUpdateDisposition::Available => Self::Available,
            DbInvSledUpdateDisposition::Evacuating => Self::Evacuating,
        }
    }
}

/// Top-level information contained in an [`OmicronSledConfig`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config)]
pub struct InvOmicronSledConfig {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub id: DbTypedUuid<OmicronSledConfigKind>,
    pub generation: DbTypedGeneration<SledConfigGenerationKind>,
    pub remove_mupdate_override: Option<DbTypedUuid<MupdateOverrideKind>>,

    #[diesel(embed)]
    pub host_phase_2: DbHostPhase2DesiredSlots,
    #[diesel(embed)]
    pub measurements: DbOmicronMeasurements,

    pub update_disposition: DbInvSledUpdateDisposition,
    pub wicket_ssh_auth_generation:
        DbTypedGeneration<WicketSshAuthGenerationKind>,
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config)]
pub struct DbOmicronMeasurements {
    pub measurements: Option<Vec<ArtifactHash>>,
}

impl From<BTreeSet<OmicronSingleMeasurement>> for DbOmicronMeasurements {
    fn from(value: BTreeSet<OmicronSingleMeasurement>) -> Self {
        let remapped =
            value.into_iter().map(|x| ArtifactHash(x.hash)).collect();
        Self { measurements: Some(remapped) }
    }
}

impl From<DbOmicronMeasurements> for BTreeSet<OmicronSingleMeasurement> {
    fn from(value: DbOmicronMeasurements) -> Self {
        match value.measurements {
            None => BTreeSet::new(),
            Some(s) => s
                .into_iter()
                .map(|ArtifactHash(hash)| OmicronSingleMeasurement { hash })
                .collect(),
        }
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config)]
pub struct DbHostPhase2DesiredSlots {
    pub host_phase_2_desired_slot_a: Option<ArtifactHash>,
    pub host_phase_2_desired_slot_b: Option<ArtifactHash>,
}

impl From<HostPhase2DesiredSlots> for DbHostPhase2DesiredSlots {
    fn from(value: HostPhase2DesiredSlots) -> Self {
        let remap = |desired| match desired {
            HostPhase2DesiredContents::CurrentContents => None,
            HostPhase2DesiredContents::Artifact { hash } => {
                Some(ArtifactHash(hash))
            }
        };
        Self {
            host_phase_2_desired_slot_a: remap(value.slot_a),
            host_phase_2_desired_slot_b: remap(value.slot_b),
        }
    }
}

impl From<DbHostPhase2DesiredSlots> for HostPhase2DesiredSlots {
    fn from(value: DbHostPhase2DesiredSlots) -> Self {
        let remap = |maybe_artifact| match maybe_artifact {
            None => HostPhase2DesiredContents::CurrentContents,
            Some(ArtifactHash(hash)) => {
                HostPhase2DesiredContents::Artifact { hash }
            }
        };
        Self {
            slot_a: remap(value.host_phase_2_desired_slot_a),
            slot_b: remap(value.host_phase_2_desired_slot_b),
        }
    }
}

impl_enum_type!(
    ZoneTypeEnum:

    #[derive(Clone, Copy, Debug, Eq, AsExpression, FromSqlRow, PartialEq)]
    pub enum ZoneType;

    // Enum values
    BoundaryNtp => b"boundary_ntp"
    Clickhouse => b"clickhouse"
    ClickhouseKeeper => b"clickhouse_keeper"
    ClickhouseServer => b"clickhouse_server"
    CockroachDb => b"cockroach_db"
    Crucible => b"crucible"
    CruciblePantry => b"crucible_pantry"
    ExternalDns => b"external_dns"
    InternalDns => b"internal_dns"
    InternalNtp => b"internal_ntp"
    Nexus => b"nexus"
    Oximeter => b"oximeter"
);

impl From<ZoneType> for ServiceKind {
    fn from(zone_type: ZoneType) -> Self {
        match zone_type {
            ZoneType::BoundaryNtp | ZoneType::InternalNtp => Self::Ntp,
            ZoneType::Clickhouse => Self::Clickhouse,
            ZoneType::ClickhouseKeeper => Self::ClickhouseKeeper,
            ZoneType::ClickhouseServer => Self::ClickhouseServer,
            ZoneType::CockroachDb => Self::Cockroach,
            ZoneType::Crucible => Self::Crucible,
            ZoneType::CruciblePantry => Self::CruciblePantry,
            ZoneType::ExternalDns => Self::ExternalDns,
            ZoneType::InternalDns => Self::InternalDns,
            ZoneType::Nexus => Self::Nexus,
            ZoneType::Oximeter => Self::Oximeter,
        }
    }
}

impl From<ZoneType> for sled_agent_types::inventory::ZoneKind {
    fn from(zone_type: ZoneType) -> Self {
        use sled_agent_types::inventory::ZoneKind::*;

        match zone_type {
            ZoneType::BoundaryNtp => BoundaryNtp,
            ZoneType::Clickhouse => Clickhouse,
            ZoneType::ClickhouseKeeper => ClickhouseKeeper,
            ZoneType::ClickhouseServer => ClickhouseServer,
            ZoneType::CockroachDb => CockroachDb,
            ZoneType::Crucible => Crucible,
            ZoneType::CruciblePantry => CruciblePantry,
            ZoneType::ExternalDns => ExternalDns,
            ZoneType::InternalDns => InternalDns,
            ZoneType::InternalNtp => InternalNtp,
            ZoneType::Nexus => Nexus,
            ZoneType::Oximeter => Oximeter,
        }
    }
}

impl From<sled_agent_types::inventory::ZoneKind> for ZoneType {
    fn from(zone_kind: sled_agent_types::inventory::ZoneKind) -> Self {
        use sled_agent_types::inventory::ZoneKind::*;

        match zone_kind {
            BoundaryNtp => ZoneType::BoundaryNtp,
            Clickhouse => ZoneType::Clickhouse,
            ClickhouseKeeper => ZoneType::ClickhouseKeeper,
            ClickhouseServer => ZoneType::ClickhouseServer,
            CockroachDb => ZoneType::CockroachDb,
            Crucible => ZoneType::Crucible,
            CruciblePantry => ZoneType::CruciblePantry,
            ExternalDns => ZoneType::ExternalDns,
            InternalDns => ZoneType::InternalDns,
            InternalNtp => ZoneType::InternalNtp,
            Nexus => ZoneType::Nexus,
            Oximeter => ZoneType::Oximeter,
        }
    }
}

/// See [`OmicronPhysicalDiskConfig`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config_disk)]
pub struct InvOmicronSledConfigDisk {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_config_id: DbTypedUuid<OmicronSledConfigKind>,
    pub id: DbTypedUuid<omicron_uuid_kinds::PhysicalDiskKind>,

    pub vendor: String,
    pub serial: String,
    pub model: String,

    pub pool_id: DbTypedUuid<ZpoolKind>,
}

impl InvOmicronSledConfigDisk {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_config_id: OmicronSledConfigUuid,
        disk_config: OmicronPhysicalDiskConfig,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_config_id: sled_config_id.into(),
            id: disk_config.id.into(),
            vendor: disk_config.identity.vendor,
            serial: disk_config.identity.serial,
            model: disk_config.identity.model,
            pool_id: disk_config.pool_id.into(),
        }
    }
}

impl From<InvOmicronSledConfigDisk> for OmicronPhysicalDiskConfig {
    fn from(disk: InvOmicronSledConfigDisk) -> Self {
        Self {
            identity: DiskIdentity {
                vendor: disk.vendor,
                serial: disk.serial,
                model: disk.model,
            },
            id: disk.id.into(),
            pool_id: disk.pool_id.into(),
        }
    }
}

/// See [`DatasetConfig`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config_dataset)]
pub struct InvOmicronSledConfigDataset {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_config_id: DbTypedUuid<OmicronSledConfigKind>,
    pub id: DbTypedUuid<omicron_uuid_kinds::DatasetKind>,

    pub pool_id: DbTypedUuid<ZpoolKind>,
    pub kind: crate::DatasetKind,
    zone_name: Option<String>,

    pub quota: Option<ByteCount>,
    pub reservation: Option<ByteCount>,
    pub compression: String,
}

impl InvOmicronSledConfigDataset {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_config_id: OmicronSledConfigUuid,
        dataset_config: &DatasetConfig,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_config_id: sled_config_id.into(),
            id: dataset_config.id.into(),
            pool_id: dataset_config.name.pool().id().into(),
            kind: dataset_config.name.kind().into(),
            zone_name: dataset_config.name.kind().zone_name().map(String::from),
            quota: dataset_config.inner.quota.map(|q| q.into()),
            reservation: dataset_config.inner.reservation.map(|r| r.into()),
            compression: dataset_config.inner.compression.to_string(),
        }
    }
}

impl TryFrom<InvOmicronSledConfigDataset> for DatasetConfig {
    type Error = anyhow::Error;

    fn try_from(
        dataset: InvOmicronSledConfigDataset,
    ) -> Result<Self, Self::Error> {
        let pool = omicron_common::zpool_name::ZpoolName::new_external(
            dataset.pool_id.into(),
        );
        let kind =
            crate::DatasetKind::try_into_api(dataset.kind, dataset.zone_name)?;

        Ok(Self {
            id: dataset.id.into(),
            name: DatasetName::new(pool, kind),
            inner: SharedDatasetConfig {
                quota: dataset.quota.map(|b| b.into()),
                reservation: dataset.reservation.map(|b| b.into()),
                compression: dataset.compression.parse()?,
            },
        })
    }
}

impl_enum_type!(
    InvZoneImageSourceEnum:

    #[derive(Clone, Copy, Debug, AsExpression, FromSqlRow, PartialEq)]
    pub enum InvZoneImageSource;

    // Enum values
    InstallDataset => b"install_dataset"
    Artifact => b"artifact"
);

/// See [`sled_agent_types::inventory::OmicronZoneConfig`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config_zone)]
pub struct InvOmicronSledConfigZone {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_config_id: DbTypedUuid<OmicronSledConfigKind>,
    pub id: DbTypedUuid<OmicronZoneKind>,
    pub zone_type: ZoneType,
    pub primary_service_ip: ipv6::Ipv6Addr,
    pub primary_service_port: SqlU16,
    pub second_service_ip: Option<IpNetwork>,
    pub second_service_port: Option<SqlU16>,
    pub dataset_zpool_name: Option<String>,
    pub nic_id: Option<Uuid>,
    pub dns_gz_address: Option<ipv6::Ipv6Addr>,
    pub dns_gz_address_index: Option<SqlU32>,
    pub ntp_ntp_servers: Option<Vec<String>>,
    pub ntp_dns_servers: Option<Vec<IpNetwork>>,
    pub ntp_domain: Option<String>,
    pub nexus_external_tls: Option<bool>,
    pub nexus_external_dns_servers: Option<Vec<IpNetwork>>,
    pub filesystem_pool: Option<DbTypedUuid<ZpoolKind>>,
    pub image_source: InvZoneImageSource,
    pub image_artifact_sha256: Option<ArtifactHash>,
    pub nexus_lockstep_port: Option<SqlU16>,
}

impl InvOmicronSledConfigZone {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_config_id: OmicronSledConfigUuid,
        zone: &OmicronZoneConfig,
    ) -> Result<InvOmicronSledConfigZone, anyhow::Error> {
        let (image_source, image_artifact_sha256) = match &zone.image_source {
            OmicronZoneImageSource::InstallDataset => {
                (InvZoneImageSource::InstallDataset, None)
            }
            OmicronZoneImageSource::Artifact { hash } => {
                (InvZoneImageSource::Artifact, Some(ArtifactHash(*hash)))
            }
        };

        // Create a dummy record to start, then fill in the rest
        // according to the zone type
        let mut inv_omicron_zone = InvOmicronSledConfigZone {
            // Fill in the known fields that don't require inspecting
            // `zone.zone_type`
            inv_collection_id: inv_collection_id.into(),
            sled_config_id: sled_config_id.into(),
            id: zone.id.into(),
            filesystem_pool: zone
                .filesystem_pool
                .as_ref()
                .map(|pool| pool.id().into()),
            zone_type: zone.zone_type.kind().into(),

            // Set the remainder of the fields to a default
            primary_service_ip: "::1"
                .parse::<std::net::Ipv6Addr>()
                .unwrap()
                .into(),
            primary_service_port: 0.into(),
            second_service_ip: None,
            second_service_port: None,
            dataset_zpool_name: None,
            nic_id: None,
            dns_gz_address: None,
            dns_gz_address_index: None,
            ntp_ntp_servers: None,
            ntp_dns_servers: None,
            ntp_domain: None,
            nexus_external_tls: None,
            nexus_external_dns_servers: None,
            image_source,
            image_artifact_sha256,
            nexus_lockstep_port: None,
        };

        match &zone.zone_type {
            OmicronZoneType::BoundaryNtp {
                address,
                ntp_servers,
                dns_servers,
                domain,
                nic,
                // Stored in the inv_omicron_sled_config_zone_external_ip child
                // table, not here.
                snat: _,
            } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);

                // Set the zone specific fields
                inv_omicron_zone.ntp_ntp_servers = Some(ntp_servers.clone());
                inv_omicron_zone.ntp_dns_servers = Some(
                    dns_servers
                        .into_iter()
                        .cloned()
                        .map(IpNetwork::from)
                        .collect(),
                );
                inv_omicron_zone.ntp_domain.clone_from(domain);
                inv_omicron_zone.nic_id = Some(nic.id);
            }
            OmicronZoneType::Clickhouse { address, dataset } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
                inv_omicron_zone.set_zpool_name(dataset);
            }
            OmicronZoneType::ClickhouseKeeper { address, dataset } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
                inv_omicron_zone.set_zpool_name(dataset);
            }
            OmicronZoneType::ClickhouseServer { address, dataset } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
                inv_omicron_zone.set_zpool_name(dataset);
            }
            OmicronZoneType::CockroachDb { address, dataset } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
                inv_omicron_zone.set_zpool_name(dataset);
            }
            OmicronZoneType::Crucible { address, dataset } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
                inv_omicron_zone.set_zpool_name(dataset);
            }
            OmicronZoneType::CruciblePantry { address } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
            }
            OmicronZoneType::ExternalDns {
                dataset,
                http_address,
                // Stored in the inv_omicron_sled_config_zone_external_ip child
                // table, not here.
                dns_addresses: _,
                nic,
            } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(http_address);
                inv_omicron_zone.set_zpool_name(dataset);

                // Set the zone specific fields
                inv_omicron_zone.nic_id = Some(nic.id);
            }
            OmicronZoneType::InternalDns {
                dataset,
                http_address,
                dns_address,
                gz_address,
                gz_address_index,
            } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(http_address);
                inv_omicron_zone.set_zpool_name(dataset);

                // Set the zone specific fields
                inv_omicron_zone.second_service_ip =
                    Some(IpNetwork::from(IpAddr::V6(*dns_address.ip())));
                inv_omicron_zone.second_service_port =
                    Some(SqlU16::from(dns_address.port()));

                inv_omicron_zone.dns_gz_address =
                    Some(ipv6::Ipv6Addr::from(gz_address));
                inv_omicron_zone.dns_gz_address_index =
                    Some(SqlU32::from(*gz_address_index));
            }
            OmicronZoneType::InternalNtp { address } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
            }
            OmicronZoneType::Nexus {
                internal_address,
                lockstep_port,
                // Stored in the inv_omicron_sled_config_zone_external_ip child
                // table, not here.
                external_ips: _,
                nic,
                external_tls,
                external_dns_servers,
            } => {
                // Set the common fields
                inv_omicron_zone
                    .set_primary_service_ip_and_port(internal_address);

                // Set the zone specific fields
                inv_omicron_zone.nic_id = Some(nic.id);
                inv_omicron_zone.nexus_external_tls = Some(*external_tls);
                inv_omicron_zone.nexus_external_dns_servers = Some(
                    external_dns_servers
                        .iter()
                        .cloned()
                        .map(IpNetwork::from)
                        .collect(),
                );
                inv_omicron_zone.nexus_lockstep_port =
                    Some(SqlU16::from(*lockstep_port));
            }
            OmicronZoneType::Oximeter { address } => {
                // Set the common fields
                inv_omicron_zone.set_primary_service_ip_and_port(address);
            }
        }

        Ok(inv_omicron_zone)
    }

    fn set_primary_service_ip_and_port(&mut self, address: &SocketAddrV6) {
        let (primary_service_ip, primary_service_port) =
            (ipv6::Ipv6Addr::from(*address.ip()), SqlU16::from(address.port()));
        self.primary_service_ip = primary_service_ip;
        self.primary_service_port = primary_service_port;
    }

    fn set_zpool_name(&mut self, dataset: &OmicronZoneDataset) {
        self.dataset_zpool_name = Some(dataset.pool_name.to_string());
    }

    pub fn into_omicron_zone_config(
        self,
        nic_row: Option<InvOmicronSledConfigZoneNic>,
        external_ip_rows: Vec<InvOmicronSledConfigZoneExternalIp>,
    ) -> Result<OmicronZoneConfig, anyhow::Error> {
        // Build up a set of common fields for our `OmicronZoneType`s
        //
        // Some of these are results that we only evaluate when used, because
        // not all zone types use all common fields.
        let primary_address = SocketAddrV6::new(
            self.primary_service_ip.into(),
            *self.primary_service_port,
            0,
            0,
        );

        let dataset =
            omicron_zone_config::dataset_zpool_name_to_omicron_zone_dataset(
                self.dataset_zpool_name,
            );

        // There is a nested result here. If there is a caller error (the outer
        // Result) we immediately return. We check the inner result later, but
        // only if some code path tries to use `nic` and it's not present.
        let nic = omicron_zone_config::nic_row_to_network_interface(
            self.id.into(),
            self.nic_id,
            nic_row.map(Into::into),
        )?;

        let dns_address =
            omicron_zone_config::secondary_ip_and_port_to_dns_address(
                self.second_service_ip,
                self.second_service_port,
            );

        let ntp_dns_servers =
            omicron_zone_config::ntp_dns_servers_to_omicron_internal(
                self.ntp_dns_servers,
            );

        let ntp_servers = omicron_zone_config::ntp_servers_to_omicron_internal(
            self.ntp_ntp_servers,
        );

        let zone_type = match self.zone_type {
            ZoneType::BoundaryNtp => {
                // Boundary NTP has a source-NAT config per IP family, at most
                // one each and at least one overall.
                let mut ipv4 = None;
                let mut ipv6 = None;
                for row in external_ip_rows {
                    let (Some(first_port), Some(last_port)) =
                        (row.snat_first_port, row.snat_last_port)
                    else {
                        bail!(
                            "expected non-NULL SNAT ports for boundary NTP \
                             external IP {}",
                            row.ip,
                        );
                    };
                    match row.ip.ip() {
                        IpAddr::V4(ip) => {
                            let cfg = SourceNatConfig::new(
                                ip,
                                *first_port,
                                *last_port,
                            )
                            .context("bad SNAT config for boundary NTP")?;
                            if ipv4.replace(cfg).is_some() {
                                bail!(
                                    "multiple IPv4 SNAT configs for boundary \
                                     NTP"
                                );
                            }
                        }
                        IpAddr::V6(ip) => {
                            let cfg = SourceNatConfig::new(
                                ip,
                                *first_port,
                                *last_port,
                            )
                            .context("bad SNAT config for boundary NTP")?;
                            if ipv6.replace(cfg).is_some() {
                                bail!(
                                    "multiple IPv6 SNAT configs for boundary \
                                     NTP"
                                );
                            }
                        }
                    }
                }
                let snat = match (ipv4, ipv6) {
                    (Some(ipv4), Some(ipv6)) => {
                        ZoneSnatConfig::DualStack { ipv4, ipv6 }
                    }
                    (Some(ipv4), None) => ZoneSnatConfig::Ipv4Only(ipv4),
                    (None, Some(ipv6)) => ZoneSnatConfig::Ipv6Only(ipv6),
                    (None, None) => bail!(
                        "expected at least one SNAT config for boundary NTP"
                    ),
                };
                OmicronZoneType::BoundaryNtp {
                    address: primary_address,
                    ntp_servers: ntp_servers?,
                    dns_servers: ntp_dns_servers?,
                    domain: self.ntp_domain,
                    nic: nic?,
                    snat,
                }
            }
            ZoneType::Clickhouse => OmicronZoneType::Clickhouse {
                address: primary_address,
                dataset: dataset?,
            },
            ZoneType::ClickhouseKeeper => OmicronZoneType::ClickhouseKeeper {
                address: primary_address,
                dataset: dataset?,
            },
            ZoneType::ClickhouseServer => OmicronZoneType::ClickhouseServer {
                address: primary_address,
                dataset: dataset?,
            },
            ZoneType::CockroachDb => OmicronZoneType::CockroachDb {
                address: primary_address,
                dataset: dataset?,
            },
            ZoneType::Crucible => OmicronZoneType::Crucible {
                address: primary_address,
                dataset: dataset?,
            },
            ZoneType::CruciblePantry => {
                OmicronZoneType::CruciblePantry { address: primary_address }
            }
            ZoneType::ExternalDns => {
                let addrs = external_ip_rows
                    .into_iter()
                    .map(|row| {
                        let Some(port) = row.port else {
                            bail!(
                                "expected non-NULL port for external DNS \
                                 external IP {}",
                                row.ip,
                            );
                        };
                        Ok(SocketAddr::new(row.ip.ip(), *port))
                    })
                    .collect::<Result<Vec<_>, anyhow::Error>>()?;
                let dns_addresses = ExternalDnsAddrs::new(addrs)
                    .context("invalid external DNS addresses")?;
                OmicronZoneType::ExternalDns {
                    dataset: dataset?,
                    http_address: primary_address,
                    dns_addresses,
                    nic: nic?,
                }
            }
            ZoneType::InternalDns => OmicronZoneType::InternalDns {
                dataset: dataset?,
                http_address: primary_address,
                dns_address: omicron_zone_config::to_internal_dns_address(
                    dns_address?,
                )?,
                gz_address: self.dns_gz_address.map(Into::into).ok_or_else(
                    || anyhow!("expected dns_gz_address, found none"),
                )?,
                gz_address_index: *self.dns_gz_address_index.ok_or_else(
                    || anyhow!("expected dns_gz_address_index, found none"),
                )?,
            },
            ZoneType::InternalNtp => {
                OmicronZoneType::InternalNtp { address: primary_address }
            }
            ZoneType::Nexus => {
                let ips = external_ip_rows
                    .into_iter()
                    .map(|row| row.ip.ip())
                    .collect::<BTreeSet<_>>();
                let external_ips = NexusExternalIps::new(ips)
                    .context("invalid Nexus external IPs")?;
                OmicronZoneType::Nexus {
                    internal_address: primary_address,
                    lockstep_port: *self.nexus_lockstep_port.ok_or_else(
                        || anyhow!("expected 'nexus_lockstep_port'"),
                    )?,
                    external_ips,
                    nic: nic?,
                    external_tls: self
                        .nexus_external_tls
                        .ok_or_else(|| anyhow!("expected 'external_tls'"))?,
                    external_dns_servers: self
                        .nexus_external_dns_servers
                        .ok_or_else(|| {
                            anyhow!("expected 'external_dns_servers'")
                        })?
                        .into_iter()
                        .map(|i| i.ip())
                        .collect(),
                }
            }
            ZoneType::Oximeter => {
                OmicronZoneType::Oximeter { address: primary_address }
            }
        };

        let image_source = match (self.image_source, self.image_artifact_sha256)
        {
            (InvZoneImageSource::InstallDataset, None) => {
                OmicronZoneImageSource::InstallDataset
            }
            (InvZoneImageSource::Artifact, Some(ArtifactHash(hash))) => {
                OmicronZoneImageSource::Artifact { hash }
            }
            (InvZoneImageSource::InstallDataset, Some(_))
            | (InvZoneImageSource::Artifact, None) => {
                bail!(
                    "invalid image source column combination: {:?}, {:?}",
                    self.image_source,
                    self.image_artifact_sha256
                )
            }
        };

        Ok(OmicronZoneConfig {
            id: self.id.into(),
            filesystem_pool: self
                .filesystem_pool
                .map(|id| ZpoolName::new_external(id.into())),
            zone_type,
            image_source,
        })
    }
}

/// The external IP addresses of a zone in an `inv_omicron_sled_config_zone`.
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config_zone_external_ip)]
pub struct InvOmicronSledConfigZoneExternalIp {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_config_id: DbTypedUuid<OmicronSledConfigKind>,
    pub zone_id: DbTypedUuid<OmicronZoneKind>,
    pub ip: IpNetwork,
    pub port: Option<SqlU16>,
    pub snat_first_port: Option<SqlU16>,
    pub snat_last_port: Option<SqlU16>,
}

impl InvOmicronSledConfigZoneExternalIp {
    /// Build the external IP rows for a zone.
    ///
    /// Zones without external networking return an empty array.
    pub fn for_zone(
        inv_collection_id: CollectionUuid,
        sled_config_id: OmicronSledConfigUuid,
        zone: &OmicronZoneConfig,
    ) -> Vec<InvOmicronSledConfigZoneExternalIp> {
        // Extract an SNAT config into the data for an external IP row.
        let snat_row = |ip: IpAddr, ports: (u16, u16)| {
            (
                IpNetwork::from(ip),
                None,
                Some(SqlU16::from(ports.0)),
                Some(SqlU16::from(ports.1)),
            )
        };
        let entries = match &zone.zone_type {
            OmicronZoneType::Nexus { external_ips, .. } => external_ips
                .iter()
                .map(|ip| (IpNetwork::from(*ip), None, None, None))
                .collect(),
            OmicronZoneType::ExternalDns { dns_addresses, .. } => dns_addresses
                .iter()
                .map(|addr| {
                    (
                        IpNetwork::from(addr.ip()),
                        Some(SqlU16::from(addr.port())),
                        None,
                        None,
                    )
                })
                .collect(),
            OmicronZoneType::BoundaryNtp { snat, .. } => match snat {
                ZoneSnatConfig::Ipv4Only(c) => {
                    vec![snat_row(IpAddr::V4(c.ip), c.port_range_raw())]
                }
                ZoneSnatConfig::Ipv6Only(c) => {
                    vec![snat_row(IpAddr::V6(c.ip), c.port_range_raw())]
                }
                ZoneSnatConfig::DualStack { ipv4, ipv6 } => vec![
                    snat_row(IpAddr::V4(ipv4.ip), ipv4.port_range_raw()),
                    snat_row(IpAddr::V6(ipv6.ip), ipv6.port_range_raw()),
                ],
            },
            _ => return Vec::new(),
        };
        entries
            .into_iter()
            .map(|(ip, port, snat_first_port, snat_last_port)| {
                InvOmicronSledConfigZoneExternalIp {
                    inv_collection_id: inv_collection_id.into(),
                    sled_config_id: sled_config_id.into(),
                    zone_id: zone.id.into(),
                    ip,
                    port,
                    snat_first_port,
                    snat_last_port,
                }
            })
            .collect()
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_omicron_sled_config_zone_nic)]
pub struct InvOmicronSledConfigZoneNic {
    inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_config_id: DbTypedUuid<OmicronSledConfigKind>,
    pub id: Uuid,
    name: Name,
    // The `ipv4`/`ipv4_subnet` fields map to the `ip`/`subnet` columns, which
    // predate dual-stack support: CRDB can't idempotently rename columns, so we
    // keep the original names rather than rename them to `ipv4`/`ipv4_subnet`.
    #[diesel(column_name = ip)]
    ipv4: Option<IpNetwork>,
    #[diesel(column_name = subnet)]
    ipv4_subnet: Option<IpNetwork>,
    mac: MacAddr,
    vni: SqlU32,
    is_primary: bool,
    slot: SqlU8,
    ipv6: Option<IpNetwork>,
    ipv6_subnet: Option<IpNetwork>,
}

impl From<InvOmicronSledConfigZoneNic> for OmicronZoneNic {
    fn from(value: InvOmicronSledConfigZoneNic) -> Self {
        OmicronZoneNic {
            id: value.id,
            name: value.name,
            ipv4: value.ipv4,
            ipv4_subnet: value.ipv4_subnet,
            ipv6: value.ipv6,
            ipv6_subnet: value.ipv6_subnet,
            mac: value.mac,
            vni: value.vni,
            is_primary: value.is_primary,
            slot: value.slot,
        }
    }
}

impl InvOmicronSledConfigZoneNic {
    pub fn new(
        inv_collection_id: CollectionUuid,
        sled_config_id: OmicronSledConfigUuid,
        zone: &OmicronZoneConfig,
    ) -> Result<Option<InvOmicronSledConfigZoneNic>, anyhow::Error> {
        let Some(nic) = zone.zone_type.service_vnic() else {
            return Ok(None);
        };
        let nic = OmicronZoneNic::new(zone.id, nic)?;
        Ok(Some(Self {
            inv_collection_id: inv_collection_id.into(),
            sled_config_id: sled_config_id.into(),
            id: nic.id,
            name: nic.name,
            ipv4: nic.ipv4,
            ipv4_subnet: nic.ipv4_subnet,
            ipv6: nic.ipv6,
            ipv6_subnet: nic.ipv6_subnet,
            mac: nic.mac,
            vni: nic.vni,
            is_primary: nic.is_primary,
            slot: nic.slot,
        }))
    }

    pub fn into_network_interface_for_zone(
        self,
        zone_id: OmicronZoneUuid,
    ) -> Result<NetworkInterface, anyhow::Error> {
        let zone_nic = OmicronZoneNic::from(self);
        zone_nic.into_network_interface_for_zone(zone_id)
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_clickhouse_keeper_membership)]
pub struct InvClickhouseKeeperMembership {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub queried_keeper_id: i64,
    pub leader_committed_log_index: i64,
    pub raft_config: Vec<i64>,
}

impl TryFrom<InvClickhouseKeeperMembership>
    for ClickhouseKeeperClusterMembership
{
    type Error = anyhow::Error;

    fn try_from(value: InvClickhouseKeeperMembership) -> anyhow::Result<Self> {
        let err_msg = "clickhouse keeper ID is negative";
        let mut raft_config = BTreeSet::new();
        // We are not worried about duplicates here, as each
        // `clickhouse-admin-keeper` reports about its local, unique keeper.
        // This uniqueness is guaranteed by the blueprint generation mechanism.
        for id in value.raft_config {
            raft_config.insert(KeeperId(id.try_into().context(err_msg)?));
        }
        Ok(ClickhouseKeeperClusterMembership {
            queried_keeper: KeeperId(
                value.queried_keeper_id.try_into().context(err_msg)?,
            ),
            leader_committed_log_index: value
                .leader_committed_log_index
                .try_into()
                .context("log index is negative")?,
            raft_config,
        })
    }
}

impl InvClickhouseKeeperMembership {
    pub fn new(
        inv_collection_id: CollectionUuid,
        membership: ClickhouseKeeperClusterMembership,
    ) -> anyhow::Result<InvClickhouseKeeperMembership> {
        let err_msg = "clickhouse keeper ID > 2^63";
        let mut raft_config = Vec::with_capacity(membership.raft_config.len());
        for id in membership.raft_config {
            raft_config.push(id.0.try_into().context(err_msg)?);
        }
        Ok(InvClickhouseKeeperMembership {
            inv_collection_id: inv_collection_id.into(),
            queried_keeper_id: membership
                .queried_keeper
                .0
                .try_into()
                .context(err_msg)?,
            leader_committed_log_index: membership
                .leader_committed_log_index
                .try_into()
                .context("log index > 2^63")?,
            raft_config,
        })
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_cockroachdb_status)]
pub struct InvCockroachStatus {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub node_id: String,
    pub ranges_underreplicated: Option<i64>,
    pub liveness_live_nodes: Option<i64>,
}

impl InvCockroachStatus {
    pub fn new(
        inv_collection_id: CollectionUuid,
        node_id: cockroach_admin_types::node::InternalNodeId,
        status: &CockroachStatus,
    ) -> Result<Self, anyhow::Error> {
        Ok(Self {
            inv_collection_id: inv_collection_id.into(),
            node_id: node_id.0,
            ranges_underreplicated: status
                .ranges_underreplicated
                .map(|n| i64::try_from(n))
                .transpose()
                .with_context(
                    || "Converting ranges_underreplicated from u64 to i64",
                )?,
            liveness_live_nodes: status
                .liveness_live_nodes
                .map(|n| i64::try_from(n))
                .transpose()
                .with_context(
                    || "Converting liveness_live_nodes from u64 to i64",
                )?,
        })
    }
}

impl TryFrom<InvCockroachStatus> for CockroachStatus {
    type Error = anyhow::Error;

    fn try_from(value: InvCockroachStatus) -> anyhow::Result<Self> {
        Ok(Self {
            ranges_underreplicated: value
                .ranges_underreplicated
                .map(|n| {
                    u64::try_from(n).with_context(|| {
                        format!("Failed to convert ranges_underreplicated ({n}) to u64")
                    })
                })
                .transpose()?,
            liveness_live_nodes: value
                .liveness_live_nodes
                .map(|n| {
                    u64::try_from(n).with_context(|| {
                        format!("Failed to convert liveness_live_nodes ({n}) to u64")
                    })
                })
                .transpose()?,
        })
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_ntp_timesync)]
pub struct InvNtpTimesync {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub zone_id: DbTypedUuid<OmicronZoneKind>,
    pub synced: bool,
}

impl InvNtpTimesync {
    pub fn new(
        inv_collection_id: CollectionUuid,
        timesync: &TimeSync,
    ) -> Result<Self, anyhow::Error> {
        Ok(Self {
            inv_collection_id: inv_collection_id.into(),
            zone_id: timesync.zone_id.into(),
            synced: timesync.synced,
        })
    }
}

impl From<InvNtpTimesync> for nexus_types::inventory::TimeSync {
    fn from(value: InvNtpTimesync) -> Self {
        Self { zone_id: value.zone_id.into(), synced: value.synced }
    }
}

/// See [`nexus_types::inventory::DiscoveredRack`].
///
/// The rack's discovered sleds are stored separately, in
/// [`InvDiscoveredSled`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_discovered_rack)]
pub struct InvDiscoveredRack {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub rack_id: DbTypedUuid<RackKind>,
    pub rack_subnet: IpNetwork,
    pub join_service_ip: ipv6::Ipv6Addr,
    pub join_service_port: SqlU16,
}

impl InvDiscoveredRack {
    pub fn new(
        inv_collection_id: CollectionUuid,
        rack: &DiscoveredRack,
    ) -> Self {
        Self {
            inv_collection_id: inv_collection_id.into(),
            rack_id: rack.rack_id.into(),
            rack_subnet: IpNetwork::V6(rack.rack_subnet.into()),
            join_service_ip: ipv6::Ipv6Addr::from(&rack.join_service_ip),
            join_service_port: rack.join_service_port.into(),
        }
    }

    /// Converts this row into a [`DiscoveredRack`], given the already-converted
    /// sleds that belong to it.
    pub fn into_inventory(
        self,
        discovered_sleds: IdOrdMap<DiscoveredSled>,
    ) -> Result<DiscoveredRack> {
        let rack_id: RackUuid = self.rack_id.into();
        let rack_subnet = match self.rack_subnet {
            IpNetwork::V4(subnet) => bail!(
                "inv_discovered_rack row for rack {rack_id} violates \
                 rack_subnet_family constraint: {subnet} is not Ipv6"
            ),
            IpNetwork::V6(subnet) => {
                if subnet.prefix() != RACK_PREFIX_LENGTH {
                    bail!(
                        "inv_discovered_rack row for rack {rack_id} violates \
                         rack_subnet_prefix constraint: {subnet} has prefix \
                         length {}, expected {RACK_PREFIX_LENGTH}",
                        subnet.prefix(),
                    );
                }
                Ipv6Subnet::<RACK_PREFIX_LENGTH>::from(subnet)
            }
        };
        Ok(DiscoveredRack {
            rack_id,
            rack_subnet,
            join_service_ip: self.join_service_ip.into(),
            join_service_port: self.join_service_port.into(),
            discovered_sleds,
        })
    }
}

/// See [`nexus_types::inventory::DiscoveredSled`].
#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_discovered_sled)]
pub struct InvDiscoveredSled {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    /// ID of the rack this sled was discovered on
    /// (see [`InvDiscoveredRack::rack_id`]).
    pub rack_id: DbTypedUuid<RackKind>,
    pub part_number: String,
    pub serial_number: String,
    pub sled_subnet: IpNetwork,
    pub sled_agent_started: bool,
    /// Last error seen during the sled-agent start process.
    ///
    /// Always `None` once `sled_agent_started` is true.
    pub last_start_error_seen: Option<String>,
}

impl InvDiscoveredSled {
    pub fn new(
        inv_collection_id: CollectionUuid,
        rack_id: RackUuid,
        sled: &DiscoveredSled,
    ) -> Self {
        let (sled_agent_started, last_start_error_seen) =
            match &sled.sled_agent_start_state {
                SledAgentStartState::Started => (true, None),
                SledAgentStartState::InProgress { last_error } => {
                    (false, last_error.clone())
                }
            };
        Self {
            inv_collection_id: inv_collection_id.into(),
            sled_id: sled.sled_id.into(),
            rack_id: rack_id.into(),
            part_number: sled.baseboard_id.part_number.clone(),
            serial_number: sled.baseboard_id.serial_number.clone(),
            sled_subnet: IpNetwork::V6(sled.sled_subnet.into()),
            sled_agent_started,
            last_start_error_seen,
        }
    }
}

impl TryFrom<InvDiscoveredSled> for DiscoveredSled {
    type Error = anyhow::Error;

    fn try_from(row: InvDiscoveredSled) -> anyhow::Result<Self> {
        let sled_id: SledUuid = row.sled_id.into();
        let sled_subnet = match row.sled_subnet {
            IpNetwork::V4(subnet) => bail!(
                "inv_discovered_sled row for sled {sled_id} violates \
                 sled_subnet_family constraint: {subnet} is not Ipv6"
            ),
            IpNetwork::V6(subnet) => {
                if subnet.prefix() != SLED_PREFIX_LENGTH {
                    bail!(
                        "inv_discovered_sled row for sled {sled_id} violates \
                         sled_subnet_prefix constraint: {subnet} has prefix \
                         length {}, expected {SLED_PREFIX_LENGTH}",
                        subnet.prefix(),
                    );
                }
                Ipv6Subnet::<SLED_PREFIX_LENGTH>::from(subnet)
            }
        };
        let sled_agent_start_state =
            match (row.sled_agent_started, row.last_start_error_seen) {
                (true, Some(_)) => bail!(
                    "inv_discovered_sled row for sled {sled_id} violates \
                     start_error_is_null_if_started constraint"
                ),
                (true, None) => SledAgentStartState::Started,
                (false, last_error) => {
                    SledAgentStartState::InProgress { last_error }
                }
            };
        Ok(DiscoveredSled {
            sled_id,
            baseboard_id: BaseboardId {
                part_number: row.part_number,
                serial_number: row.serial_number,
            },
            sled_subnet,
            sled_agent_start_state,
        })
    }
}

#[derive(Queryable, Clone, Debug, Selectable, Insertable)]
#[diesel(table_name = inv_internal_dns)]
pub struct InvInternalDns {
    pub inv_collection_id: DbTypedUuid<CollectionKind>,
    pub zone_id: DbTypedUuid<OmicronZoneKind>,
    pub generation: Generation,
}

impl InvInternalDns {
    pub fn new(
        inv_collection_id: CollectionUuid,
        status: &InternalDnsGenerationStatus,
    ) -> Result<Self, anyhow::Error> {
        Ok(Self {
            inv_collection_id: inv_collection_id.into(),
            zone_id: status.zone_id.into(),
            generation: Generation(status.generation),
        })
    }
}

impl From<InvInternalDns> for InternalDnsGenerationStatus {
    fn from(value: InvInternalDns) -> Self {
        Self {
            zone_id: value.zone_id.into(),
            generation: value.generation.into(),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use crate::{InvDiscoveredRack, InvDiscoveredSled};

    use crate::InvOmicronSledConfigZoneNic;
    use crate::typed_uuid;
    use omicron_common::address::SLED_AGENT_PORT;
    use omicron_common::api::external::Vni;
    use omicron_common::api::internal::shared::PrivateIpConfig;
    use omicron_common::api::internal::shared::PrivateIpv4Config;
    use omicron_common::api::internal::shared::PrivateIpv6Config;
    use omicron_uuid_kinds::{GenericUuid, TypedUuid};
    use sled_agent_types::inventory::NetworkInterfaceKind;

    #[test]
    fn test_inv_nvme_disk_firmware() {
        let inv_collection_id: TypedUuid<CollectionKind> =
            typed_uuid::DbTypedUuid(TypedUuid::new_v4()).into();
        let sled_id: SledUuid = TypedUuid::new_v4();
        let slot = 1;

        // NB: We are testing these error cases with only one value that
        // is out of spec so that we don't have to worry about what order
        // `InvNvmeDiskFirmware::new` is validating fields in.  The only test
        // dependent on position is the number of slots test, but that is always
        // processed first in the implementation

        // Invalid active slot
        for i in [0u8, 8] {
            let firmware = &NvmeFirmware {
                active_slot: i,
                next_active_slot: None,
                number_of_slots: 1,
                slot1_is_read_only: true,
                slot_firmware_versions: vec![Some("firmware".to_string())],
            };
            let err = InvNvmeDiskFirmware::new(
                inv_collection_id,
                sled_id,
                slot,
                firmware,
            )
            .unwrap_err();
            assert!(matches!(
                err,
                InvNvmeDiskFirmwareError::InvalidActiveSlot(_)
            ));
        }

        // Invalid next active slot
        for i in [0u8, 8] {
            let firmware = &NvmeFirmware {
                active_slot: 1,
                next_active_slot: Some(i),
                number_of_slots: 2,
                slot1_is_read_only: true,
                slot_firmware_versions: vec![
                    Some("firmware".to_string()),
                    Some("firmware".to_string()),
                ],
            };
            let err = InvNvmeDiskFirmware::new(
                inv_collection_id,
                sled_id,
                slot,
                firmware,
            )
            .unwrap_err();
            assert!(matches!(
                err,
                InvNvmeDiskFirmwareError::InvalidNextActiveSlot(_)
            ));
        }

        // Invalid number of slots
        for i in [0u8, 8] {
            let firmware = &NvmeFirmware {
                active_slot: i,
                next_active_slot: None,
                number_of_slots: i,
                slot1_is_read_only: true,
                slot_firmware_versions: vec![
                    Some("firmware".to_string());
                    i as usize
                ],
            };
            let err = InvNvmeDiskFirmware::new(
                inv_collection_id,
                sled_id,
                slot,
                firmware,
            )
            .unwrap_err();
            assert!(matches!(
                err,
                InvNvmeDiskFirmwareError::InvalidNumberOfSlots(_)
            ));
        }

        // Mismatch between number of slots and firmware versions
        let firmware = &NvmeFirmware {
            active_slot: 1,
            next_active_slot: None,
            number_of_slots: 2,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("firmware".to_string())],
        };
        let err = InvNvmeDiskFirmware::new(
            inv_collection_id,
            sled_id,
            slot,
            firmware,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            InvNvmeDiskFirmwareError::SlotFirmwareVersionsLengthMismatch { .. }
        ));

        // Firmware version string contains non ascii characters
        let firmware = &NvmeFirmware {
            active_slot: 1,
            next_active_slot: None,
            number_of_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("💾".to_string())],
        };
        let err = InvNvmeDiskFirmware::new(
            inv_collection_id,
            sled_id,
            slot,
            firmware,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            InvNvmeDiskFirmwareError::FirmwareVersionNotAscii(_)
        ));

        // Firmware version string is too long
        let firmware = &NvmeFirmware {
            active_slot: 1,
            next_active_slot: None,
            number_of_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some(
                "somereallylongstring".to_string(),
            )],
        };
        let err = InvNvmeDiskFirmware::new(
            inv_collection_id,
            sled_id,
            slot,
            firmware,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            InvNvmeDiskFirmwareError::FirmwareVersionTooLong(_)
        ));

        // Active firmware version slot is in the vec but is empty
        let firmware = &NvmeFirmware {
            active_slot: 1,
            next_active_slot: None,
            number_of_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![None],
        };
        let err = InvNvmeDiskFirmware::new(
            inv_collection_id,
            sled_id,
            slot,
            firmware,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            InvNvmeDiskFirmwareError::InvalidActiveSlotFirmware(_)
        ));

        // Next active firmware version slot is in the vec but is empty
        let firmware = &NvmeFirmware {
            active_slot: 1,
            next_active_slot: Some(2),
            number_of_slots: 2,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("1234".to_string()), None],
        };
        let err = InvNvmeDiskFirmware::new(
            inv_collection_id,
            sled_id,
            slot,
            firmware,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            InvNvmeDiskFirmwareError::InvalidNextActiveSlotFirmware(_)
        ));

        // Actually construct a valid value
        let firmware = &NvmeFirmware {
            active_slot: 1,
            next_active_slot: Some(2),
            number_of_slots: 2,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![
                Some("1234".to_string()),
                Some("4567".to_string()),
            ],
        };
        assert!(
            InvNvmeDiskFirmware::new(
                inv_collection_id,
                sled_id,
                slot,
                firmware,
            )
            .is_ok()
        )
    }

    #[test]
    fn dual_stack_zone_nic_round_trips_through_inventory() {
        let zone_id = OmicronZoneUuid::new_v4();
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
        let zone = OmicronZoneConfig {
            id: zone_id,
            filesystem_pool: None,
            zone_type: OmicronZoneType::Nexus {
                internal_address: "[::1]:12345".parse().unwrap(),
                lockstep_port: 12346,
                external_ips: NexusExternalIps::from_single(
                    "192.0.2.1".parse().unwrap(),
                ),
                nic: nic.clone(),
                external_tls: false,
                external_dns_servers: vec![],
            },
            image_source: OmicronZoneImageSource::InstallDataset,
        };

        let row = InvOmicronSledConfigZoneNic::new(
            CollectionUuid::new_v4(),
            OmicronSledConfigUuid::new_v4(),
            &zone,
        )
        .expect("built inventory NIC row")
        .expect("zone has a service NIC");
        let round_tripped = row
            .into_network_interface_for_zone(zone_id)
            .expect("rebuilt NIC from inventory row");
        assert_eq!(nic, round_tripped);
    }

    fn make_discovered_sled(
        sled_agent_start_state: SledAgentStartState,
    ) -> DiscoveredSled {
        DiscoveredSled {
            sled_id: SledUuid::new_v4(),
            baseboard_id: BaseboardId {
                part_number: "913-0000019".to_string(),
                serial_number: "BRM42220001".to_string(),
            },
            sled_subnet: Ipv6Subnet::new(
                "fd00:1122:3344:101::".parse().unwrap(),
            ),
            sled_agent_start_state,
        }
    }

    fn make_discovered_rack(sleds: Vec<DiscoveredSled>) -> DiscoveredRack {
        DiscoveredRack {
            rack_id: RackUuid::new_v4(),
            rack_subnet: Ipv6Subnet::new("fd00:1122:3344::".parse().unwrap()),
            join_service_ip: "fd00:1122:3344:101::1".parse().unwrap(),
            join_service_port: SLED_AGENT_PORT,
            discovered_sleds: IdOrdMap::from_iter_unique(sleds)
                .expect("sled IDs are unique"),
        }
    }

    #[test]
    fn discovered_rack_and_sleds_round_trip_through_inventory() {
        let collection_id = CollectionUuid::new_v4();
        let rack = make_discovered_rack(vec![
            make_discovered_sled(SledAgentStartState::Started),
            make_discovered_sled(SledAgentStartState::InProgress {
                last_error: None,
            }),
            make_discovered_sled(SledAgentStartState::InProgress {
                last_error: Some("oof ouch owie my sled".to_string()),
            }),
        ]);

        let rack_row = InvDiscoveredRack::new(collection_id, &rack);
        let sleds = IdOrdMap::from_iter_unique(
            rack.discovered_sleds.iter().map(|sled| {
                let row =
                    InvDiscoveredSled::new(collection_id, rack.rack_id, sled);
                assert_eq!(row.rack_id, rack.rack_id.into());
                DiscoveredSled::try_from(row)
                    .expect("valid sled row should convert")
            }),
        )
        .unwrap();
        let round_tripped = rack_row
            .into_inventory(sleds)
            .expect("valid rack row should convert");
        assert_eq!(rack, round_tripped);
    }

    #[test]
    fn discovered_rack_rejects_invalid_subnet() {
        let rack = make_discovered_rack(vec![]);
        let valid = InvDiscoveredRack::new(CollectionUuid::new_v4(), &rack);

        // IPv4 subnet violates `rack_subnet_family` constraint
        let mut row = valid.clone();
        row.rack_subnet = "10.0.0.0/24".parse().unwrap();
        row.into_inventory(IdOrdMap::new())
            .expect_err("IPv4 rack subnet should be rejected");

        // Wrong prefix length violates `rack_subnet_prefix` constraint
        for bad in ["fd00:1122:3344::/48", "fd00:1122:3344::/64"] {
            let mut row = valid.clone();
            row.rack_subnet = bad.parse().unwrap();
            row.into_inventory(IdOrdMap::new()).expect_err(
                "rack subnet with wrong prefix length should be rejected",
            );
        }
    }

    #[test]
    fn discovered_sled_rejects_invalid_subnet() {
        let sled = make_discovered_sled(SledAgentStartState::Started);
        let valid = InvDiscoveredSled::new(
            CollectionUuid::new_v4(),
            RackUuid::new_v4(),
            &sled,
        );

        // Any IPv4 subnet violates the `sled_subnet_family` constraint
        let mut row = valid.clone();
        row.sled_subnet = "10.0.0.0/24".parse().unwrap();
        DiscoveredSled::try_from(row)
            .expect_err("IPv4 sled subnet should be rejected");

        // Wrong prefix length violates the `sled_subnet_prefix` constraint
        for bad in ["fd00:1122:3344:101::/56", "fd00:1122:3344:101::/96"] {
            let mut row = valid.clone();
            row.sled_subnet = bad.parse().unwrap();
            DiscoveredSled::try_from(row).expect_err(
                "sled subnet with wrong prefix length should be rejected",
            );
        }
    }

    #[test]
    fn discovered_sled_rejects_error_when_started() {
        // Violates `start_error_is_null_if_started` constraint
        let sled = make_discovered_sled(SledAgentStartState::Started);
        let mut row = InvDiscoveredSled::new(
            CollectionUuid::new_v4(),
            RackUuid::new_v4(),
            &sled,
        );
        row.last_start_error_seen = Some("oof ouch owie my sled".to_string());
        DiscoveredSled::try_from(row)
            .expect_err("started sled with an error should be rejected");
    }

    #[test]
    fn physical_disk_nvme_health_round_trips() {
        use crate::InvPhysicalDisk;
        use nexus_types::external_api::physical_disk::PhysicalDiskKind;
        use nexus_types::inventory::PhysicalDisk;
        use nexus_types::inventory::PhysicalDiskFirmware;
        use sled_agent_types::disk::DiskIdentity;
        use sled_agent_types::inventory::NvmeHealth;
        use sled_agent_types::inventory::NvmeHealthError;
        use sled_agent_types::inventory::NvmeHealthErrorKind;

        let row_with = |nvme_health| {
            InvPhysicalDisk::new(
                CollectionUuid::new_v4(),
                SledUuid::new_v4(),
                PhysicalDisk {
                    identity: DiskIdentity {
                        vendor: "vendor".to_string(),
                        model: "model".to_string(),
                        serial: "serial".to_string(),
                    },
                    variant: PhysicalDiskKind::U2,
                    pcie_slot: 5,
                    location: Some("N5".to_string()),
                    firmware: PhysicalDiskFirmware::Unknown,
                    nvme_health,
                },
            )
        };

        let reading = Ok(NvmeHealth {
            time_collected: omicron_common::now_db_precision(),
            reliability_degraded: true,
            read_only: false,
        });
        assert_eq!(row_with(reading.clone()).nvme_health(), reading);

        for kind in [
            NvmeHealthErrorKind::LogPageReadFailed,
            NvmeHealthErrorKind::NotPolled,
        ] {
            let error = Err(NvmeHealthError {
                kind,
                message: "no reading".to_string(),
            });
            assert_eq!(row_with(error.clone()).nvme_health(), error);
        }

        // A row written before the health columns existed has all of them
        // NULL.
        let mut old_row = row_with(reading);
        old_row.nvme_health_time_collected = None;
        old_row.nvme_health_reliability_degraded = None;
        old_row.nvme_health_read_only = None;
        assert_eq!(
            old_row.nvme_health(),
            PhysicalDisk::nvme_health_not_recorded()
        );
    }
}
