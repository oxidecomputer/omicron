// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Example collections used for testing

use crate::CollectionBuilder;
use crate::now_db_precision;
use camino::Utf8Path;
use camino::Utf8PathBuf;
use clickhouse_admin_types::keeper::ClickhouseKeeperClusterMembership;
use clickhouse_admin_types::keeper::KeeperId;
use gateway_client::types::SpComponentCaboose;
use gateway_types::component::PowerState;
use gateway_types::component::SpState;
use gateway_types::rot::RotSlot;
use gateway_types::rot::RotState;
use iddqd::id_ord_map;
use nexus_types::inventory::CabooseWhich;
use nexus_types::inventory::DiscoveredRack;
use nexus_types::inventory::DiscoveredSled;
use nexus_types::inventory::InternalDnsGenerationStatus;
use nexus_types::inventory::Psu;
use nexus_types::inventory::PsuIdentity;
use nexus_types::inventory::PsuSlot;
use nexus_types::inventory::PsuState;
use nexus_types::inventory::PsuStatus;
use nexus_types::inventory::RotPage;
use nexus_types::inventory::RotPageWhich;
use nexus_types::inventory::SpType;
use nexus_types::inventory::ZpoolName;
use omicron_cockroach_metrics::MetricValue;
use omicron_cockroach_metrics::PrometheusMetrics;
use omicron_common::address::Ipv6Subnet;
use omicron_common::address::SLED_AGENT_PORT;
use omicron_common::api::external::ByteCount;
use omicron_common::disk::DatasetKind;
use omicron_common::disk::DatasetName;
use omicron_generation_kinds::{GenericGeneration, SledConfigGeneration};
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolUuid;
use sled_agent_resolvable_files_examples::BOOT_PATHS;
use sled_agent_resolvable_files_examples::NON_BOOT_2_PATHS;
use sled_agent_resolvable_files_examples::NON_BOOT_2_UUID;
use sled_agent_resolvable_files_examples::NON_BOOT_3_PATHS;
use sled_agent_resolvable_files_examples::NON_BOOT_3_UUID;
use sled_agent_resolvable_files_examples::NON_BOOT_PATHS;
use sled_agent_resolvable_files_examples::NON_BOOT_UUID;
use sled_agent_resolvable_files_examples::WriteInstallDatasetContext;
use sled_agent_resolvable_files_examples::dataset_missing_error;
use sled_agent_types::disk::DatasetConfig;
use sled_agent_types::disk::DiskIdentity;
use sled_agent_types::disk::DiskVariant;
use sled_agent_types::disk::M2Slot;
use sled_agent_types::disk::OmicronPhysicalDiskConfig;
use sled_agent_types::disk::SharedDatasetConfig;
use sled_agent_types::inventory::BootImageHeader;
use sled_agent_types::inventory::BootPartitionDetails;
use sled_agent_types::inventory::ConfigReconcilerInventory;
use sled_agent_types::inventory::ConfigReconcilerInventoryResult;
use sled_agent_types::inventory::ConfigReconcilerInventoryStatus;
use sled_agent_types::inventory::FmdInventory;
use sled_agent_types::inventory::HostPhase2DesiredSlots;
use sled_agent_types::inventory::InstanceManagerStatus;
use sled_agent_types::inventory::Inventory;
use sled_agent_types::inventory::InventoryDataset;
use sled_agent_types::inventory::InventoryDisk;
use sled_agent_types::inventory::InventoryZpool;
use sled_agent_types::inventory::NvmeHealth;
use sled_agent_types::inventory::NvmeHealthError;
use sled_agent_types::inventory::NvmeHealthErrorKind;
use sled_agent_types::inventory::OmicronFileSourceResolverInventory;
use sled_agent_types::inventory::OmicronSledConfig;
use sled_agent_types::inventory::OmicronSledUpdateDisposition;
use sled_agent_types::inventory::OmicronZonesConfig;
use sled_agent_types::inventory::OrphanedDataset;
use sled_agent_types::inventory::SingleMeasurementInventory;
use sled_agent_types::inventory::SledCpuFamily;
use sled_agent_types::inventory::SledRole;
use sled_agent_types::inventory::SvcEnabledNotOnline;
use sled_agent_types::inventory::SvcEnabledNotOnlineState;
use sled_agent_types::inventory::SvcsEnabledNotOnline;
use sled_agent_types::inventory::SvcsEnabledNotOnlineResult;
use sled_agent_types::inventory::SvcsError;
use sled_agent_types::inventory::WicketSshAuth;
use sled_agent_types::inventory::WicketSshAuthStatus;
use sled_agent_types::inventory::ZpoolHealth;
use sled_agent_types::resolvable_files::MeasurementManifestStatus;
use sled_agent_types::resolvable_files::MupdateOverrideNonBootInfo;
use sled_agent_types::resolvable_files::MupdateOverrideNonBootMismatch;
use sled_agent_types::resolvable_files::MupdateOverrideNonBootResult;
use sled_agent_types::resolvable_files::MupdateOverrideReadError;
use sled_agent_types::resolvable_files::MupdateOverrideStatus;
use sled_agent_types::resolvable_files::OmicronManifestNonBootInfo;
use sled_agent_types::resolvable_files::OmicronManifestNonBootMismatch;
use sled_agent_types::resolvable_files::OmicronManifestNonBootResult;
use sled_agent_types::resolvable_files::OmicronManifestReadError;
use sled_agent_types::resolvable_files::ResolverStatus;
use sled_agent_types::resolvable_files::ZoneManifestStatus;
use sled_agent_types_versions::latest::multirack::SledAgentStartState;
use sled_agent_types_versions::v4::inventory::OmicronZonesConfig as OmicronZonesConfigV4;
use sled_agent_types_versions::v10::inventory::OmicronZonesConfig as OmicronZonesConfigV10;
use sled_agent_types_versions::v11::inventory::OmicronZonesConfig as OmicronZonesConfigV11;
use sled_agent_types_versions::v51::inventory::OmicronZonesConfig as OmicronZonesConfigV51;
use sled_hardware_types::BaseboardId;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use strum::IntoEnumIterator;
use tufaceous_artifact::ArtifactHash;
use uuid::Uuid;

/// The rack ID used for example and test data.
///
/// This is also the rack ID used by the test database setup in
/// `nexus-db-queries` and `nexus-test-utils`, so test inventory collections
/// built from these examples will refer to the same rack as the rest of the
/// test environment.
pub const RACK_UUID: RackUuid =
    RackUuid::from_u128(0xc19a698f_c6f9_4a17_ae30_20d711b8f7dc);

/// Returns an example Collection used for testing
///
/// This collection is intended to cover a variety of possible inventory data,
/// including:
///
/// - all three baseboard types (switch, sled, PSC)
/// - various valid values for all fields (sources, slot numbers, power
///   states, baseboard revisions, cabooses, etc.)
/// - some empty slots
/// - some missing cabooses
/// - some cabooses common to multiple baseboards; others not
/// - serial number reused across different model numbers
/// - discovered racks and sleds for multirack testing
pub fn representative() -> Representative {
    let mut builder = CollectionBuilder::new("example");

    // an ordinary, working sled
    let sled1_bb = builder
        .found_sp_state(
            "fake MGS 1",
            RACK_UUID,
            SpType::Sled,
            3,
            SpState {
                base_mac_address: [0; 6],
                hubris_archive_id: String::from("hubris1"),
                model: String::from("model1"),
                power_state: PowerState::A0,
                revision: 0,
                rot: RotState::V2 {
                    active: RotSlot::A,
                    pending_persistent_boot_preference: None,
                    persistent_boot_preference: RotSlot::A,
                    slot_a_sha3_256_digest: Some(String::from("slotAdigest1")),
                    slot_b_sha3_256_digest: Some(String::from("slotBdigest1")),
                    transient_boot_preference: None,
                },
                serial_number: String::from("s1"),
            },
        )
        .unwrap();

    // another ordinary sled with different values for ordinary fields
    let sled2_bb = builder
        .found_sp_state(
            "fake MGS 2",
            RACK_UUID,
            SpType::Sled,
            4,
            SpState {
                base_mac_address: [1; 6],
                hubris_archive_id: String::from("hubris2"),
                model: String::from("model2"),
                power_state: PowerState::A2,
                revision: 1,
                rot: RotState::V2 {
                    active: RotSlot::B,
                    pending_persistent_boot_preference: Some(RotSlot::A),
                    persistent_boot_preference: RotSlot::A,
                    slot_a_sha3_256_digest: Some(String::from("slotAdigest2")),
                    slot_b_sha3_256_digest: Some(String::from("slotBdigest2")),
                    transient_boot_preference: Some(RotSlot::B),
                },
                // same serial number, which is okay because it's a
                // different model number
                serial_number: String::from("s1"),
            },
        )
        .unwrap();

    // a switch
    let switch1_bb = builder
        .found_sp_state(
            "fake MGS 2",
            RACK_UUID,
            SpType::Switch,
            0,
            SpState {
                base_mac_address: [2; 6],
                hubris_archive_id: String::from("hubris3"),
                model: String::from("model3"),
                power_state: PowerState::A1,
                revision: 2,
                rot: RotState::V2 {
                    active: RotSlot::B,
                    pending_persistent_boot_preference: None,
                    persistent_boot_preference: RotSlot::A,
                    slot_a_sha3_256_digest: Some(String::from("slotAdigest3")),
                    slot_b_sha3_256_digest: Some(String::from("slotBdigest3")),
                    transient_boot_preference: None,
                },
                // same serial number, which is okay because it's a
                // different model number
                serial_number: String::from("s1"),
            },
        )
        .unwrap();

    // a PSC
    let psc_bb = builder
        .found_sp_state(
            "fake MGS 1",
            RACK_UUID,
            SpType::Power,
            1,
            SpState {
                base_mac_address: [3; 6],
                hubris_archive_id: String::from("hubris4"),
                model: String::from("model4"),
                power_state: PowerState::A2,
                revision: 3,
                rot: RotState::V2 {
                    active: RotSlot::B,
                    pending_persistent_boot_preference: None,
                    persistent_boot_preference: RotSlot::A,
                    slot_a_sha3_256_digest: Some(String::from("slotAdigest4")),
                    slot_b_sha3_256_digest: Some(String::from("slotBdigest4")),
                    transient_boot_preference: None,
                },
                serial_number: String::from("s2"),
            },
        )
        .unwrap();

    let psu_device = ExamplePsuKind::Mwocp68;
    let mut psus = power_shelf_psus(
        "fake MGS 1",
        psu_device,
        [
            Some(Ok("LL2111Q9002T")),
            Some(Ok("LL2111Q9003T")),
            Some(Ok("LL2111Q9013T")),
            Some(Err("fake VPD read error")),
            Some(Ok("LL2115Q1001T")),
            None,
        ],
    );
    // Simulate a PSU whose VPD was read successfully, but whose `MFR_REVISION`
    // is not in the expected format, so its firmware revisions could not be
    // parsed.
    psus[2].state = Some(PsuState {
        status: PsuStatus::Present,
        identity: Ok(psu_identity_with_revision(
            psu_device,
            "LL2111Q9013T",
            "0762-0701",
        )),
    });
    for psu in psus {
        builder.found_psu(&psc_bb, 1, psu).unwrap();
    }

    // a sled with no RoT state or other optional fields
    let sled3_bb = builder
        .found_sp_state(
            "fake MGS 1",
            RACK_UUID,
            SpType::Sled,
            5,
            SpState {
                base_mac_address: [4; 6],
                hubris_archive_id: String::from("hubris5"),
                model: String::from("model1"),
                power_state: PowerState::A2,
                revision: 1,
                rot: RotState::CommunicationFailed {
                    message: String::from("test suite injected error"),
                },
                serial_number: String::from("s2"),
            },
        )
        .unwrap();

    // Report some phase 1 active slots.
    builder
        .found_host_phase_1_active_slot(&sled1_bb, "fake MGS 1", M2Slot::A)
        .unwrap();
    builder
        .found_host_phase_1_active_slot(&sled2_bb, "fake MGS 1", M2Slot::B)
        .unwrap();

    // Report some phase 1 hashes.
    //
    // We'll report hashes for both slots for sled 1, only a hash for slot B on
    // sled 2, and no hashes for sled 3.
    builder
        .found_host_phase_1_flash_hash(
            &sled1_bb,
            M2Slot::A,
            "fake MGS 1",
            ArtifactHash([1; 32]),
        )
        .unwrap();
    builder
        .found_host_phase_1_flash_hash(
            &sled1_bb,
            M2Slot::B,
            "fake MGS 1",
            ArtifactHash([2; 32]),
        )
        .unwrap();
    builder
        .found_host_phase_1_flash_hash(
            &sled2_bb,
            M2Slot::B,
            "fake MGS 1",
            ArtifactHash([3; 32]),
        )
        .unwrap();

    // Report some cabooses.

    // We'll use the same cabooses for most of these components, although
    // that's not possible in a real system.  We deliberately construct a
    // new value each time to make sure the builder correctly normalizes it.
    let common_caboose_baseboards = [&sled1_bb, &sled2_bb, &switch1_bb];
    for bb in &common_caboose_baseboards {
        for which in CabooseWhich::iter() {
            assert!(!builder.found_caboose_already(bb, which));
            builder
                .found_caboose(bb, which, "test suite", caboose("1"))
                .unwrap();
            assert!(builder.found_caboose_already(bb, which));
        }
    }

    // For the PSC, use different cabooses for both slots of both the SP and
    // RoT, just to exercise that we correctly keep track of different
    // cabooses.
    builder
        .found_caboose(
            &psc_bb,
            CabooseWhich::SpSlot0,
            "test suite",
            caboose("psc_sp_0"),
        )
        .unwrap();
    builder
        .found_caboose(
            &psc_bb,
            CabooseWhich::SpSlot1,
            "test suite",
            caboose("psc_sp_1"),
        )
        .unwrap();
    builder
        .found_caboose(
            &psc_bb,
            CabooseWhich::RotSlotA,
            "test suite",
            caboose("psc_rot_a"),
        )
        .unwrap();
    builder
        .found_caboose(
            &psc_bb,
            CabooseWhich::RotSlotB,
            "test suite",
            caboose("psc_rot_b"),
        )
        .unwrap();

    // We deliberately provide no cabooses for sled3.

    // Report some RoT pages.

    // We'll use the same RoT pages for most of these components, although
    // that's not possible in a real system. We deliberately construct a new
    // value each time to make sure the builder correctly normalizes it.
    let common_rot_page_baseboards = [&sled1_bb, &sled3_bb, &switch1_bb];
    for bb in common_rot_page_baseboards {
        for which in RotPageWhich::iter() {
            assert!(!builder.found_rot_page_already(bb, which));
            builder
                .found_rot_page(bb, which, "test suite", rot_page("1"))
                .unwrap();
            assert!(builder.found_rot_page_already(bb, which));
        }
    }

    // For the PSC, use different RoT page data for each kind of page, just to
    // exercise that we correctly keep track of different data values.
    builder
        .found_rot_page(
            &psc_bb,
            RotPageWhich::Cmpa,
            "test suite",
            rot_page("psc cmpa"),
        )
        .unwrap();
    builder
        .found_rot_page(
            &psc_bb,
            RotPageWhich::CfpaActive,
            "test suite",
            rot_page("psc cfpa active"),
        )
        .unwrap();
    builder
        .found_rot_page(
            &psc_bb,
            RotPageWhich::CfpaInactive,
            "test suite",
            rot_page("psc cfpa inactive"),
        )
        .unwrap();
    builder
        .found_rot_page(
            &psc_bb,
            RotPageWhich::CfpaScratch,
            "test suite",
            rot_page("psc cfpa scratch"),
        )
        .unwrap();

    // We deliberately provide no RoT pages for sled2.

    // Report a representative set of Omicron zones, used in the sled-agent
    // constructors below.
    //
    // We've hand-selected a minimal set of files to cover each type of zone.
    // These files were constructed by:
    //
    // (1) copying the "omicron zones" ledgers from the sleds in a working
    //     Omicron deployment
    // (2) pretty-printing each one with `json --in-place --file FILENAME`
    // (3) adjusting the format slightly with
    //         `jq '{ generation: .omicron_generation, zones: .zones }'`
    //
    // Note that these files are in an older format of the zone configuration
    // types. Rather than rewrite these, we're relying on existing conversion
    // code, which we already have in order to support the sled-agent's
    // versioned API in any case.
    let sled14_data = include_str!("../example-data/madrid-sled14.json");
    let sled16_data = include_str!("../example-data/madrid-sled16.json");
    let sled17_data = include_str!("../example-data/madrid-sled17.json");
    let extract_current_omicron_zones_config = |data: &str| {
        let as_v4: OmicronZonesConfigV4 = serde_json::from_str(data).unwrap();
        OmicronZonesConfigV10::try_from(as_v4)
            .and_then(OmicronZonesConfigV11::try_from)
            .map(OmicronZonesConfigV51::from)
            .map(OmicronZonesConfig::from)
    };
    let sled14 = extract_current_omicron_zones_config(sled14_data).unwrap();
    let sled16 = extract_current_omicron_zones_config(sled16_data).unwrap();
    let sled17 = extract_current_omicron_zones_config(sled17_data).unwrap();

    // Convert these to `OmicronSledConfig`s. We'll start with empty disks and
    // datasets for now, and add to them below for sled14.
    let mut sled14 = OmicronSledConfig {
        generation: SledConfigGeneration::from_untyped_generation(
            sled14.generation,
        ),
        disks: Default::default(),
        datasets: Default::default(),
        zones: sled14.zones.into_iter().collect(),
        remove_mupdate_override: None,
        host_phase_2: HostPhase2DesiredSlots::current_contents(),
        measurements: Default::default(),
        update_disposition: OmicronSledUpdateDisposition::Available,
        wicket_ssh_auth: WicketSshAuth::initial(),
    };
    let sled16 = OmicronSledConfig {
        generation: SledConfigGeneration::from_untyped_generation(
            sled16.generation,
        ),
        disks: Default::default(),
        datasets: Default::default(),
        zones: sled16.zones.into_iter().collect(),
        remove_mupdate_override: None,
        host_phase_2: HostPhase2DesiredSlots::current_contents(),
        measurements: Default::default(),
        update_disposition: OmicronSledUpdateDisposition::Available,
        wicket_ssh_auth: WicketSshAuth::initial(),
    };
    let sled17 = OmicronSledConfig {
        generation: SledConfigGeneration::from_untyped_generation(
            sled17.generation,
        ),
        disks: Default::default(),
        datasets: Default::default(),
        zones: sled17.zones.into_iter().collect(),
        remove_mupdate_override: None,
        host_phase_2: HostPhase2DesiredSlots::current_contents(),
        measurements: Default::default(),
        update_disposition: OmicronSledUpdateDisposition::Evacuating,
        wicket_ssh_auth: WicketSshAuth::initial(),
    };

    // Create iterator producing fixed IDs.
    let mut disk_id_iter = std::iter::from_fn({
        //              "physicaldisk"
        let mut value = "70687973-6963-616c-6469-736b00000000"
            .parse::<Uuid>()
            .unwrap()
            .as_u128();
        move || {
            value += 1;
            Some(PhysicalDiskUuid::from_u128(value))
        }
    });
    let mut zpool_id_iter = std::iter::from_fn({
        //              "zpool"
        let mut value = "7a706f6f-6c00-0000-0000-000000000000"
            .parse::<Uuid>()
            .unwrap()
            .as_u128();
        move || {
            value += 1;
            Some(ZpoolUuid::from_u128(value))
        }
    });

    // Report some sled agents.
    //
    // This first one will match "sled1_bb"'s baseboard information.
    let sled_agent_id_basic =
        "c5aec1df-b897-49e4-8085-ccd975f9b529".parse().unwrap();

    // Add some disks to this first sled. The datastore reads disks back in
    // PCIe slot order, so keep this list sorted by `pcie_slot`.
    let disks = vec![
        // Let's say we have a couple different vendors for our U.2s...
        InventoryDisk {
            identity: DiskIdentity {
                vendor: "memetendo".to_string(),
                model: "swatch".to_string(),
                serial: "0001".to_string(),
            },
            variant: DiskVariant::U2,
            pcie_slot: 0,
            location: Some("N0".to_string()),
            active_firmware_slot: 1,
            next_active_firmware_slot: None,
            number_of_firmware_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("EXAMP1".to_string())],
            nvme_health: Ok(NvmeHealth::new_fake(now_db_precision())),
        },
        InventoryDisk {
            identity: DiskIdentity {
                vendor: "memetendo".to_string(),
                model: "swatch".to_string(),
                serial: "0002".to_string(),
            },
            variant: DiskVariant::U2,
            pcie_slot: 1,
            location: Some("N1".to_string()),
            active_firmware_slot: 1,
            next_active_firmware_slot: None,
            number_of_firmware_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("EXAMP1".to_string())],
            nvme_health: Ok(NvmeHealth {
                reliability_degraded: true,
                read_only: true,
                ..NvmeHealth::new_fake(now_db_precision())
            }),
        },
        InventoryDisk {
            identity: DiskIdentity {
                vendor: "tony".to_string(),
                model: "craystation".to_string(),
                serial: "5".to_string(),
            },
            variant: DiskVariant::U2,
            pcie_slot: 2,
            location: Some("N2".to_string()),
            active_firmware_slot: 1,
            next_active_firmware_slot: None,
            number_of_firmware_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("EXAMP1".to_string())],
            nvme_health: Err(NvmeHealthError {
                kind: NvmeHealthErrorKind::LogPageReadFailed,
                message: "example read failure".to_string(),
            }),
        },
        // ... and one manufacturer for our M.2.
        InventoryDisk {
            identity: DiskIdentity {
                vendor: "macrohard".to_string(),
                model: "box".to_string(),
                serial: "XXIV".to_string(),
            },
            variant: DiskVariant::M2,
            pcie_slot: 18,
            location: Some("M.2 West".to_string()),
            active_firmware_slot: 1,
            next_active_firmware_slot: None,
            number_of_firmware_slots: 1,
            slot1_is_read_only: true,
            slot_firmware_versions: vec![Some("EXAMP1".to_string())],
            nvme_health: Err(NvmeHealthError {
                kind: NvmeHealthErrorKind::NotPolled,
                message: "example unpolled disk".to_string(),
            }),
        },
    ];
    let mut zpools = Vec::new();
    for disk in &disks {
        let pool_id = zpool_id_iter.next().unwrap();
        sled14
            .disks
            .insert_unique(OmicronPhysicalDiskConfig {
                identity: disk.identity.clone(),
                id: disk_id_iter.next().unwrap(),
                pool_id,
            })
            .unwrap();
        zpools.push(InventoryZpool {
            id: pool_id,
            total_size: ByteCount::from(4096),
            health: ZpoolHealth::Online,
        });
    }
    let dataset_name = DatasetName::new(
        ZpoolName::new_external(zpools[0].id),
        DatasetKind::Debug,
    );
    let datasets = vec![InventoryDataset {
        id: Some("afc00483-0d7b-4181-87d5-0def937d3cd7".parse().unwrap()),
        name: dataset_name.full_name(),
        available: ByteCount::from(1024),
        used: ByteCount::from(0),
        quota: None,
        reservation: None,
        compression: "lz4".to_string(),
    }];
    sled14
        .datasets
        .insert_unique(DatasetConfig {
            id: datasets[0].id.unwrap(),
            name: dataset_name,
            inner: SharedDatasetConfig {
                compression: datasets[0].compression.parse().unwrap(),
                quota: datasets[0].quota,
                reservation: datasets[0].reservation,
            },
        })
        .unwrap();

    builder
        .found_sled_inventory(
            "fake sled agent 1",
            sled_agent(
                sled_agent_id_basic,
                BaseboardId {
                    part_number: String::from("model1"),
                    serial_number: String::from("s1"),
                },
                SledRole::Gimlet,
                disks,
                zpools,
                datasets,
                Some(sled14),
                file_source_resolver(
                    OmicronFileSourceResolverExampleKind::Success {
                        deserialized_zone_manifest: true,
                        has_mupdate_override: true,
                    },
                ),
                SvcsEnabledNotOnlineResult::DataUnavailable,
            ),
        )
        .unwrap();

    // Here, we report a different sled *with* baseboard information that
    // doesn't match one of the baseboards we found.  This is unlikely but could
    // happen.  Make this one a Scrimlet.
    let sled4_bb = Arc::new(BaseboardId {
        part_number: String::from("model1"),
        serial_number: String::from("s4"),
    });
    let sled_agent_id_extra =
        "d7efa9c4-833d-4354-a9a2-94ba9715c154".parse().unwrap();
    builder
        .found_sled_inventory(
            "fake sled agent 4",
            sled_agent(
                sled_agent_id_extra,
                (*sled4_bb).clone(),
                SledRole::Scrimlet,
                vec![],
                vec![],
                vec![],
                Some(sled16),
                file_source_resolver(
                    OmicronFileSourceResolverExampleKind::Success {
                        deserialized_zone_manifest: false,
                        has_mupdate_override: false,
                    },
                ),
                SvcsEnabledNotOnlineResult::DataUnavailable,
            ),
        )
        .unwrap();

    // Now report a couple more sleds with their own distinct baseboards.
    let sled_agent_id_pc =
        "c4a5325b-e852-4747-b28a-8aaa7eded8a0".parse().unwrap();

    let sled5_bb = Arc::new(BaseboardId {
        part_number: String::from("fellofftruck"),
        serial_number: String::from("fellofftruck1"),
    });
    builder
        .found_sled_inventory(
            "fake sled agent 5",
            sled_agent(
                sled_agent_id_pc,
                (*sled5_bb).clone(),
                SledRole::Gimlet,
                vec![],
                vec![],
                vec![],
                Some(sled17),
                // Simulate a mismatch in this case with the mupdate override
                // being present. There's one case that's unexplored: mismatch
                // with no mupdate override. But to express that case we would
                // need an additional fifth sled.
                file_source_resolver(
                    OmicronFileSourceResolverExampleKind::Mismatch {
                        has_mupdate_override: true,
                    },
                ),
                // Simulate an error running the svcs command when retrieving
                // SMF service status
                SvcsEnabledNotOnlineResult::SvcsCmdError(SvcsError {
                    error: "Command failed with status: 2".to_string(),
                    time_of_status: "2026-01-01T00:00:00Z".parse().unwrap(),
                }),
            ),
        )
        .unwrap();

    // Finally, report one more sled with its own baseboard.
    let sled_agent_id_unknown =
        "5c5b4cf9-3e13-45fd-871c-f177d6537510".parse().unwrap();

    let sled6_bb = Arc::new(BaseboardId {
        part_number: "test".to_string(),
        serial_number: "test".to_string(),
    });
    builder
        .found_sled_inventory(
            "fake sled agent 6",
            sled_agent(
                sled_agent_id_unknown,
                (*sled6_bb).clone(),
                SledRole::Gimlet,
                vec![],
                vec![],
                vec![],
                // We only have omicron zones for three sleds so report no sled
                // config here.
                None,
                // Simulate an error here.
                file_source_resolver(
                    OmicronFileSourceResolverExampleKind::Error,
                ),
                SvcsEnabledNotOnlineResult::SvcsEnabledNotOnline(
                    SvcsEnabledNotOnline {
                        services: vec![SvcEnabledNotOnline {
                            fmri: "svc:/site/fake-service:default".to_string(),
                            zone: "global".to_string(),
                            state: SvcEnabledNotOnlineState::Maintenance,
                        }],
                        errors: vec!["an unimportant error".to_string()],
                        time_of_status: "2026-01-01T00:00:00Z".parse().unwrap(),
                    },
                ),
            ),
        )
        .unwrap();

    builder.found_clickhouse_keeper_cluster_membership(
        ClickhouseKeeperClusterMembership {
            queried_keeper: KeeperId(1),
            leader_committed_log_index: 1000,
            raft_config: [KeeperId(1)].into_iter().collect(),
        },
    );

    builder.found_cockroach_metrics(
        cockroach_admin_types::node::InternalNodeId::new("1".to_string()),
        PrometheusMetrics {
            metrics: BTreeMap::from([(
                "ranges_underreplicated".to_string(),
                MetricValue::Unsigned(0),
            )]),
        },
    );

    builder
        .found_ntp_timesync(nexus_types::inventory::TimeSync {
            zone_id: omicron_uuid_kinds::OmicronZoneUuid::new_v4(),
            synced: true,
        })
        .unwrap();

    builder
        .found_internal_dns_generation_status(InternalDnsGenerationStatus {
            zone_id: omicron_uuid_kinds::OmicronZoneUuid::new_v4(),
            generation: 1.into(),
        })
        .unwrap();

    // Report a couple of other racks we've discovered, so we can test multirack
    // scenarios. The first has sleds in each of the possible sled-agent start
    // states; the second has no sleds, which is unlikely to ever happen in
    // practice, but it's nice to know that we won't blow up if it does.
    let discovered_sled =
        |serial_number: &str, sled_subnet: &str, sled_agent_start_state| {
            DiscoveredSled {
                sled_id: SledUuid::new_v4(),
                baseboard_id: BaseboardId {
                    part_number: "913-0000019".to_string(),
                    serial_number: serial_number.to_string(),
                },
                sled_subnet: Ipv6Subnet::new(sled_subnet.parse().unwrap()),
                sled_agent_start_state,
            }
        };
    builder
        .found_discovered_rack(DiscoveredRack {
            rack_id: RackUuid::new_v4(),
            rack_subnet: Ipv6Subnet::new("fd00:5566:7788::".parse().unwrap()),
            join_service_ip: "fd00:5566:7788:101::1".parse().unwrap(),
            join_service_port: SLED_AGENT_PORT,
            discovered_sleds: id_ord_map! {
                discovered_sled(
                    "discovered-sled-started",
                    "fd00:5566:7788:101::",
                    SledAgentStartState::Started,
                ),
                discovered_sled(
                    "discovered-sled-in-progress",
                    "fd00:5566:7788:102::",
                    SledAgentStartState::InProgress { last_error: None },
                ),
                discovered_sled(
                    "discovered-sled-error",
                    "fd00:5566:7788:103::",
                    SledAgentStartState::InProgress {
                        last_error: Some(
                            "The System is Down".to_string(),
                        ),
                    },
                ),
            },
        })
        .unwrap();
    builder
        .found_discovered_rack(DiscoveredRack {
            rack_id: RackUuid::new_v4(),
            rack_subnet: Ipv6Subnet::new("fd00:99aa:bbcc::".parse().unwrap()),
            join_service_ip: "fd00:99aa:bbcc:101::1".parse().unwrap(),
            join_service_port: SLED_AGENT_PORT,
            discovered_sleds: id_ord_map! {},
        })
        .unwrap();

    Representative {
        builder,
        sleds: [sled1_bb, sled2_bb, sled3_bb, sled4_bb, sled5_bb, sled6_bb],
        switch: switch1_bb,
        psc: psc_bb,
        sled_agents: [
            sled_agent_id_basic,
            sled_agent_id_extra,
            sled_agent_id_pc,
            sled_agent_id_unknown,
        ],
    }
}

pub struct Representative {
    pub builder: CollectionBuilder,
    pub sleds: [Arc<BaseboardId>; 6],
    pub switch: Arc<BaseboardId>,
    pub psc: Arc<BaseboardId>,
    pub sled_agents: [SledUuid; 4],
}

impl Representative {
    pub fn new(
        builder: CollectionBuilder,
        sleds: [Arc<BaseboardId>; 6],
        switch: Arc<BaseboardId>,
        psc: Arc<BaseboardId>,
        sled_agents: [SledUuid; 4],
    ) -> Self {
        Self { builder, sleds, switch, psc, sled_agents }
    }
}

/// Returns an SP state that can be used to populate a collection for testing
pub fn sp_state(unique: &str) -> SpState {
    SpState {
        base_mac_address: [0; 6],
        hubris_archive_id: format!("hubris{}", unique),
        model: format!("model{}", unique),
        power_state: PowerState::A2,
        revision: 0,
        rot: RotState::V2 {
            active: RotSlot::A,
            pending_persistent_boot_preference: None,
            persistent_boot_preference: RotSlot::A,
            slot_a_sha3_256_digest: Some(String::from("slotAdigest1")),
            slot_b_sha3_256_digest: Some(String::from("slotBdigest1")),
            transient_boot_preference: None,
        },
        serial_number: format!("serial{}", unique),
    }
}

pub fn caboose(unique: &str) -> SpComponentCaboose {
    SpComponentCaboose {
        board: format!("board_{}", unique),
        git_commit: format!("git_commit_{}", unique),
        name: format!("name_{}", unique),
        version: format!("version_{}", unique),
        sign: Some(format!("sign_{}", unique)),
        epoch: None,
    }
}

pub fn rot_page(unique: &str) -> RotPage {
    use base64::Engine;
    RotPage {
        data_base64: base64::engine::general_purpose::STANDARD.encode(unique),
    }
}

#[derive(Copy, Clone, Debug)]
pub enum ExamplePsuKind {
    Mwocp68,
    Mwocp67,
}

impl ExamplePsuKind {
    pub fn hubris_device_type(&self) -> String {
        match self {
            ExamplePsuKind::Mwocp68 => String::from("mwocp68"),
            ExamplePsuKind::Mwocp67 => String::from("mwocp67"),
        }
    }
}

/// Constructs a realistic-looking PSU identity for a muRata PSU.
pub fn psu_identity(
    kind: ExamplePsuKind,
    serial: impl ToString,
) -> PsuIdentity {
    psu_identity_with_revision(kind, serial, "0762-0701-0000")
}

/// Constructs a realistic-looking PSU identity for a muRata PSU, with the given
/// `MFR_REVISION` value.
pub fn psu_identity_with_revision(
    kind: ExamplePsuKind,
    serial: impl ToString,
    mfr_revision: impl ToString,
) -> PsuIdentity {
    let mfr_model = match kind {
        ExamplePsuKind::Mwocp68 => String::from("MWOCP68-3600-D-RM"),
        ExamplePsuKind::Mwocp67 => String::from("MWOCP67-5500-B-RM"),
    };
    let mfr_serial = serial.to_string();
    // muRata's date fields are 4 digits, which also appear in the serial
    // number; if the caller provided a serial number that looks like a real
    // one, extract the date from that. otherwise, make something up i guess...
    let mfr_date = mfr_serial
        .get(2..6)
        .filter(|date| date.chars().all(|c| c.is_numeric()))
        .unwrap_or("2111")
        .to_string();
    PsuIdentity {
        mfr_id: String::from("Murata-PS"),
        mfr_model,
        mfr_revision: mfr_revision.to_string(),
        mfr_location: String::from("China"),
        mfr_date,
        mfr_serial,
    }
}

/// Constructs an entry for a present PSU, with the given source, PSU slot, and
/// serial number. If `serial` is `Ok`, a valid PSU VPD identity is simulated;
/// if it is `Err`, a VPD read error with the given message is simulated,
/// instead.
pub fn psu(
    source: impl ToString,
    slot: PsuSlot,
    kind: ExamplePsuKind,
    serial: Result<impl ToString, impl ToString>,
) -> Psu {
    let identity = serial
        .map(|serial| psu_identity(kind, serial))
        .map_err(|e| e.to_string());
    Psu {
        source: source.to_string(),
        slot,
        hubris_device_type: kind.hubris_device_type(),
        time_collected: now_db_precision(),
        state: Some(PsuState { status: PsuStatus::Present, identity }),
    }
}

/// Constructs an entry for a PSU slot that contains no PSU.
pub fn psu_missing(
    source: impl ToString,
    slot: PsuSlot,
    kind: ExamplePsuKind,
) -> Psu {
    Psu {
        source: source.to_string(),
        slot,
        hubris_device_type: kind.hubris_device_type(),
        time_collected: now_db_precision(),
        state: None,
    }
}

/// Constructs the PSUs reported by a PSC in a single inventory of its power
/// shelf.
///
/// The PSC always reports all six PSU slots, even if some are empty, so this
/// takes one entry per slot, in order from `PSU0` to `PSU5`. If the entry for a
/// given slot is `None`, the returned array contains a [`Psu`] representing a
/// slot where no PSU is present. If the entry is `Some`, then the provided
/// `Result` represents the result of reading the PSU's VPD identity. `Ok` with
/// a string represents the serial number of a successful VPD read, while `Err`
/// represents a simulated error reading the VPD from a PSU.
pub fn power_shelf_psus(
    source: &str,
    kind: ExamplePsuKind,
    psus: [Option<Result<&str, &str>>; 6],
) -> [Psu; 6] {
    let mut slots = PsuSlot::ALL.iter().copied();
    psus.map(|serial| {
        let slot = slots.next().expect("PsuSlot::ALL has 6 entries");
        match serial {
            Some(serial) => psu(source, slot, kind, serial),
            None => psu_missing(source, slot, kind),
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OmicronFileSourceResolverExampleKind {
    /// Success, with or without treating the manifest as deserialized and the
    /// mupdate override being present.
    Success { deserialized_zone_manifest: bool, has_mupdate_override: bool },

    /// The zone manifest is successfully read but doesn't match entries on
    /// disk.
    Mismatch { has_mupdate_override: bool },

    /// Errors while reading the zone manifest and mupdate override status.
    Error,
}

/// Generate an example zone image resolver inventory.
pub fn file_source_resolver(
    kind: OmicronFileSourceResolverExampleKind,
) -> OmicronFileSourceResolverInventory {
    let dir_path = Utf8Path::new("/some/path");

    // Create a bunch of contexts.
    let mut cx = WriteInstallDatasetContext::new_basic();

    let mut invalid_cx = WriteInstallDatasetContext::new_basic();
    invalid_cx.make_error_cases();

    // Determine the zone manifest and mupdate override results for the boot
    // disk.
    let (measurement_m_result, boot_zm_result, boot_override_result) =
        match kind {
            OmicronFileSourceResolverExampleKind::Success {
                deserialized_zone_manifest,
                has_mupdate_override,
            } => {
                if !deserialized_zone_manifest {
                    cx.write_zone_manifest_to_disk(false);
                }
                let zm_result = Ok(cx.expected_result(
                    &dir_path.join(&BOOT_PATHS.install_dataset),
                ));
                let measurement_m_result = Ok(cx.expected_result(
                    &dir_path.join(&BOOT_PATHS.install_dataset),
                ));
                let override_result =
                    Ok(has_mupdate_override.then(|| cx.override_info()));
                (measurement_m_result, zm_result, override_result)
            }
            OmicronFileSourceResolverExampleKind::Mismatch {
                has_mupdate_override,
            } => {
                // In this case, the zone manifest result is generated using the
                // invalid (mismatched) context.
                let zm_result = Ok(invalid_cx.expected_result(
                    &dir_path.join(&BOOT_PATHS.install_dataset),
                ));

                let measurement_m_result = Ok(invalid_cx.expected_result(
                    &dir_path.join(&BOOT_PATHS.install_dataset),
                ));

                let override_result =
                    Ok(has_mupdate_override.then(|| cx.override_info()));
                (measurement_m_result, zm_result, override_result)
            }
            OmicronFileSourceResolverExampleKind::Error => {
                // Use the invalid context to generate an error.
                let zm_result = Err(OmicronManifestReadError::InstallMetadata(
                    dataset_missing_error(
                        &dir_path.join(&BOOT_PATHS.install_dataset),
                    ),
                ));
                // Use the invalid context to generate an error.
                let measurement_m_result =
                    Err(OmicronManifestReadError::InstallMetadata(
                        dataset_missing_error(
                            &dir_path.join(&BOOT_PATHS.install_dataset),
                        ),
                    ));

                let override_result =
                    Err(MupdateOverrideReadError::InstallMetadata(
                        dataset_missing_error(
                            &dir_path.join(&BOOT_PATHS.install_dataset),
                        ),
                    ));
                (measurement_m_result, zm_result, override_result)
            }
        };

    // Generate a status struct first.
    let status = ResolverStatus {
        measurement_manifest: MeasurementManifestStatus {
            boot_disk_path: dir_path.join(&BOOT_PATHS.measurements_json),
            boot_disk_result: measurement_m_result,
            non_boot_disk_metadata: id_ord_map! {
                // Non-boot disk metadata that matches.
                OmicronManifestNonBootInfo {
                    zpool_id: NON_BOOT_UUID,
                    dataset_dir: dir_path.join(&NON_BOOT_PATHS.install_dataset),
                    path: dir_path.join(&NON_BOOT_PATHS.measurements_json),
                    // XXX Technically, if the boot disk had an error, this
                    // can't be Matches. We choose to punt on this issue because
                    // the conversion to the inventory type squishes down
                    // errors into a string.
                    result: OmicronManifestNonBootResult::Matches(
                        cx.expected_result(
                            &dir_path.join(&NON_BOOT_PATHS.install_dataset)
                        )
                    ),
                },
                // Non-boot disk mismatch (zones different + errors).
                OmicronManifestNonBootInfo {
                    zpool_id: NON_BOOT_2_UUID,
                    dataset_dir: dir_path.join(&NON_BOOT_2_PATHS.install_dataset),
                    path: dir_path.join(&NON_BOOT_2_PATHS.measurements_json),
                    result: OmicronManifestNonBootResult::Mismatch(
                        OmicronManifestNonBootMismatch::ValueMismatch {
                            non_boot_disk_result: invalid_cx.expected_result(
                                &dir_path.join(&NON_BOOT_2_PATHS.install_dataset),
                            ),
                        },
                    ),
                },
                // Non-boot disk mismatch (error reading zone manifest).
                OmicronManifestNonBootInfo {
                    zpool_id: NON_BOOT_3_UUID,
                    dataset_dir: dir_path.join(&NON_BOOT_3_PATHS.install_dataset),
                    path: dir_path.join(&NON_BOOT_3_PATHS.measurements_json),
                    result: OmicronManifestNonBootResult::ReadError(
                        dataset_missing_error(
                            &dir_path.join(&NON_BOOT_3_PATHS.install_dataset),
                        ).into(),
                    ),
                },
            },
        },

        zone_manifest: ZoneManifestStatus {
            boot_disk_path: dir_path.join(&BOOT_PATHS.zones_json),
            boot_disk_result: boot_zm_result,
            non_boot_disk_metadata: id_ord_map! {
                // Non-boot disk metadata that matches.
                OmicronManifestNonBootInfo {
                    zpool_id: NON_BOOT_UUID,
                    dataset_dir: dir_path.join(&NON_BOOT_PATHS.install_dataset),
                    path: dir_path.join(&NON_BOOT_PATHS.zones_json),
                    // XXX Technically, if the boot disk had an error, this
                    // can't be Matches. We choose to punt on this issue because
                    // the conversion to the inventory type squishes down
                    // errors into a string.
                    result: OmicronManifestNonBootResult::Matches(
                        cx.expected_result(
                            &dir_path.join(&NON_BOOT_PATHS.install_dataset)
                        )
                    ),
                },
                // Non-boot disk mismatch (zones different + errors).
                OmicronManifestNonBootInfo {
                    zpool_id: NON_BOOT_2_UUID,
                    dataset_dir: dir_path.join(&NON_BOOT_2_PATHS.install_dataset),
                    path: dir_path.join(&NON_BOOT_2_PATHS.zones_json),
                    result: OmicronManifestNonBootResult::Mismatch(
                        OmicronManifestNonBootMismatch::ValueMismatch {
                            non_boot_disk_result: invalid_cx.expected_result(
                                &dir_path.join(&NON_BOOT_2_PATHS.install_dataset),
                            ),
                        },
                    ),
                },
                // Non-boot disk mismatch (error reading zone manifest).
                OmicronManifestNonBootInfo {
                    zpool_id: NON_BOOT_3_UUID,
                    dataset_dir: dir_path.join(&NON_BOOT_3_PATHS.install_dataset),
                    path: dir_path.join(&NON_BOOT_3_PATHS.zones_json),
                    result: OmicronManifestNonBootResult::ReadError(
                        dataset_missing_error(
                            &dir_path.join(&NON_BOOT_3_PATHS.install_dataset),
                        ).into(),
                    ),
                },
            },
        },
        mupdate_override: MupdateOverrideStatus {
            boot_disk_path: dir_path.join(&BOOT_PATHS.mupdate_override_json),
            boot_disk_override: boot_override_result,
            non_boot_disk_overrides: id_ord_map! {
                // Non-boot disk mupdate overrides that match.
                MupdateOverrideNonBootInfo {
                    zpool_id: NON_BOOT_UUID,
                    path: dir_path.join(&NON_BOOT_PATHS.mupdate_override_json),
                    // XXX Technically, if the boot disk had an error, this
                    // can't be Matches. We choose to punt on this issue because
                    // the conversion to the inventory type squishes down errors
                    // into a string.
                    result: MupdateOverrideNonBootResult::MatchesPresent,
                },
                // Non-boot disk mupdate overrides that have a mismatch.
                MupdateOverrideNonBootInfo {
                    zpool_id: NON_BOOT_2_UUID,
                    path: dir_path.join(&NON_BOOT_2_PATHS.mupdate_override_json),
                    result: MupdateOverrideNonBootResult::Mismatch(
                        MupdateOverrideNonBootMismatch::BootPresentOtherAbsent,
                    ),
                },
                // Non-boot disk updates (error reading zone manifest).
                MupdateOverrideNonBootInfo {
                    zpool_id: NON_BOOT_3_UUID,
                    path: dir_path.join(&NON_BOOT_3_PATHS.mupdate_override_json),
                    result: MupdateOverrideNonBootResult::ReadError(
                        dataset_missing_error(
                            &dir_path.join(&NON_BOOT_3_PATHS.install_dataset),
                        ).into(),
                    ),
                },
            },
        },
        image_directory_override: None,
        measurement_directory_override: None,
    };

    status.to_inventory()
}

#[expect(clippy::too_many_arguments)]
pub fn sled_agent(
    sled_id: SledUuid,
    baseboard_id: BaseboardId,
    sled_role: SledRole,
    disks: Vec<InventoryDisk>,
    zpools: Vec<InventoryZpool>,
    datasets: Vec<InventoryDataset>,
    ledgered_sled_config: Option<OmicronSledConfig>,
    file_source_resolver: OmicronFileSourceResolverInventory,
    smf_services_enabled_not_online: SvcsEnabledNotOnlineResult,
) -> Inventory {
    // Assume the `ledgered_sled_config` was reconciled successfully.
    let last_reconciliation = ledgered_sled_config.clone().map(|config| {
        let mut inv = ConfigReconcilerInventory::debug_assume_success(config);

        // Add an orphaned dataset with no tie to other pools/datasets.
        inv.orphaned_datasets.insert_overwrite(OrphanedDataset {
            name: DatasetName::new(
                ZpoolName::new_external(ZpoolUuid::new_v4()),
                DatasetKind::ExternalDns,
            ),
            reason: "example orphaned dataset".to_string(),
            id: Some(DatasetUuid::new_v4()),
            mounted: false,
            available: 0.into(),
            used: 0.into(),
        });

        // Fill in some fake boot partition details.
        inv.boot_partitions.boot_disk = Ok(M2Slot::A);
        inv.boot_partitions.slot_a = Ok(BootPartitionDetails {
            header: BootImageHeader {
                flags: 0,
                data_size: 10_000,
                image_size: 10_000,
                target_size: 10_000,
                sha256: [0; 32],
                image_name: "fake image for tests".to_string(),
            },
            artifact_hash: ArtifactHash([1; 32]),
            artifact_size: 10_000 + 4096,
        });

        inv
    });

    let reconciler_status = if last_reconciliation.is_some() {
        ConfigReconcilerInventoryStatus::Idle {
            completed_at: now_db_precision(),
            ran_for: Duration::from_secs(5),
        }
    } else {
        ConfigReconcilerInventoryStatus::NotYetRun
    };

    let mut reference_measurements = iddqd::IdOrdMap::new();

    reference_measurements.insert_overwrite(SingleMeasurementInventory {
        path: Utf8PathBuf::from("/this/path"),
        result: ConfigReconcilerInventoryResult::Ok,
    });
    reference_measurements.insert_overwrite(SingleMeasurementInventory {
        path: Utf8PathBuf::from("/this/path2"),
        result: ConfigReconcilerInventoryResult::Ok,
    });

    // Synthesize a representative FMD payload: a single faulted resource
    // diagnosed by a single case. This keeps the per-table-population test
    // happy and gives downstream golden-output tests something to render.
    let case_id = omicron_uuid_kinds::FmdHostCaseUuid::new_v4();
    let resource_id = omicron_uuid_kinds::FmdResourceUuid::new_v4();
    let mut fmd_cases = iddqd::IdOrdMap::new();
    fmd_cases.insert_overwrite(sled_agent_types::inventory::FmdHostCase {
        uuid: case_id,
        code: "PCIEX-8000-DJ".to_string(),
        url: "http://illumos.org/msg/PCIEX-8000-DJ".to_string(),
        event: Some(serde_json::json!({"class": "fault.io.pci.bus"})),
    });
    let mut fmd_resources = iddqd::IdOrdMap::new();
    fmd_resources.insert_overwrite(sled_agent_types::inventory::FmdResource {
        uuid: resource_id,
        fmri: "dev:////pci@af,0/pci1022,1483@3,5".to_string(),
        case_id,
        faulty: true,
        unusable: false,
        invisible: false,
    });
    let fmd = Ok(FmdInventory { cases: fmd_cases, resources: fmd_resources });

    // Scrimlets have a switch zone and therefore report the status of applying
    // the wicket SSH auth setting to it. Include an error so we exercise that
    // too.
    let wicket_ssh_auth_status = match sled_role {
        SledRole::Gimlet => WicketSshAuthStatus::NoSwitchZone,
        SledRole::Scrimlet => WicketSshAuthStatus::SwitchZone {
            effective_auth_gen: WicketSshAuth::initial().generation,
            last_error: Some("example wicket SSH auth error".to_string()),
        },
    };

    Inventory {
        baseboard_id,
        reservoir_size: ByteCount::from(1024),
        sled_role,
        sled_agent_address: "[::1]:56792".parse().unwrap(),
        sled_id,
        rack_id: RACK_UUID,
        usable_hardware_threads: 10,
        usable_physical_ram: ByteCount::from(1024 * 1024),
        cpu_family: SledCpuFamily::AmdMilan,
        disks,
        zpools,
        datasets,
        ledgered_sled_config,
        reconciler_status,
        last_reconciliation,
        instance_manager_status: InstanceManagerStatus::available(3),
        file_source_resolver,
        smf_services_enabled_not_online,
        reference_measurements,
        fmd,
        wicket_ssh_auth_status,
    }
}
