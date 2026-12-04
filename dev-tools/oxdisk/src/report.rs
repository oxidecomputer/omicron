// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The report that `oxdisk` prints.
//!
//! With `--json`, a [`Report`] is printed as is. Its types are separate from
//! those of `sled-hardware`, so the JSON changes only when this file does.

use anyhow::bail;
use chrono::DateTime;
use chrono::Utc;
use serde::Serialize;
use sled_agent_types::disk::DiskIdentity;
use sled_agent_types::disk::DiskVariant;
use sled_agent_types::inventory::NvmeHealthError;
use sled_hardware::DiskBay;
use sled_hardware::DiskBayOccupant;
use sled_hardware::DiskFirmware;
use sled_hardware::DiskHealthReading;
use sled_hardware::DiskScan;
use sled_hardware::NvmeHealthLogPage;
use sled_hardware::UnparsedDisk;
use sled_hardware::UnusableReason;

/// Every disk bay of a sled, ordered by location.
#[derive(Clone, Debug, Serialize)]
pub struct Report {
    pub bays: Vec<Bay>,
}

/// One U.2 bay or M.2 socket.
#[derive(Clone, Debug, Serialize)]
pub struct Bay {
    /// The label printed on the chassis, such as "N5" or "M.2 East".
    pub location: String,
    pub kind: BayKind,
    #[serde(flatten)]
    pub occupant: Occupant,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BayKind {
    U2,
    M2,
}

/// What is in a bay. `state` names the variant, and each variant with
/// details has them under a key of the same name.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Occupant {
    /// Nothing was found in the bay. A drive whose PCIe link is down also
    /// looks like this.
    Empty,
    /// A usable NVMe disk.
    Disk { disk: Box<Disk> },
    /// A device that cannot be used as a disk.
    Unusable { unusable: Unusable },
    /// The bay could not be read.
    Unreadable { unreadable: Unreadable },
}

#[derive(Clone, Debug, Serialize)]
pub struct Disk {
    /// The PCI vendor id of the controller, in hex.
    pub vendor: String,
    pub model: String,
    pub serial: String,
    pub is_boot_disk: bool,
    /// The PCIe physical slot number of the bridge behind the bay.
    pub pcie_slot: i64,
    /// The disk's path, starting with `/devices`.
    pub devfs_path: String,
    /// The disk's path under `/dev/dsk`, if it has one.
    pub dev_path: Option<String>,
    pub firmware: Firmware,
    pub health: Health,
}

#[derive(Clone, Debug, Serialize)]
pub struct Firmware {
    /// The version in the active slot.
    pub active_version: Option<String>,
    pub active_slot: u8,
    /// The slot that becomes active at the next controller reset, if the
    /// controller reports one. It may be the active slot.
    pub next_active_slot: Option<u8>,
    pub slot1_read_only: bool,
    pub number_of_slots: u8,
    pub slots: Vec<FirmwareSlot>,
}

#[derive(Clone, Debug, Serialize)]
pub struct FirmwareSlot {
    /// The slot number, starting at 1.
    pub slot: u8,
    /// `None` if the slot holds no firmware.
    pub version: Option<String>,
}

/// The result of reading a disk's SMART / Health Information log page.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Health {
    Read { log_page: HealthLogPage },
    ReadFailed { message: String },
}

/// An NVMe SMART / Health Information log page. Values are in the units the
/// controller reports.
#[derive(Clone, Debug, Serialize)]
pub struct HealthLogPage {
    pub time_collected: DateTime<Utc>,
    pub critical_warnings: CriticalWarnings,
    /// `None` if the controller does not report these.
    pub endurance_group_warnings: Option<EnduranceGroupWarnings>,
    pub temperature_kelvin: Option<u16>,
    pub available_spare_percent: u8,
    pub available_spare_threshold_percent: u8,
    /// May exceed 100.
    pub life_used_percent: u8,
    pub data_read_bytes: u64,
    pub data_written_bytes: u64,
    pub host_read_commands: u64,
    pub host_write_commands: u64,
    pub controller_busy_minutes: u64,
    pub power_cycles: u64,
    pub power_on_hours: u64,
    pub unsafe_shutdowns: u64,
    pub media_errors: u64,
    pub error_log_entries: u64,
    pub warning_temperature_minutes: Option<u32>,
    pub critical_temperature_minutes: Option<u32>,
    /// Temperature sensors 1 through 8. `None` for a sensor the controller
    /// does not implement.
    pub temperature_sensors_kelvin: [Option<u16>; 8],
    pub thermal_management: Option<ThermalManagement>,
}

/// The Critical Warning field. Each is `true` if that warning is raised, and
/// `None` if the controller cannot report it.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct CriticalWarnings {
    pub available_spare_low: bool,
    pub temperature: bool,
    pub reliability_degraded: bool,
    pub read_only: bool,
    pub volatile_memory_backup_failed: Option<bool>,
    pub persistent_memory_region_read_only: Option<bool>,
    pub indeterminate_personality_state: Option<bool>,
}

impl CriticalWarnings {
    /// The names of the warnings that are raised.
    pub fn raised(&self) -> Vec<&'static str> {
        let CriticalWarnings {
            available_spare_low,
            temperature,
            reliability_degraded,
            read_only,
            volatile_memory_backup_failed,
            persistent_memory_region_read_only,
            indeterminate_personality_state,
        } = *self;
        [
            (available_spare_low, "available_spare_low"),
            (temperature, "temperature"),
            (reliability_degraded, "reliability_degraded"),
            (read_only, "read_only"),
            (
                volatile_memory_backup_failed == Some(true),
                "volatile_memory_backup_failed",
            ),
            (
                persistent_memory_region_read_only == Some(true),
                "persistent_memory_region_read_only",
            ),
            (
                indeterminate_personality_state == Some(true),
                "indeterminate_personality_state",
            ),
        ]
        .into_iter()
        .filter_map(|(raised, name)| raised.then_some(name))
        .collect()
    }
}

/// The Endurance Group Critical Warning Summary field. Each is `true` if
/// that warning is raised for one or more Endurance Groups.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct EnduranceGroupWarnings {
    pub available_spare_low: bool,
    pub reliability_degraded: bool,
    pub read_only: bool,
}

impl EnduranceGroupWarnings {
    /// The names of the warnings that are raised.
    pub fn raised(&self) -> Vec<&'static str> {
        let EnduranceGroupWarnings {
            available_spare_low,
            reliability_degraded,
            read_only,
        } = *self;
        [
            (available_spare_low, "available_spare_low"),
            (reliability_degraded, "reliability_degraded"),
            (read_only, "read_only"),
        ]
        .into_iter()
        .filter_map(|(raised, name)| raised.then_some(name))
        .collect()
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ThermalManagement {
    pub temp1_transitions: u32,
    pub temp2_transitions: u32,
    pub temp1_seconds: u32,
    pub temp2_seconds: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct Unusable {
    #[serde(flatten)]
    pub reason: UnusableKind,
    /// The device's path, starting with `/devices`, if the topology
    /// recorded one.
    pub devfs_path: Option<String>,
}

/// Why a device cannot be used as a disk. `reason` names the variant.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum UnusableKind {
    /// No driver is attached to the device.
    NoDriver,
    /// A driver other than `nvme` is attached to the device.
    NotNvme { driver: String },
    /// An NVMe controller with no namespace the driver can use.
    NoUsableNamespace,
    /// An NVMe controller with more than one namespace the driver can use.
    MultipleNamespaces { count: usize },
    /// The disk has the same identity as the disk in bay `kept_in`.
    DuplicateIdentity {
        vendor: String,
        model: String,
        serial: String,
        kept_in: String,
    },
}

#[derive(Clone, Debug, Serialize)]
pub struct Unreadable {
    /// The driver the topology found bound to the device, if any.
    pub driver: Option<String>,
    pub error: String,
}

impl Report {
    pub fn from_scan(scan: &DiskScan) -> Report {
        let bays =
            scan.bays.iter().map(|bay| Bay::from_scan(bay, scan)).collect();
        Report { bays }
    }

    /// Keeps only the bays at `locations`, which are matched without regard
    /// to case. Keeps every bay if `locations` is empty.
    pub fn retain_locations(
        &mut self,
        locations: &[String],
    ) -> anyhow::Result<()> {
        if locations.is_empty() {
            return Ok(());
        }
        let matches = |bay: &Bay, location: &String| {
            bay.location.eq_ignore_ascii_case(location)
        };
        for location in locations {
            if !self.bays.iter().any(|bay| matches(bay, location)) {
                let known: Vec<_> =
                    self.bays.iter().map(|bay| bay.location.as_str()).collect();
                bail!(
                    "no bay has location {location:?} (bays: {})",
                    known.join(", "),
                );
            }
        }
        self.bays.retain(|bay| {
            locations.iter().any(|location| matches(bay, location))
        });
        Ok(())
    }
}

impl Bay {
    fn from_scan(bay: &DiskBay, scan: &DiskScan) -> Bay {
        let DiskBay { location, kind, occupant } = bay;
        let occupant = match occupant {
            DiskBayOccupant::Empty => Occupant::Empty,
            DiskBayOccupant::Disk { identity } => {
                match scan.disks.get(identity) {
                    Some(disk) => {
                        let reading = scan.health.get(identity);
                        let disk = Box::new(Disk::new(disk, reading));
                        Occupant::Disk { disk }
                    }
                    // The scan reports every disk it finds in a bay, so
                    // this is a bug in the scan. Report it rather than
                    // hiding the other bays.
                    None => Occupant::Unreadable {
                        unreadable: Unreadable {
                            driver: None,
                            error: format!(
                                "the scan found a disk here, but did not \
                                 describe it: {identity:?}"
                            ),
                        },
                    },
                }
            }
            DiskBayOccupant::UnusableDevice { reason, devfs_path } => {
                // The topology records this path as the kernel sees it.
                // Userspace sees it under "/devices".
                let devfs_path =
                    devfs_path.as_ref().map(|path| format!("/devices{path}"));
                Occupant::Unusable {
                    unusable: Unusable {
                        reason: UnusableKind::from(reason),
                        devfs_path,
                    },
                }
            }
            DiskBayOccupant::Unreadable { driver, error } => {
                Occupant::Unreadable {
                    unreadable: Unreadable {
                        driver: driver.clone(),
                        error: error.clone(),
                    },
                }
            }
        };
        Bay {
            location: location.to_string(),
            kind: match kind {
                DiskVariant::U2 => BayKind::U2,
                DiskVariant::M2 => BayKind::M2,
            },
            occupant,
        }
    }
}

impl Disk {
    fn new(disk: &UnparsedDisk, reading: Option<&DiskHealthReading>) -> Disk {
        let DiskIdentity { vendor, model, serial } = disk.identity().clone();
        let health = match reading.map(|reading| &reading.health) {
            Some(Ok(page)) => Health::Read { log_page: page.into() },
            Some(Err(NvmeHealthError { kind: _, message })) => {
                Health::ReadFailed { message: message.clone() }
            }
            None => Health::ReadFailed {
                message: "the scan did not read this disk's health".to_string(),
            },
        };
        Disk {
            vendor,
            model,
            serial,
            is_boot_disk: disk.is_boot_disk(),
            pcie_slot: disk.pcie_slot(),
            devfs_path: disk.devfs_path().to_string(),
            dev_path: disk.paths().dev_path.as_ref().map(|p| p.to_string()),
            firmware: disk.firmware().into(),
            health,
        }
    }
}

impl From<&DiskFirmware> for Firmware {
    fn from(firmware: &DiskFirmware) -> Firmware {
        let slots = (1..)
            .zip(firmware.slots())
            .map(|(slot, version)| FirmwareSlot {
                slot,
                version: version.clone(),
            })
            .collect();
        Firmware {
            active_version: firmware.active_version().map(str::to_string),
            active_slot: firmware.active_slot(),
            next_active_slot: firmware.next_active_slot(),
            slot1_read_only: firmware.slot1_read_only(),
            number_of_slots: firmware.number_of_slots(),
            slots,
        }
    }
}

impl From<&NvmeHealthLogPage> for HealthLogPage {
    fn from(page: &NvmeHealthLogPage) -> HealthLogPage {
        let NvmeHealthLogPage {
            time_collected,
            critical_warnings,
            endurance_group_warnings,
            temperature_kelvin,
            available_spare_percent,
            available_spare_threshold_percent,
            life_used_percent,
            data_read_bytes,
            data_written_bytes,
            host_read_commands,
            host_write_commands,
            controller_busy_minutes,
            power_cycles,
            power_on_hours,
            unsafe_shutdowns,
            media_errors,
            error_log_entries,
            warning_temperature_minutes,
            critical_temperature_minutes,
            temperature_sensors_kelvin,
            thermal_management,
        } = *page;
        HealthLogPage {
            time_collected,
            critical_warnings: CriticalWarnings {
                available_spare_low: critical_warnings.available_spare_low,
                temperature: critical_warnings.temperature,
                reliability_degraded: critical_warnings.reliability_degraded,
                read_only: critical_warnings.read_only,
                volatile_memory_backup_failed: critical_warnings
                    .volatile_memory_backup_failed,
                persistent_memory_region_read_only: critical_warnings
                    .persistent_memory_region_read_only,
                indeterminate_personality_state: critical_warnings
                    .indeterminate_personality_state,
            },
            endurance_group_warnings: endurance_group_warnings.map(
                |warnings| EnduranceGroupWarnings {
                    available_spare_low: warnings.available_spare_low,
                    reliability_degraded: warnings.reliability_degraded,
                    read_only: warnings.read_only,
                },
            ),
            temperature_kelvin,
            available_spare_percent,
            available_spare_threshold_percent,
            life_used_percent,
            data_read_bytes,
            data_written_bytes,
            host_read_commands,
            host_write_commands,
            controller_busy_minutes,
            power_cycles,
            power_on_hours,
            unsafe_shutdowns,
            media_errors,
            error_log_entries,
            warning_temperature_minutes,
            critical_temperature_minutes,
            temperature_sensors_kelvin,
            thermal_management: thermal_management.map(|thermal| {
                ThermalManagement {
                    temp1_transitions: thermal.temp1_transitions,
                    temp2_transitions: thermal.temp2_transitions,
                    temp1_seconds: thermal.temp1_seconds,
                    temp2_seconds: thermal.temp2_seconds,
                }
            }),
        }
    }
}

impl From<&UnusableReason> for UnusableKind {
    fn from(reason: &UnusableReason) -> UnusableKind {
        match reason {
            UnusableReason::NoDriver => UnusableKind::NoDriver,
            UnusableReason::NotNvme { driver } => {
                UnusableKind::NotNvme { driver: driver.clone() }
            }
            UnusableReason::NoUsableNamespace => {
                UnusableKind::NoUsableNamespace
            }
            UnusableReason::MultipleNamespaces { count } => {
                UnusableKind::MultipleNamespaces { count: *count }
            }
            UnusableReason::DuplicateIdentity { identity, kept_in } => {
                let DiskIdentity { vendor, model, serial } = identity.clone();
                UnusableKind::DuplicateIdentity {
                    vendor,
                    model,
                    serial,
                    kept_in: kept_in.to_string(),
                }
            }
        }
    }
}

#[cfg(test)]
pub mod test_utils {
    use super::*;
    use camino::Utf8PathBuf;
    use chrono::TimeZone;
    use iddqd::IdOrdMap;
    use sled_agent_types::inventory::NvmeHealthErrorKind;
    use sled_hardware::DiskHealthMap;
    use sled_hardware::DiskLocation;
    use sled_hardware::NvmeCriticalWarnings;
    use sled_hardware::NvmeEnduranceGroupWarnings;
    use sled_hardware::NvmeThermalManagement;
    use std::collections::HashMap;

    fn identity(serial: &str) -> DiskIdentity {
        DiskIdentity {
            vendor: "fake-vendor".to_string(),
            model: "fake-model".to_string(),
            serial: serial.to_string(),
        }
    }

    fn time_collected() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2000, 1, 2, 3, 4, 5).unwrap()
    }

    /// A page with every warning raised and every optional field reported.
    fn unhealthy_page() -> NvmeHealthLogPage {
        NvmeHealthLogPage {
            time_collected: time_collected(),
            critical_warnings: NvmeCriticalWarnings {
                available_spare_low: true,
                temperature: true,
                reliability_degraded: true,
                read_only: true,
                volatile_memory_backup_failed: Some(true),
                persistent_memory_region_read_only: Some(true),
                indeterminate_personality_state: Some(true),
            },
            endurance_group_warnings: Some(NvmeEnduranceGroupWarnings {
                available_spare_low: true,
                reliability_degraded: true,
                read_only: true,
            }),
            temperature_kelvin: Some(373),
            available_spare_percent: 1,
            available_spare_threshold_percent: 10,
            life_used_percent: 101,
            data_read_bytes: 1111,
            data_written_bytes: 2222,
            host_read_commands: 3333,
            host_write_commands: 4444,
            controller_busy_minutes: 5555,
            power_cycles: 6666,
            power_on_hours: 7777,
            unsafe_shutdowns: 8888,
            media_errors: 9999,
            error_log_entries: u64::MAX,
            warning_temperature_minutes: Some(11),
            critical_temperature_minutes: Some(22),
            temperature_sensors_kelvin: [
                Some(371),
                Some(372),
                None,
                None,
                None,
                None,
                None,
                Some(378),
            ],
            thermal_management: Some(NvmeThermalManagement {
                temp1_transitions: 1,
                temp2_transitions: 2,
                temp1_seconds: 3,
                temp2_seconds: 4,
            }),
        }
    }

    /// A scan with one bay for each thing `oxdisk` can report.
    pub fn example_scan() -> DiskScan {
        let mut bays = IdOrdMap::new();
        let mut disks = HashMap::new();
        let mut health = DiskHealthMap::new();

        let mut add_bay =
            |location: &str, kind: DiskVariant, occupant: DiskBayOccupant| {
                bays.insert_unique(DiskBay {
                    location: DiskLocation::new(location),
                    kind,
                    occupant,
                })
                .unwrap();
            };
        let mut add_disk = |location: &str,
                            kind: DiskVariant,
                            serial: &str,
                            is_boot_disk: bool,
                            firmware: DiskFirmware,
                            disk_health: Option<
            Result<NvmeHealthLogPage, NvmeHealthError>,
        >| {
            let identity = identity(serial);
            let disk = UnparsedDisk::new(
                Utf8PathBuf::from(format!("/devices/fake/{serial}")),
                Some(Utf8PathBuf::from(format!("/dev/dsk/fake-{serial}"))),
                0,
                kind,
                identity.clone(),
                is_boot_disk,
                firmware,
                DiskLocation::new(location),
            );
            if let Some(disk_health) = disk_health {
                let reading = DiskHealthReading {
                    health: disk_health,
                    ..DiskHealthReading::new_fake(&disk, time_collected())
                };
                health.insert(identity.clone(), reading);
            }
            disks.insert(identity.clone(), disk);
            add_bay(location, kind, DiskBayOccupant::Disk { identity });
        };

        add_disk(
            "M.2 East",
            DiskVariant::M2,
            "fake-serial-boot",
            true,
            DiskFirmware::new(
                2,
                Some(1),
                true,
                2,
                vec![
                    Some("fake-fw-old".to_string()),
                    Some("fake-fw-new".to_string()),
                ],
            ),
            Some(Ok(NvmeHealthLogPage::new_fake(time_collected()))),
        );
        add_disk(
            "N0",
            DiskVariant::U2,
            "fake-serial-unhealthy",
            false,
            DiskFirmware::new(
                1,
                None,
                false,
                3,
                vec![Some("fake-fw".to_string()), None, None],
            ),
            Some(Ok(unhealthy_page())),
        );
        add_disk(
            "N1",
            DiskVariant::U2,
            "fake-serial-read-failed",
            false,
            DiskFirmware::new(1, None, true, 1, vec![None]),
            Some(Err(NvmeHealthError {
                kind: NvmeHealthErrorKind::LogPageReadFailed,
                message: "fake log page error".to_string(),
            })),
        );
        add_disk(
            "N2",
            DiskVariant::U2,
            "fake-serial-no-health",
            false,
            DiskFirmware::new(1, None, true, 1, vec![None]),
            None,
        );

        add_bay("M.2 West", DiskVariant::M2, DiskBayOccupant::Empty);
        add_bay("N3", DiskVariant::U2, DiskBayOccupant::Empty);
        let mut add_unusable = |location: &str, reason: UnusableReason| {
            add_bay(
                location,
                DiskVariant::U2,
                DiskBayOccupant::UnusableDevice {
                    reason,
                    devfs_path: Some(format!("/fake/unusable/{location}")),
                },
            );
        };
        add_unusable("N4", UnusableReason::NoDriver);
        add_unusable(
            "N5",
            UnusableReason::NotNvme { driver: "fake-driver".to_string() },
        );
        add_unusable("N6", UnusableReason::NoUsableNamespace);
        add_unusable("N7", UnusableReason::MultipleNamespaces { count: 2 });
        add_bay(
            "N8",
            DiskVariant::U2,
            DiskBayOccupant::UnusableDevice {
                reason: UnusableReason::DuplicateIdentity {
                    identity: identity("fake-serial-unhealthy"),
                    kept_in: DiskLocation::new("N0"),
                },
                devfs_path: None,
            },
        );
        add_bay(
            "N9",
            DiskVariant::U2,
            DiskBayOccupant::Unreadable {
                driver: Some("nvme".to_string()),
                error: "fake bay error".to_string(),
            },
        );

        DiskScan { bays, disks, health }
    }

    pub fn example_report() -> Report {
        Report::from_scan(&example_scan())
    }
}

#[cfg(test)]
mod tests {
    use super::test_utils::*;
    use super::*;

    #[test]
    fn report_json() {
        let json = serde_json::to_string_pretty(&example_report()).unwrap();
        expectorate::assert_contents(
            "tests/output/report.json",
            &format!("{json}\n"),
        );
    }

    #[test]
    fn retain_locations_keeps_matching_bays() {
        let all: Vec<_> =
            example_report().bays.into_iter().map(|bay| bay.location).collect();

        let mut report = example_report();
        report.retain_locations(&[]).unwrap();
        let kept: Vec<_> =
            report.bays.into_iter().map(|bay| bay.location).collect();
        assert_eq!(kept, all);

        let mut report = example_report();
        report
            .retain_locations(&["n9".to_string(), "m.2 east".to_string()])
            .unwrap();
        let kept: Vec<_> =
            report.bays.into_iter().map(|bay| bay.location).collect();
        assert_eq!(kept, ["M.2 East", "N9"]);
    }

    #[test]
    fn retain_locations_rejects_unknown_location() {
        let mut report = example_report();
        let err = report
            .retain_locations(&["N0".to_string(), "fake-bay".to_string()])
            .unwrap_err();
        assert!(
            err.to_string().starts_with("no bay has location \"fake-bay\""),
            "unexpected error: {err}",
        );
    }

    #[test]
    fn disk_missing_from_scan_is_reported_as_unreadable() {
        let mut scan = example_scan();
        scan.disks.clear();
        let report = Report::from_scan(&scan);
        let all: Vec<_> =
            example_report().bays.into_iter().map(|bay| bay.location).collect();
        let kept: Vec<_> =
            report.bays.iter().map(|bay| bay.location.clone()).collect();
        assert_eq!(kept, all);

        let Occupant::Unreadable { unreadable } = &report.bays[0].occupant
        else {
            panic!("unexpected occupant: {:?}", report.bays[0].occupant);
        };
        assert!(
            unreadable.error.starts_with("the scan found a disk here"),
            "unexpected error: {}",
            unreadable.error,
        );
    }
}
