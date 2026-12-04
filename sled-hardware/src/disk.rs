// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use camino::{Utf8Path, Utf8PathBuf};
use illumos_utils::fstyp::Fstyp;
use illumos_utils::zpool::Api;
use illumos_utils::zpool::Zpool;
use omicron_common::zpool_name::ZpoolName;
use omicron_uuid_kinds::ZpoolUuid;
use serde::{Deserialize, Serialize};
use sled_agent_types::disk::DiskIdentity;
use sled_agent_types::disk::DiskVariant;
use slog::Logger;
use slog::{info, warn};
use slog_error_chain::SlogInlineError;

cfg_if::cfg_if! {
    if #[cfg(target_os = "illumos")] {
        use crate::illumos::*;
    } else {
        use crate::non_illumos::*;
    }
}

#[derive(Debug, thiserror::Error, SlogInlineError)]
pub enum PooledDiskError {
    #[error("Cannot open {path}")]
    IoError {
        path: Utf8PathBuf,
        #[source]
        error: std::io::Error,
    },
    #[error("Failed to open partition at {path}")]
    Gpt {
        path: Utf8PathBuf,
        #[source]
        error: anyhow::Error,
    },
    #[error("Unexpected partition layout at {path}: {why}")]
    BadPartitionLayout { path: Utf8PathBuf, why: String },
    #[error("Requested partition {partition:?} not found on device {path}")]
    NotFound { path: Utf8PathBuf, partition: Partition },
    #[error("Zpool UUID required to format this disk")]
    MissingZpoolUuid,
    #[error(
        "Observed Zpool with unexpected UUID (saw: {observed}, expected: {expected})"
    )]
    UnexpectedUuid { expected: ZpoolUuid, observed: ZpoolUuid },
    #[error("Unexpected disk variant")]
    UnexpectedVariant,
    #[error("Zpool does not exist")]
    ZpoolDoesNotExist,
    #[error(transparent)]
    ZpoolCreate(#[from] illumos_utils::zpool::CreateError),
    #[error("Cannot import zpool")]
    ZpoolImport(#[source] illumos_utils::zpool::Error),
    #[error("Cannot format {path}: missing a '/dev' path")]
    CannotFormatMissingDevPath { path: Utf8PathBuf },
    #[error("Formatting M.2 devices is not yet implemented")]
    CannotFormatM2NotImplemented,
    #[error(transparent)]
    NvmeFormatAndResize(#[from] NvmeFormattingError),
    #[error("synthetic disks do not have a devfs path")]
    SyntheticDiskNoDevfsPath,
}

/// A partition (or 'slice') of a disk.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub enum Partition {
    /// The partition may be used to boot an OS image.
    BootImage,
    /// Reserved for future use.
    Reserved,
    /// The partition may be used as a dump device.
    DumpDevice,
    /// The partition may contain a ZFS pool.
    ZfsPool,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Ord, PartialOrd, Deserialize, Serialize,
)]
pub struct DiskPaths {
    // Full path to the disk under "/devices".
    // Should NOT end with a ":partition_letter".
    pub devfs_path: Utf8PathBuf,
    // Optional path to the disk under "/dev/dsk".
    pub dev_path: Option<Utf8PathBuf>,
}

impl DiskPaths {
    // Returns the "illumos letter-indexed path" for a device.
    pub fn partition_path(
        &self,
        index: usize,
        raw: bool,
    ) -> Option<Utf8PathBuf> {
        let index = u8::try_from(index).ok()?;

        let path = &self.devfs_path;
        let character = match index {
            0..=5 => (b'a' + index) as char,
            _ => return None,
        };
        Some(Utf8PathBuf::from(format!(
            "{path}:{character}{suffix}",
            suffix = if raw { ",raw" } else { "" }
        )))
    }

    /// Returns the path to the whole disk
    #[allow(dead_code)]
    pub(crate) fn whole_disk(&self, raw: bool) -> Utf8PathBuf {
        let path = &self.devfs_path;
        Utf8PathBuf::from(format!(
            "{path}:wd{raw}",
            raw = if raw { ",raw" } else { "" },
        ))
    }

    // Finds the first 'variant' partition, and returns the path to it.
    pub fn partition_device_path(
        &self,
        partitions: &[Partition],
        expected_partition: Partition,
        raw: bool,
    ) -> Result<Utf8PathBuf, PooledDiskError> {
        for (index, partition) in partitions.iter().enumerate() {
            if &expected_partition == partition {
                let path =
                    self.partition_path(index, raw).ok_or_else(|| {
                        PooledDiskError::NotFound {
                            path: self.devfs_path.clone(),
                            partition: expected_partition,
                        }
                    })?;
                return Ok(path);
            }
        }
        Err(PooledDiskError::NotFound {
            path: self.devfs_path.clone(),
            partition: expected_partition,
        })
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Ord, PartialOrd, Deserialize, Serialize,
)]
pub struct DiskFirmware {
    active_slot: u8,
    next_active_slot: Option<u8>,
    slot1_read_only: bool,
    number_of_slots: u8,
    // NB: This vec is 0 indexed while active_slot and next_active_slot are
    // referring to "slots" in terms of the NVMe spec which defines slots 1-7.
    // If the active_slot is 1, then it will be slot_firmware_versions[0] in the
    // vector.
    slot_firmware_versions: Vec<Option<String>>,
}

impl DiskFirmware {
    pub fn active_slot(&self) -> u8 {
        self.active_slot
    }

    pub fn next_active_slot(&self) -> Option<u8> {
        self.next_active_slot
    }

    pub fn slot1_read_only(&self) -> bool {
        self.slot1_read_only
    }

    pub fn number_of_slots(&self) -> u8 {
        self.number_of_slots
    }

    pub fn slots(&self) -> &[Option<String>] {
        self.slot_firmware_versions.as_slice()
    }

    /// The firmware version in the active slot. `None` if the controller
    /// reported no version for that slot.
    pub fn active_version(&self) -> Option<&str> {
        let index = usize::from(self.active_slot.checked_sub(1)?);
        self.slot_firmware_versions.get(index)?.as_deref()
    }
}

impl DiskFirmware {
    pub fn new(
        active_slot: u8,
        next_active_slot: Option<u8>,
        slot1_read_only: bool,
        number_of_slots: u8,
        slots: Vec<Option<String>>,
    ) -> Self {
        Self {
            active_slot,
            next_active_slot,
            slot1_read_only,
            number_of_slots,
            slot_firmware_versions: slots,
        }
    }
}

/// Where a disk sits in the chassis, as labelled by the platform's hardware
/// topology: "N5" for a U.2 bay, "M.2 East" for an M.2 socket.
///
/// This is the operator-facing position, matching what is printed on the
/// sled, and is the value to show someone who has to find the drive.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct DiskLocation(String);

impl DiskLocation {
    pub fn new(label: impl Into<String>) -> Self {
        Self(label.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for DiskLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A disk which has been observed by monitoring hardware.
///
/// No guarantees are made about the partitions which exist within this disk.
/// This exists as a distinct entity from `Disk` in `sled-storage` because it
/// may be desirable to monitor for hardware in one context, and conform disks
/// to partition layouts in a different context.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Ord, PartialOrd, Deserialize, Serialize,
)]
pub struct UnparsedDisk {
    paths: DiskPaths,
    pcie_slot: i64,
    variant: DiskVariant,
    identity: DiskIdentity,
    is_boot_disk: bool,
    firmware: DiskFirmware,
    location: DiskLocation,
}

impl UnparsedDisk {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        devfs_path: Utf8PathBuf,
        dev_path: Option<Utf8PathBuf>,
        pcie_slot: i64,
        variant: DiskVariant,
        identity: DiskIdentity,
        is_boot_disk: bool,
        firmware: DiskFirmware,
        location: DiskLocation,
    ) -> Self {
        Self {
            paths: DiskPaths { devfs_path, dev_path },
            pcie_slot,
            variant,
            identity,
            is_boot_disk,
            firmware,
            location,
        }
    }

    pub fn paths(&self) -> &DiskPaths {
        &self.paths
    }

    pub fn devfs_path(&self) -> &Utf8PathBuf {
        &self.paths.devfs_path
    }

    pub fn variant(&self) -> DiskVariant {
        self.variant
    }

    pub fn identity(&self) -> &DiskIdentity {
        &self.identity
    }

    pub fn is_boot_disk(&self) -> bool {
        self.is_boot_disk
    }

    /// The PCIe physical slot number of the bridge behind this disk's bay.
    ///
    /// This is the `binding/slot` property of the bay in the hardware
    /// topology, the same number the `pcieb` device reports as
    /// `physical-slot#`. It identifies the bay's position in the board's PCIe
    /// topology and is board-specific: the same U.2 bay has a different
    /// number on Gimlet and Cosmo. It is not the location label printed on
    /// the chassis.
    ///
    /// Although **thus far** it has been stable, this value may also change
    /// in subsequent host OS versions. It is kept as the key inventory uses
    /// for a disk and to join a disk to its firmware. For anything else,
    /// prefer [`Self::location`].
    pub fn pcie_slot(&self) -> i64 {
        self.pcie_slot
    }

    /// Where this disk sits in the chassis. The topology is where
    /// sled-hardware finds disks in the first place, so every disk has one.
    pub fn location(&self) -> &DiskLocation {
        &self.location
    }

    pub fn firmware(&self) -> &DiskFirmware {
        &self.firmware
    }

    #[cfg(feature = "testing")]
    pub fn firmware_mut(&mut self) -> &mut DiskFirmware {
        &mut self.firmware
    }
}

/// A physical disk that is partitioned to contain exactly one zpool
///
/// A PooledDisk relies on hardware specific information to be constructed
/// and is the highest level disk structure in the `sled-hardware` package.
/// The `sled-storage` package contains `Disk`s whose zpool and datasets can be
/// manipulated. This separation exists to remove the hardware dependent logic
/// from the ZFS related logic which can also operate on file backed zpools.
/// Doing things this way allows us to not put higher level concepts like
/// storage keys into this hardware related package.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PooledDisk {
    pub paths: DiskPaths,
    /// See [`UnparsedDisk::pcie_slot`].
    pub pcie_slot: i64,
    pub identity: DiskIdentity,
    pub is_boot_disk: bool,
    pub partitions: Vec<Partition>,
    // This embeds the assumtion that there is exactly one parsed zpool per
    // disk.
    pub zpool_name: ZpoolName,
    pub firmware: DiskFirmware,
    /// See [`UnparsedDisk::location`].
    pub location: DiskLocation,
}

impl PooledDisk {
    /// Create a new PooledDisk
    pub async fn new(
        log: &Logger,
        unparsed_disk: UnparsedDisk,
        zpool_id: Option<ZpoolUuid>,
    ) -> Result<Self, PooledDiskError> {
        let paths = &unparsed_disk.paths;
        let variant = unparsed_disk.variant;
        let identity = &unparsed_disk.identity;
        // Ensure the GPT has the right format. This does not necessarily
        // mean that the partitions are populated with the data we need.
        let partitions =
            ensure_partition_layout(&log, &paths, variant, identity, zpool_id)
                .await?;

        // Find the path to the zpool which exists on this disk.
        //
        // NOTE: At the moment, we're hard-coding the assumption that at least
        // one zpool should exist on every disk.
        let zpool_path = paths.partition_device_path(
            &partitions,
            Partition::ZfsPool,
            false,
        )?;

        let zpool_name =
            ensure_zpool_exists(log, variant, &zpool_path, zpool_id).await?;
        ensure_zpool_imported(log, &zpool_name).await?;
        ensure_zpool_failmode_is_continue(log, &zpool_name).await?;

        Ok(Self {
            paths: unparsed_disk.paths,
            pcie_slot: unparsed_disk.pcie_slot,
            identity: unparsed_disk.identity,
            is_boot_disk: unparsed_disk.is_boot_disk,
            partitions,
            zpool_name,
            firmware: unparsed_disk.firmware,
            location: unparsed_disk.location,
        })
    }
}

/// Checks if the zpool exists, but makes no modifications,
/// and does not attempt to import the zpool.
pub async fn check_if_zpool_exists(
    zpool_path: &Utf8Path,
) -> Result<ZpoolName, PooledDiskError> {
    let zpool_name = match Fstyp::get_zpool(&zpool_path).await {
        Ok(zpool_name) => zpool_name,
        Err(_) => return Err(PooledDiskError::ZpoolDoesNotExist),
    };
    Ok(zpool_name)
}

pub async fn ensure_zpool_exists(
    log: &Logger,
    variant: DiskVariant,
    zpool_path: &Utf8Path,
    zpool_id: Option<ZpoolUuid>,
) -> Result<ZpoolName, PooledDiskError> {
    let zpool_name = match Fstyp::get_zpool(&zpool_path).await {
        Ok(zpool_name) => {
            if let Some(expected) = zpool_id {
                info!(log, "Checking that UUID in storage matches request"; "expected" => ?expected);
                let observed = zpool_name.id();
                if expected != observed {
                    warn!(log, "Zpool UUID mismatch"; "expected" => ?expected, "observed" => ?observed);
                    return Err(PooledDiskError::UnexpectedUuid {
                        expected,
                        observed,
                    });
                }
            }
            zpool_name
        }
        Err(_) => {
            // What happened here?
            // - We saw that a GPT exists for this Disk (or we didn't, and
            // made our own).
            // - However, this particular partition does not appear to have
            // a zpool.
            //
            // This can happen in situations where "zpool create"
            // initialized a zpool, and "zpool destroy" removes the zpool
            // but still leaves the partition table untouched.
            //
            // To remedy: Let's enforce that the partition exists.
            info!(
                log,
                "GPT exists without Zpool: formatting zpool at {}", zpool_path,
            );
            let id = match zpool_id {
                Some(id) => {
                    info!(log, "Formatting zpool with requested ID"; "id" => ?id);
                    id
                }
                None => {
                    let id = ZpoolUuid::new_v4();
                    info!(log, "Formatting zpool with generated ID"; "id" => ?id);
                    id
                }
            };

            // If a zpool does not already exist, create one.
            let zpool_name = match variant {
                DiskVariant::M2 => ZpoolName::new_internal(id),
                DiskVariant::U2 => ZpoolName::new_external(id),
            };
            Zpool::real_api().create(&zpool_name, &zpool_path).await?;
            zpool_name
        }
    };
    Zpool::import(&zpool_name).await.map_err(|e| {
        warn!(log, "Failed to import zpool {zpool_name}"; &e);
        PooledDiskError::ZpoolImport(e)
    })?;

    Ok(zpool_name)
}

pub async fn ensure_zpool_imported(
    log: &Logger,
    zpool_name: &ZpoolName,
) -> Result<(), PooledDiskError> {
    Zpool::import(&zpool_name).await.map_err(|e| {
        warn!(log, "Failed to import zpool {zpool_name}"; &e);
        PooledDiskError::ZpoolImport(e)
    })?;
    Ok(())
}

pub async fn ensure_zpool_failmode_is_continue(
    log: &Logger,
    zpool_name: &ZpoolName,
) -> Result<(), PooledDiskError> {
    // Ensure failmode is set to `continue`. See
    // https://github.com/oxidecomputer/omicron/issues/2766 for details. The
    // short version is, each pool is only backed by one vdev. There is no
    // recovery if one starts breaking, so if connectivity to one dies it's
    // actively harmful to try to wait for it to come back; we'll be waiting
    // forever and get stuck. We'd rather get the errors so we can deal with
    // them ourselves.
    Zpool::set_failmode_continue(&zpool_name).await.map_err(|e| {
        warn!(
            log,
            "Failed to set failmode=continue on zpool {zpool_name}"; &e
        );
        PooledDiskError::ZpoolImport(e)
    })?;
    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_disk_paths() {
        const DEVFS_PATH: &'static str = "/devices/my/disk";
        let paths = DiskPaths {
            devfs_path: Utf8PathBuf::from(DEVFS_PATH),
            dev_path: None,
        };
        assert_eq!(
            paths.whole_disk(false),
            Utf8PathBuf::from(format!("{DEVFS_PATH}:wd"))
        );
        assert_eq!(
            paths.whole_disk(true),
            Utf8PathBuf::from(format!("{DEVFS_PATH}:wd,raw"))
        );
        assert_eq!(
            paths.partition_path(0, false),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:a")))
        );
        assert_eq!(
            paths.partition_path(1, false),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:b")))
        );
        assert_eq!(
            paths.partition_path(2, false),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:c")))
        );
        assert_eq!(
            paths.partition_path(3, false),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:d")))
        );
        assert_eq!(
            paths.partition_path(4, false),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:e")))
        );
        assert_eq!(
            paths.partition_path(5, false),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:f")))
        );
        assert_eq!(paths.partition_path(6, false), None);

        assert_eq!(
            paths.partition_path(0, true),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:a,raw")))
        );
        assert_eq!(
            paths.partition_path(1, true),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:b,raw")))
        );
        assert_eq!(
            paths.partition_path(2, true),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:c,raw")))
        );
        assert_eq!(
            paths.partition_path(3, true),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:d,raw")))
        );
        assert_eq!(
            paths.partition_path(4, true),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:e,raw")))
        );
        assert_eq!(
            paths.partition_path(5, true),
            Some(Utf8PathBuf::from(format!("{DEVFS_PATH}:f,raw")))
        );
        assert_eq!(paths.partition_path(6, true), None);
    }

    #[test]
    fn test_partition_device_paths() {
        const DEVFS_PATH: &'static str = "/devices/my/disk";
        let paths = DiskPaths {
            devfs_path: Utf8PathBuf::from(DEVFS_PATH),
            dev_path: None,
        };

        assert_eq!(
            paths
                .partition_device_path(
                    &[Partition::ZfsPool],
                    Partition::ZfsPool,
                    false,
                )
                .expect("Should have found partition"),
            paths.partition_path(0, false).unwrap(),
        );

        assert_eq!(
            paths
                .partition_device_path(
                    &[
                        Partition::BootImage,
                        Partition::Reserved,
                        Partition::ZfsPool,
                        Partition::DumpDevice,
                    ],
                    Partition::ZfsPool,
                    false,
                )
                .expect("Should have found partition"),
            paths.partition_path(2, false).unwrap(),
        );

        assert!(matches!(
            paths
                .partition_device_path(&[], Partition::ZfsPool, false)
                .expect_err("Should not have found partition"),
            PooledDiskError::NotFound { .. },
        ));
    }

    #[test]
    fn firmware_active_version_is_that_of_the_active_slot() {
        let firmware = |active_slot, versions: &[Option<&str>]| {
            let versions =
                versions.iter().map(|v| v.map(str::to_string)).collect();
            DiskFirmware::new(active_slot, None, true, 3, versions)
        };
        let versions = [Some("FW1"), None, Some("FW3")];
        assert_eq!(firmware(1, &versions).active_version(), Some("FW1"));
        assert_eq!(firmware(3, &versions).active_version(), Some("FW3"));
        // The active slot has no version.
        assert_eq!(firmware(2, &versions).active_version(), None);
        // Slots are numbered from 1, and there are only three.
        assert_eq!(firmware(0, &versions).active_version(), None);
        assert_eq!(firmware(4, &versions).active_version(), None);
    }
}
