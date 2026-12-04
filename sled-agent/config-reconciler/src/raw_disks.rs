// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Provides thin wrappers around a watch channel managing the set of
//! [`RawDisk`]s sled-agent is aware of.

use chrono::Utc;
use iddqd::IdOrdMap;
use sled_agent_types::inventory::InventoryDisk;
use sled_agent_types::inventory::NvmeHealth;
use sled_agent_types::inventory::NvmeHealthError;
use sled_agent_types::inventory::NvmeHealthErrorKind;
use sled_hardware::DiskHealthMap;
use sled_storage::disk::RawDisk;
use slog::Logger;
use slog::info;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use tokio::sync::watch;

pub(crate) fn new() -> (RawDisksSender, RawDisksReceiver) {
    let (tx, rx) = watch::channel(Arc::default());
    (RawDisksSender(tx), RawDisksReceiver(rx))
}

#[derive(Debug, Clone)]
pub(crate) struct RawDisksReceiver(
    pub(crate) watch::Receiver<Arc<IdOrdMap<RawDisk>>>,
);

impl Deref for RawDisksReceiver {
    type Target = watch::Receiver<Arc<IdOrdMap<RawDisk>>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for RawDisksReceiver {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Debug, Clone)]
pub struct RawDisksSender(watch::Sender<Arc<IdOrdMap<RawDisk>>>);

impl RawDisksSender {
    /// Set the complete set of raw disks visible to sled-agent.
    pub fn set_raw_disks<I>(&self, raw_disks: I, log: &Logger)
    where
        I: Iterator<Item = RawDisk>,
    {
        let mut new_disks = raw_disks.collect::<IdOrdMap<RawDisk>>();
        self.0.send_if_modified(|disks| {
            // We can't just set `*disks = new_disks` here because we may have
            // disks that shouldn't be removed even if they're not present in
            // `new_disks`; check for that first.
            for old_disk in disks.iter() {
                if !new_disks.contains_key(old_disk.identity()) {
                    if can_remove_disk(old_disk, log) {
                        info!(
                            log, "Removing disk";
                            "identity" => ?old_disk.identity(),
                        );
                    } else {
                        new_disks.insert_overwrite(old_disk.clone());
                    }
                }
            }

            if **disks == new_disks {
                false
            } else {
                *disks = Arc::new(new_disks);
                true
            }
        });
    }

    /// Add or update the properties of a raw disk visible to sled-agent.
    pub fn add_or_update_raw_disk(&self, disk: RawDisk, log: &Logger) -> bool {
        self.0.send_if_modified(|disks| {
            match disks.get(disk.identity()) {
                Some(existing) if *existing == disk => {
                    return false;
                }
                Some(existing) => {
                    info!(
                        log, "Updating raw disk";
                        "old" => ?existing,
                        "new" => ?disk,
                    );
                }
                None => {
                    info!(
                        log, "Adding new raw disk";
                        "disk" => ?disk,
                    );
                }
            }

            Arc::make_mut(disks).insert_overwrite(disk);
            true
        })
    }

    /// Describes each raw disk, with its health from `disk_health`.
    pub(crate) fn to_inventory(
        &self,
        disk_health: &watch::Receiver<Arc<DiskHealthMap>>,
    ) -> Vec<InventoryDisk> {
        // Health is published before the disks it describes, so reading
        // the disks first means a disk is only missing from `disk_health`
        // if the latest hardware poll did not read it.
        let disks = Arc::clone(&*self.0.borrow());
        let disk_health = Arc::clone(&*disk_health.borrow());
        let now = Utc::now();
        disks
            .iter()
            .map(|disk| {
                let firmware = disk.firmware();
                let nvme_health = match disk {
                    RawDisk::Synthetic(_) => Ok(NvmeHealth::new_fake(now)),
                    RawDisk::Real(_) => {
                        match disk_health
                            .get(disk.identity())
                            .map(|reading| &reading.health)
                        {
                            Some(Ok(page)) => Ok(page.inventory_health()),
                            Some(Err(error)) => Err(error.clone()),
                            None => Err(NvmeHealthError {
                                kind: NvmeHealthErrorKind::NotPolled,
                                message: "the latest hardware poll did not \
                                      read this disk"
                                    .to_string(),
                            }),
                        }
                    }
                };
                InventoryDisk {
                    identity: disk.identity().clone(),
                    variant: disk.variant(),
                    pcie_slot: disk.pcie_slot(),
                    location: Some(disk.location().to_string()),
                    active_firmware_slot: firmware.active_slot(),
                    next_active_firmware_slot: firmware.next_active_slot(),
                    number_of_firmware_slots: firmware.number_of_slots(),
                    slot1_is_read_only: firmware.slot1_read_only(),
                    slot_firmware_versions: firmware.slots().to_vec(),
                    nvme_health,
                }
            })
            .collect()
    }
}

// Synthetic disks added by sled-agent on startup in test/dev environments are
// never added again; refuse to remove them.
fn can_remove_disk(disk: &RawDisk, log: &Logger) -> bool {
    if disk.is_synthetic() {
        // Synthetic disks are only added once; don't remove them.
        info!(
            log, "Not removing synthetic disk";
            "identity" => ?disk.identity(),
        );
        false
    } else {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use camino::Utf8PathBuf;
    use omicron_test_utils::dev;
    use proptest::collection::btree_map;
    use proptest::prelude::*;
    use proptest::sample::Index;
    use proptest::sample::size_range;
    use sled_agent_types::disk::DiskIdentity;
    use sled_agent_types::disk::DiskVariant;
    use sled_hardware::DiskFirmware;
    use sled_hardware::DiskHealthReading;
    use sled_hardware::DiskLocation;
    use sled_hardware::NvmeHealthLogPage;
    use sled_hardware::UnparsedDisk;
    use sled_storage::disk::RawSyntheticDisk;
    use std::collections::BTreeMap;
    use test_strategy::Arbitrary;
    use test_strategy::proptest;

    #[derive(Debug, Arbitrary)]
    enum ArbitraryDiskKind {
        Real,
        Synthetic,
    }

    #[derive(Debug, Arbitrary)]
    struct ArbitraryRawDisks {
        #[strategy(
            btree_map(any::<String>(), any::<ArbitraryDiskKind>(), 5..50)
        )]
        by_serial: BTreeMap<String, ArbitraryDiskKind>,
    }

    impl ArbitraryRawDisks {
        fn into_all_disks(self) -> Vec<RawDisk> {
            self.by_serial
                .into_iter()
                .map(|(serial, kind)| {
                    let identity = DiskIdentity {
                        vendor: "proptest-vendor".to_string(),
                        model: "proptest-model".to_string(),
                        serial,
                    };

                    // None of these properties matter for the purposes of
                    // `RawDisksSender`.
                    let path =
                        Utf8PathBuf::from("/tmp/raw-disks-proptest/bogus");
                    let slot = 0;
                    let is_boot_disk = false;
                    let variant = DiskVariant::U2;
                    let firmware =
                        DiskFirmware::new(0, None, false, 255, Vec::new());
                    let location = DiskLocation::new("N0");

                    match kind {
                        ArbitraryDiskKind::Real => {
                            RawDisk::Real(UnparsedDisk::new(
                                path.clone(),
                                Some(path),
                                slot,
                                variant,
                                identity,
                                is_boot_disk,
                                firmware,
                                location,
                            ))
                        }
                        ArbitraryDiskKind::Synthetic => {
                            RawDisk::Synthetic(RawSyntheticDisk {
                                path,
                                identity,
                                variant,
                                pcie_slot: slot,
                                firmware,
                                location,
                            })
                        }
                    }
                })
                .collect()
        }
    }

    #[derive(Debug)]
    struct DiskState {
        present: bool,
        firmware_active_slot: u8,
    }

    #[derive(Debug, Arbitrary)]
    enum Operation {
        // Call `RawDisksSender::add_or_update_raw_disk` with the disk at
        // the given index
        Add(Index),
        // Change the active firmware slot of the disk at the given index, then
        // pass it to `RawDisksSender::add_or_update_raw_disk`
        Update(Index),
        // Call `RawDisksSender::set_raw_disks` using the set of disks in the
        // range `[start, start + num)`
        Set { start: Index, num: usize },
    }

    fn increment_active_slot(firmware: &mut DiskFirmware) {
        let new = DiskFirmware::new(
            firmware.active_slot().wrapping_add(1),
            firmware.next_active_slot(),
            firmware.slot1_read_only(),
            firmware.number_of_slots(),
            firmware.slots().to_vec(),
        );
        *firmware = new;
    }

    impl Operation {
        // Apply the operation to both the in-memory `states` and the "real"
        // `disks`, and forward the operation into `tx`. Returns `true` if we
        // expect the operation to have produced a `changed()` notification to
        // the receivers of `tx`.
        fn apply(
            &self,
            states: &mut [DiskState],
            disks: &mut [RawDisk],
            tx: &RawDisksSender,
            log: &Logger,
        ) -> bool {
            assert_eq!(states.len(), disks.len());
            match self {
                Operation::Add(index) => {
                    let index = index.index(states.len());
                    eprintln!("adding disk {index}");
                    let was_present = states[index].present;
                    tx.add_or_update_raw_disk(disks[index].clone(), log);
                    states[index].present = true;
                    !was_present
                }
                Operation::Update(index) => {
                    let index = index.index(states.len());
                    eprintln!("updating disk {index}");
                    let new_firmware_active_slot =
                        states[index].firmware_active_slot.wrapping_add(1);
                    states[index].firmware_active_slot =
                        new_firmware_active_slot;
                    increment_active_slot(disks[index].firmware_mut());
                    tx.add_or_update_raw_disk(disks[index].clone(), log);
                    states[index].present = true;
                    true
                }
                Operation::Set { start, num } => {
                    let start = start.index(states.len());
                    let end =
                        usize::min(start.saturating_add(*num), states.len());
                    eprintln!("setting contents to disks {start}..{end}");
                    let mut any_changed = false;

                    // Mark any disks outside our range as being removed (unless
                    // they're synthetic!).
                    for before in 0..start {
                        if !disks[before].is_synthetic() {
                            any_changed = any_changed || states[before].present;
                            states[before].present = false;
                        }
                    }
                    for after in end..states.len() {
                        if !disks[after].is_synthetic() {
                            any_changed = any_changed || states[after].present;
                            states[after].present = false;
                        }
                    }

                    // Mark disks inside our range as being present.
                    for included in start..end {
                        any_changed = any_changed || !states[included].present;
                        states[included].present = true;
                    }

                    tx.set_raw_disks(disks[start..end].iter().cloned(), log);
                    any_changed
                }
            }
        }
    }

    #[proptest]
    fn proptest_raw_disk_changes(
        disks: ArbitraryRawDisks,
        #[any(size_range(10..50).lift())] ops: Vec<Operation>,
    ) {
        let logctx = dev::test_setup_log("proptest_raw_disk_changes");

        let mut all_disks = disks.into_all_disks();
        let mut states = all_disks
            .iter()
            .map(|d| DiskState {
                present: false,
                firmware_active_slot: d.firmware().active_slot(),
            })
            .collect::<Vec<_>>();

        let (tx, mut rx) = super::new();
        rx.mark_unchanged();

        for op in ops {
            let expect_changes =
                op.apply(&mut states, &mut all_disks, &tx, &logctx.log);

            // Confirm that RawDisksSender notified receivers if any changes
            // were made.
            assert_eq!(rx.has_changed().expect("channel open"), expect_changes);

            // After this operation, check that the disk is either present or
            // not (the thing changed by our add or set operations) and has
            // the expected firmware slot (the thing changed by our update
            // operation).
            let current = rx.borrow_and_update();
            for i in 0..states.len() {
                let disk = &all_disks[i];
                if states[i].present {
                    let contained = current
                        .get(disk.identity())
                        .expect("disk should be present");
                    assert_eq!(
                        disk.firmware().active_slot(),
                        contained.firmware().active_slot()
                    );
                } else {
                    assert!(!current.contains_key(disk.identity()));
                }
            }
        }

        logctx.cleanup_successful();
    }

    fn raw_disk(serial: &str, kind: ArbitraryDiskKind) -> RawDisk {
        ArbitraryRawDisks {
            by_serial: BTreeMap::from([(serial.to_string(), kind)]),
        }
        .into_all_disks()
        .pop()
        .unwrap()
    }

    #[test]
    fn inventory_reports_disk_health() {
        let logctx = dev::test_setup_log("inventory_reports_disk_health");

        let polled = raw_disk("polled", ArbitraryDiskKind::Real);
        let unreadable = raw_disk("unreadable", ArbitraryDiskKind::Real);
        let not_polled = raw_disk("not-polled", ArbitraryDiskKind::Real);
        let synthetic = raw_disk("synthetic", ArbitraryDiskKind::Synthetic);

        let (tx, _rx) = super::new();
        tx.set_raw_disks(
            [&polled, &unreadable, &not_polled, &synthetic]
                .into_iter()
                .cloned(),
            &logctx.log,
        );

        // A reading that could not be mistaken for a fake one.
        let mut polled_page = NvmeHealthLogPage::new_fake(Utc::now());
        polled_page.critical_warnings.read_only = true;
        let read_error = NvmeHealthError {
            kind: NvmeHealthErrorKind::LogPageReadFailed,
            message: "controller is on fire".to_string(),
        };
        // Inventory reports only the health of a reading.
        let reading = |health| DiskHealthReading {
            location: DiskLocation::new("N0"),
            firmware_revision: None,
            capacity_bytes: None,
            warning_temperature_kelvin: None,
            critical_temperature_kelvin: None,
            health,
        };
        let (_health_tx, health_rx) =
            watch::channel(Arc::new(DiskHealthMap::from([
                (polled.identity().clone(), reading(Ok(polled_page.clone()))),
                (
                    unreadable.identity().clone(),
                    reading(Err(read_error.clone())),
                ),
            ])));

        let inventory = tx.to_inventory(&health_rx);
        let health_of = |disk: &RawDisk| {
            inventory
                .iter()
                .find(|inv| &inv.identity == disk.identity())
                .expect("disk should be in inventory")
                .nvme_health
                .clone()
        };

        assert_eq!(
            health_of(&polled),
            Ok(NvmeHealth {
                time_collected: polled_page.time_collected,
                reliability_degraded: false,
                read_only: true,
            })
        );
        assert_eq!(health_of(&unreadable), Err(read_error));
        // A real disk the poll did not read is an error, not healthy.
        assert_eq!(
            health_of(&not_polled).unwrap_err().kind,
            NvmeHealthErrorKind::NotPolled
        );
        // A synthetic disk is healthy without the poll reading it.
        let synthetic_health = health_of(&synthetic).unwrap();
        assert_eq!(
            synthetic_health,
            NvmeHealth::new_fake(synthetic_health.time_collected),
        );

        logctx.cleanup_successful();
    }
}
