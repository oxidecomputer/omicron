// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_types::component::SpType;
use gateway_types::ignition::SpIgnition;
use gateway_types::ignition::SpIgnitionInfo;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use nexus_types::internal_api::background::SledExpungeMgsFailure;
use nexus_types::internal_api::background::SledExpungeRackAbsence;
use nexus_types::inventory::Collection;
use nexus_types::inventory::PowerState;
use nexus_types::sled_expunge::RackScanCubbyUnidentifiedReason;
use nexus_types::sled_expunge::SledCubbyBaseboard;
use nexus_types::sled_expunge::SledExpungeMgsReadFailure;
use nexus_types::sled_expunge::SledExpungeRequestCreateError;
use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
use nexus_types::sled_expunge::UnidentifiedCubby;
use omicron_common::api::external::Error;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use sled_hardware_types::BaseboardId;
use std::collections::BTreeSet;
use std::net::SocketAddrV6;

/// The set of cubbies which must be accounted for in order to ascertain that
/// a sled is not running in the rack.
///
/// For each cubby number in `slots_to_read`, a scan will read the sled's
/// baseboard if possible, or count that cubby as unidentified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SledExpungeCubbiesToScan {
    /// The cubbies to read.
    slots_to_read: BTreeSet<u16>,
    /// Sled cubbies where Ignition reports a target that isn't a sled we
    /// recognize. This indicates one of:
    ///
    /// * A newer model of sled than this code is aware of.
    /// * Some kind of hardware or wiring issue.
    ///
    /// This code does not attempt to read such targets and instead counts them
    /// as unidentified (the sled can't be shown as absent while any of them is
    /// present).
    ///
    /// These cubbies are always disjoint from [`Self::slots_to_read`].
    not_sleds: IdOrdMap<SledCubbyIdentityEntry>,
}

impl SledExpungeCubbiesToScan {
    pub fn new(ignition: &IdOrdMap<SpIgnitionInfo>) -> Self {
        let mut slots_to_read = BTreeSet::new();
        let mut not_sleds = IdOrdMap::new();
        for info in ignition {
            let slot = match info.id.typ {
                SpType::Sled => info.id.slot,
                SpType::Switch | SpType::Power => continue,
            };
            match &info.details {
                SpIgnition::Absent => {}
                SpIgnition::Present { id, power, .. } if id.is_sled() => {
                    if *power {
                        slots_to_read.insert(slot);
                    }
                }
                SpIgnition::Present { id, .. } => {
                    let reason =
                        RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                            system_type: *id,
                        };
                    not_sleds
                        .insert_unique(SledCubbyIdentityEntry {
                            slot,
                            identity: SledCubbyIdentity::Unidentified(reason),
                        })
                        .expect("the ignition map is keyed by SP identifier");
                }
            }
        }
        Self { slots_to_read, not_sleds }
    }

    pub fn slots_to_read(&self) -> &BTreeSet<u16> {
        &self.slots_to_read
    }

    pub fn into_not_sleds(self) -> IdOrdMap<SledCubbyIdentityEntry> {
        self.not_sleds
    }
}

/// The result of one scan of a rack's sled cubbies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RackCubbyScan {
    /// We successfully obtained the list of Ignition targets from MGS.
    Completed {
        mgs: SocketAddrV6,
        /// Information about MGS instances that failed to return the Ignition
        /// list before the MGS at `mgs` successfully returned it.
        ///
        /// These failures are scoped to the whole rack.
        prior_failures: IdOrdMap<SledExpungeMgsFailure>,
        identities: IdOrdMap<SledCubbyIdentityEntry>,
    },
    /// We failed to obtain the list of Ignition targets from MGS.
    IgnitionUnavailable { failed_attempts: IdOrdMap<SledExpungeMgsFailure> },
}

/// A slot number plus a [`SledCubbyIdentity`].
///
/// Part of [`RackCubbyScan::Completed`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SledCubbyIdentityEntry {
    pub slot: u16,
    pub identity: SledCubbyIdentity,
}

impl IdOrdItem for SledCubbyIdentityEntry {
    type Key<'a> = u16;

    fn key(&self) -> Self::Key<'_> {
        self.slot
    }

    id_upcast!();
}

/// The result of scanning a sled cubby.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledCubbyIdentity {
    Known {
        baseboard_id: BaseboardId,
        power: SledPowerReading,
        /// Information about MGS instances that we failed to read the SP via
        /// before the MGS at `power.mgs` was successful.
        ///
        /// These failures are scoped to this sled.
        prior_failures: IdOrdMap<SledExpungeMgsReadFailure>,
    },
    Unidentified(RackScanCubbyUnidentifiedReason),
}

/// The power state from an SP read by this MGS.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SledPowerReading {
    pub mgs: SocketAddrV6,
    pub power_state: PowerState,
}

/// Where a sled is in the rack, according to one scan of the rack's sled
/// cubbies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeScanPresence {
    /// Our target baseboard was found in this cubby.
    InCubby {
        slot: u16,
        power: SledPowerReading,
        scan_read_failures: IdOrdMap<SledExpungeMgsReadFailure>,
    },
    /// Every cubby that Ignition shows as powered on was identified, and none
    /// of them holds our baseboard.
    Absent { absence: SledExpungeRackAbsence },
    /// We can't tell whether the sled is present or absent, because some
    /// cubbies couldn't be identified and our sled could be in one of them.
    Unknown { cubbies: SledExpungeUnidentifiedCubbies },
}

impl SledExpungeScanPresence {
    /// Decides where the sled with baseboard `target` is.
    ///
    /// The conditions are:
    ///
    /// * If a cubby contains our baseboard, the sled is in that cubby. (This is
    ///   true even if other cubbies are unidentified, because a baseboard can
    ///   only be in one cubby.)
    /// * Otherwise, if any cubby is unidentified, the sled could be in it, so
    ///   the result is `Unknown`.
    /// * The sled is `Absent` only if every sled cubby that Ignition shows as
    ///   powered on contains some other baseboard.
    pub fn for_scan(
        target: &BaseboardId,
        mgs: SocketAddrV6,
        prior_failures: &IdOrdMap<SledExpungeMgsFailure>,
        identities: &IdOrdMap<SledCubbyIdentityEntry>,
    ) -> Self {
        let mut other_baseboards = IdOrdMap::new();
        let mut unidentified = IdOrdMap::new();
        for entry in identities {
            match &entry.identity {
                SledCubbyIdentity::Known {
                    baseboard_id,
                    power,
                    prior_failures: read_failures,
                } if baseboard_id == target => {
                    return Self::InCubby {
                        slot: entry.slot,
                        power: *power,
                        scan_read_failures: read_failures.clone(),
                    };
                }
                SledCubbyIdentity::Known {
                    baseboard_id,
                    power: _,
                    prior_failures: read_failures,
                } => {
                    other_baseboards
                        .insert_unique(SledCubbyBaseboard {
                            slot: entry.slot,
                            baseboard_id: baseboard_id.clone(),
                            prior_failures: read_failures.clone(),
                        })
                        .expect("identities holds one entry per slot");
                }
                SledCubbyIdentity::Unidentified(reason) => {
                    unidentified
                        .insert_unique(UnidentifiedCubby {
                            slot: entry.slot,
                            reason: reason.clone(),
                        })
                        .expect("identities holds one entry per slot");
                }
            }
        }
        if unidentified.is_empty() {
            Self::Absent {
                absence: SledExpungeRackAbsence {
                    mgs,
                    prior_failures: prior_failures.clone(),
                    other_baseboards,
                },
            }
        } else {
            Self::Unknown {
                cubbies: SledExpungeUnidentifiedCubbies::new(unidentified)
                    .expect("checked non-empty above"),
            }
        }
    }
}

/// What the latest inventory collection says about where a sled is, as
/// determined at sled expunge request creation time.
///
/// We consult [`Collection::sps`] to locate the baseboard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SledExpungeInventoryPresence {
    /// The inventory collection reports that the baseboard is in this cubby.
    InCubby { sp_slot: u16 },
    /// The inventory collection reports that the baseboard is in a different
    /// rack.
    ///
    /// This can happen because:
    ///
    /// * The sled was moved to a different rack.
    /// * MGS somehow reported the wrong rack ID.
    ///
    /// We treat this similar to [`Self::NotInInventory`]. In particular, we do
    /// not have to worry about powering off the sled after TQ removal because
    /// it's already in a different rack and can't unlock TQ anyway. (That's
    /// unless it's brought back into this rack before TQ removal somehow, which
    /// we handle in the bg task by doing a rack-wide scan.)
    InOtherRack { sp_rack_id: RackUuid, sp_slot: u16 },
    /// The inventory collection does not report information about the sled's
    /// SP.
    ///
    /// This includes the case where we have Sled Agent information for the
    /// sled, but not SP information.
    NotInInventory,
}

impl SledExpungeInventoryPresence {
    /// Reads the sled from the latest collection using the baseboard ID.
    /// (`sled_id` is only used for error reporting.)
    ///
    /// Returns an error if:
    ///
    /// * The collection has the sled's baseboard on a switch or PSC SP.
    ///   That can't happen, so the collection is corrupt, and this is a 500.
    pub fn for_collection(
        collection: &Collection,
        rack_id: RackUuid,
        sled_id: SledUuid,
        baseboard_id: &BaseboardId,
    ) -> Result<Self, SledExpungeRequestCreateError> {
        let not_in_sled_cubby = |kind: &str, slot: u16| {
            SledExpungeRequestCreateError::Other(Error::internal_error(
                format!(
                    "sled expunge inventory presence for sled {sled_id}: \
                     inventory collection {} has the sled's baseboard \
                     {baseboard_id} on a {kind} SP in slot {slot}, but a \
                     sled's baseboard can only be on a sled SP",
                    collection.id,
                ),
            ))
        };
        match collection.sps.get(baseboard_id) {
            Some(sp) => match sp.sp_type {
                SpType::Sled if sp.rack_id == rack_id => {
                    Ok(Self::InCubby { sp_slot: sp.sp_slot })
                }
                SpType::Sled => Ok(Self::InOtherRack {
                    sp_rack_id: sp.rack_id,
                    sp_slot: sp.sp_slot,
                }),
                SpType::Switch => Err(not_in_sled_cubby("switch", sp.sp_slot)),
                SpType::Power => {
                    Err(not_in_sled_cubby("power shelf", sp.sp_slot))
                }
            },
            None => Ok(Self::NotInInventory),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use gateway_types::component::SpIdentifier;
    use gateway_types::ignition::SpIgnitionSystemType;
    use iddqd::id_ord_map;
    use nexus_inventory::CollectionBuilder;
    use nexus_types::inventory::ServiceProcessor;
    use nexus_types::sled_expunge::CubbyUnidentifiedReason;
    use std::net::Ipv6Addr;
    use std::sync::Arc;

    const EXAMPLE_MGS: SocketAddrV6 = SocketAddrV6::new(
        Ipv6Addr::new(0xfd00, 0x1122, 0x3344, 0x101, 0, 0, 0, 2),
        12225,
        0,
        0,
    );

    // --- Cubbies to scan ---

    fn ignition_present(id: SpIgnitionSystemType, power: bool) -> SpIgnition {
        SpIgnition::Present {
            id,
            power,
            ctrl_detect_0: true,
            ctrl_detect_1: true,
            flt_a3: false,
            flt_a2: false,
            flt_rot: false,
            flt_sp: false,
        }
    }

    #[test]
    fn test_sled_expunge_cubbies_to_scan_new() {
        let ignition_sled = |slot, details| SpIgnitionInfo {
            id: SpIdentifier { typ: SpType::Sled, slot },
            details,
        };
        let list = id_ord_map! {
            ignition_sled(0, SpIgnition::Absent),
            ignition_sled(1, ignition_present(SpIgnitionSystemType::Gimlet, false)),
            ignition_sled(2, ignition_present(SpIgnitionSystemType::Gimlet, true)),
            ignition_sled(3, ignition_present(SpIgnitionSystemType::Cosmo, true)),
            ignition_sled(4, ignition_present(SpIgnitionSystemType::Unknown { id: 9 }, true)),
            ignition_sled(5, ignition_present(SpIgnitionSystemType::Sidecar, true)),
            ignition_sled(6, ignition_present(SpIgnitionSystemType::Psc, false)),
            ignition_sled(7, SpIgnition::Absent),
            // Ensure that switch and PSC entries are skipped even if the slot
            // number is the same.
            SpIgnitionInfo {
                id: SpIdentifier { typ: SpType::Switch, slot: 2 },
                details: ignition_present(SpIgnitionSystemType::Sidecar, true),
            },
            SpIgnitionInfo {
                id: SpIdentifier { typ: SpType::Power, slot: 3 },
                details: ignition_present(SpIgnitionSystemType::Psc, true),
            },
        };
        assert_eq!(
            SledExpungeCubbiesToScan::new(&list),
            SledExpungeCubbiesToScan {
                slots_to_read: BTreeSet::from([2, 3]),
                not_sleds: id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 4,
                        identity: SledCubbyIdentity::Unidentified(
                            RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                                system_type: SpIgnitionSystemType::Unknown {
                                    id: 9,
                                },
                            },
                        ),
                    },
                    SledCubbyIdentityEntry {
                        slot: 5,
                        identity: SledCubbyIdentity::Unidentified(
                            RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                                system_type: SpIgnitionSystemType::Sidecar,
                            },
                        ),
                    },
                    SledCubbyIdentityEntry {
                        slot: 6,
                        identity: SledCubbyIdentity::Unidentified(
                            RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                                system_type: SpIgnitionSystemType::Psc,
                            },
                        ),
                    },
                },
            },
        );
        assert_eq!(
            SledExpungeCubbiesToScan::new(&IdOrdMap::new()),
            SledExpungeCubbiesToScan {
                slots_to_read: BTreeSet::new(),
                not_sleds: IdOrdMap::new(),
            },
        );
    }

    // --- Scan presence ---

    const OTHER_MGS: SocketAddrV6 = SocketAddrV6::new(
        Ipv6Addr::new(0xfd00, 0x1122, 0x3344, 0x102, 0, 0, 0, 2),
        12225,
        0,
        0,
    );
    const POWERED_ON: SledPowerReading =
        SledPowerReading { mgs: EXAMPLE_MGS, power_state: PowerState::A0 };

    #[test]
    fn test_sled_expunge_scan_presence_for_scan() {
        let [ours, other, another] =
            ["ours", "other", "another"].map(|serial| BaseboardId {
                part_number: "913-0000019".to_string(),
                serial_number: serial.to_string(),
            });
        let unreachable = RackScanCubbyUnidentifiedReason::ReadFailed {
            failed_attempts: id_ord_map! {
                SledExpungeMgsReadFailure {
                    mgs: EXAMPLE_MGS,
                    reason: CubbyUnidentifiedReason::SpUnreachable {
                        error: "no SP".to_string(),
                    },
                },
            },
        };
        let mgs_failed = RackScanCubbyUnidentifiedReason::ReadFailed {
            failed_attempts: id_ord_map! {
                SledExpungeMgsReadFailure {
                    mgs: EXAMPLE_MGS,
                    reason: CubbyUnidentifiedReason::MgsRequestFailed {
                        error: "connection refused".to_string(),
                    },
                },
            },
        };
        let ignition_failures = id_ord_map! {
            SledExpungeMgsFailure {
                mgs: OTHER_MGS,
                error: "timed out".to_string(),
            },
        };
        let read_failures = id_ord_map! {
            SledExpungeMgsReadFailure {
                mgs: OTHER_MGS,
                reason: CubbyUnidentifiedReason::SpUnreachable {
                    error: "no SP".to_string(),
                },
            },
        };
        let cases = [
            (
                "a scan with no cubby to identify means the sled is absent",
                IdOrdMap::new(),
                SledExpungeScanPresence::Absent {
                    absence: SledExpungeRackAbsence {
                        mgs: EXAMPLE_MGS,
                        prior_failures: ignition_failures.clone(),
                        other_baseboards: IdOrdMap::new(),
                    },
                },
            ),
            (
                "a scan that finds only other baseboards means the sled \
                 is absent",
                id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 2,
                        identity: SledCubbyIdentity::Known {
                            baseboard_id: other.clone(),
                            power: POWERED_ON,
                            prior_failures: IdOrdMap::new(),
                        },
                    },
                    SledCubbyIdentityEntry {
                        slot: 3,
                        identity: SledCubbyIdentity::Known {
                            baseboard_id: another.clone(),
                            power: POWERED_ON,
                            prior_failures: read_failures.clone(),
                        },
                    },
                },
                SledExpungeScanPresence::Absent {
                    absence: SledExpungeRackAbsence {
                        mgs: EXAMPLE_MGS,
                        prior_failures: ignition_failures.clone(),
                        other_baseboards: id_ord_map! {
                            SledCubbyBaseboard {
                                slot: 2,
                                baseboard_id: other.clone(),
                                prior_failures: IdOrdMap::new(),
                            },
                            SledCubbyBaseboard {
                                slot: 3,
                                baseboard_id: another.clone(),
                                prior_failures: read_failures.clone(),
                            },
                        },
                    },
                },
            ),
            (
                "finding our baseboard in a cubby positively locates the sled, \
                 even if other cubbies are unidentified",
                id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 2,
                        identity: SledCubbyIdentity::Unidentified(
                            unreachable.clone(),
                        ),
                    },
                    SledCubbyIdentityEntry {
                        slot: 5,
                        identity: SledCubbyIdentity::Known {
                            baseboard_id: ours.clone(),
                            power: POWERED_ON,
                            prior_failures: read_failures.clone(),
                        },
                    },
                    SledCubbyIdentityEntry {
                        slot: 6,
                        identity: SledCubbyIdentity::Unidentified(
                            mgs_failed.clone(),
                        ),
                    },
                },
                SledExpungeScanPresence::InCubby {
                    slot: 5,
                    power: POWERED_ON,
                    scan_read_failures: read_failures.clone(),
                },
            ),
            (
                "an unidentified cubby keeps the sled from being found absent",
                id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 2,
                        identity: SledCubbyIdentity::Known {
                            baseboard_id: other.clone(),
                            power: POWERED_ON,
                            prior_failures: IdOrdMap::new(),
                        },
                    },
                    SledCubbyIdentityEntry {
                        slot: 3,
                        identity: SledCubbyIdentity::Unidentified(
                            unreachable.clone(),
                        ),
                    },
                    SledCubbyIdentityEntry {
                        slot: 4,
                        identity: SledCubbyIdentity::Unidentified(
                            mgs_failed.clone(),
                        ),
                    },
                },
                SledExpungeScanPresence::Unknown {
                    cubbies: SledExpungeUnidentifiedCubbies::new(id_ord_map! {
                        UnidentifiedCubby { slot: 3, reason: unreachable },
                        UnidentifiedCubby { slot: 4, reason: mgs_failed },
                    })
                    .expect("passed in a non-empty set"),
                },
            ),
        ];
        for (description, identities, expected) in cases {
            assert_eq!(
                SledExpungeScanPresence::for_scan(
                    &ours,
                    EXAMPLE_MGS,
                    &ignition_failures,
                    &identities,
                ),
                expected,
                "{description}",
            );
        }
    }

    // --- Inventory presence ---

    const EXAMPLE_SLED_ID: SledUuid =
        SledUuid::from_u128(0x5d1a3c1e_0b6e_4f43_9a3b_1f0d5e6c7a81);
    const EXAMPLE_RACK_ID: RackUuid =
        RackUuid::from_u128(0x9f3c5e30_2d80_4165_9c5d_3b2f7a8e9ca3);
    const EXAMPLE_OTHER_RACK_ID: RackUuid =
        RackUuid::from_u128(0xa04d6f41_3e91_4276_8d6e_4c3a8b9fadb4);
    const INVENTORY_TEST: &str = "test_sled_expunge_inventory";

    // Builds an empty collection, then adds an SP for `baseboard_id` in the
    // provided slot for the provided rack ID.
    fn collection_with_sp(
        baseboard_id: &BaseboardId,
        sp_type: SpType,
        sp_slot: u16,
        rack_id: RackUuid,
    ) -> Collection {
        let mut collection = CollectionBuilder::new(INVENTORY_TEST).build();
        collection.sps.insert(
            Arc::new(baseboard_id.clone()),
            ServiceProcessor {
                time_collected: Utc::now(),
                source: INVENTORY_TEST.to_string(),
                sp_type,
                sp_slot,
                baseboard_revision: 0,
                hubris_archive: String::new(),
                power_state: PowerState::A0,
                rack_id,
            },
        );
        collection
    }

    #[test]
    fn test_sled_expunge_inventory_presence_for_collection() {
        let [ours, other] = ["ours", "other"].map(|serial| BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: serial.to_string(),
        });

        let in_this_rack =
            collection_with_sp(&ours, SpType::Sled, 4, EXAMPLE_RACK_ID);
        let in_other_rack =
            collection_with_sp(&ours, SpType::Sled, 3, EXAMPLE_OTHER_RACK_ID);
        let on_switch =
            collection_with_sp(&ours, SpType::Switch, 1, EXAMPLE_RACK_ID);
        let on_power_shelf =
            collection_with_sp(&ours, SpType::Power, 0, EXAMPLE_RACK_ID);
        let neither =
            collection_with_sp(&other, SpType::Sled, 4, EXAMPLE_RACK_ID);

        let cases = [
            (
                "our SP in a sled cubby of this rack places the sled there",
                &in_this_rack,
                Ok(SledExpungeInventoryPresence::InCubby { sp_slot: 4 }),
            ),
            (
                "our SP in a sled cubby of another rack is reported as such",
                &in_other_rack,
                Ok(SledExpungeInventoryPresence::InOtherRack {
                    sp_rack_id: EXAMPLE_OTHER_RACK_ID,
                    sp_slot: 3,
                }),
            ),
            (
                "without our SP, the sled is not in inventory",
                &neither,
                Ok(SledExpungeInventoryPresence::NotInInventory),
            ),
            (
                "our baseboard on a switch SP is an internal error",
                &on_switch,
                Err(SledExpungeRequestCreateError::Other(
                    Error::internal_error(format!(
                        "sled expunge inventory presence for sled \
                         {EXAMPLE_SLED_ID}: inventory collection {} has the \
                         sled's baseboard {ours} on a switch SP in slot 1, \
                         but a sled's baseboard can only be on a sled SP",
                        on_switch.id,
                    )),
                )),
            ),
            (
                "our baseboard on a power shelf SP is an internal error",
                &on_power_shelf,
                Err(SledExpungeRequestCreateError::Other(
                    Error::internal_error(format!(
                        "sled expunge inventory presence for sled \
                         {EXAMPLE_SLED_ID}: inventory collection {} has the \
                         sled's baseboard {ours} on a power shelf SP in slot \
                         0, but a sled's baseboard can only be on a sled SP",
                        on_power_shelf.id,
                    )),
                )),
            ),
        ];
        for (description, collection, expected) in cases {
            assert_eq!(
                SledExpungeInventoryPresence::for_collection(
                    collection,
                    EXAMPLE_RACK_ID,
                    EXAMPLE_SLED_ID,
                    &ours,
                ),
                expected,
                "{description}",
            );
        }
    }
}
