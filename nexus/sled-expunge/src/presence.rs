// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_types::ignition::SpIgnition;
use gateway_types::ignition::SpIgnitionSystemType;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use nexus_types::internal_api::background::SledExpungeMgsFailure;
use nexus_types::internal_api::background::SledExpungeRackAbsence;
use nexus_types::sled_expunge::RackScanCubbyUnidentified;
use nexus_types::sled_expunge::SledCubbyBaseboard;
use nexus_types::sled_expunge::SledCubbyIgnition;
use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
use nexus_types::sled_expunge::UnidentifiedCubby;
use sled_hardware_types::BaseboardId;
use std::collections::BTreeSet;
use std::net::SocketAddrV6;

// TODO-RAINCLAUDE: The sled cubbies whose baseboard must be identified before
// a sled can be ruled out of the rack, computed from one MGS's ignition list.
//
// There are two sets:
// * `to_read` holds the cubbies to identify with an `sp_get`: every cubby
//   whose target the list shows powered on and reports as a sled or an unknown
//   system type. An unknown system type is treated as a sled, since it may be
//   a newer kind of sled.
// * `unidentifiable` holds an unidentified entry for each cubby where the list
//   reports a sidecar or PSC system type. A sled cubby should never report
//   one, so the list can't be trusted for that cubby, and it counts as
//   unidentified without an `sp_get`. The scan adds what it reads in the
//   `to_read` cubbies to these entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SledExpungeCubbiesToIdentify {
    to_read: BTreeSet<u16>,
    unidentifiable: IdOrdMap<SledCubbyIdentityEntry>,
}

impl SledExpungeCubbiesToIdentify {
    // TODO-RAINCLAUDE: Computes the cubbies to identify from one MGS's ignition
    // list. A list that names a sled cubby more than once can't be trusted for
    // any cubby, so it is rejected as a whole.
    pub fn new(
        ignition: &[SledCubbyIgnition],
    ) -> Result<Self, IgnitionListRepeatsCubbyError> {
        let mut listed = BTreeSet::new();
        let mut to_read = BTreeSet::new();
        let mut unidentifiable = IdOrdMap::new();
        for cubby in ignition {
            let slot = cubby.slot;
            if !listed.insert(slot) {
                return Err(IgnitionListRepeatsCubbyError { slot });
            }
            match &cubby.ignition {
                SpIgnition::Absent => {}
                SpIgnition::Present {
                    id:
                        system_type @ (SpIgnitionSystemType::Sidecar
                        | SpIgnitionSystemType::Psc),
                    ..
                } => {
                    unidentifiable
                        .insert_unique(SledCubbyIdentityEntry {
                            slot,
                            identity: SledCubbyIdentity::Unidentified(
                                RackScanCubbyUnidentified::UnexpectedSystemType {
                                    system_type: *system_type,
                                },
                            ),
                        })
                        .expect("a repeated cubby was rejected above");
                }
                SpIgnition::Present {
                    id:
                        SpIgnitionSystemType::Gimlet
                        | SpIgnitionSystemType::Cosmo
                        | SpIgnitionSystemType::Unknown { .. },
                    power,
                    ..
                } => {
                    if *power {
                        to_read.insert(slot);
                    }
                }
            }
        }
        Ok(Self { to_read, unidentifiable })
    }

    pub fn to_read(&self) -> &BTreeSet<u16> {
        &self.to_read
    }

    pub fn into_unidentifiable(self) -> IdOrdMap<SledCubbyIdentityEntry> {
        self.unidentifiable
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the ignition list names sled cubby {slot} more than once")]
pub struct IgnitionListRepeatsCubbyError {
    pub slot: u16,
}

// TODO-RAINCLAUDE: What one scan found in a sled cubby it had to identify.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledCubbyIdentity {
    Known(BaseboardId),
    Unidentified(RackScanCubbyUnidentified),
}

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

// TODO-RAINCLAUDE: The result of one scan of a rack's sled cubbies.
//
// * `Scanned` means `mgs` returned a usable ignition list, and `identities`
//   holds what was found in each cubby that list said to identify.
// * `IgnitionUnavailable` means no MGS returned a usable ignition list.
//   `failed_attempts` has one entry for each MGS that was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RackCubbyScan {
    Scanned { mgs: SocketAddrV6, identities: IdOrdMap<SledCubbyIdentityEntry> },
    IgnitionUnavailable { failed_attempts: IdOrdMap<SledExpungeMgsFailure> },
}

// TODO-RAINCLAUDE: Where a sled is in the rack, according to one scan of the
// rack's sled cubbies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeLivePresence {
    InCubby { slot: u16 },
    Absent { absence: SledExpungeRackAbsence },
    Unidentified { cubbies: SledExpungeUnidentifiedCubbies },
}

impl SledExpungeLivePresence {
    // TODO-RAINCLAUDE: Decides where the sled with baseboard `target` is, given
    // what one scan of its rack found in each cubby it had to identify, using
    // `mgs`'s ignition list.
    //
    // The rule is:
    // * If a cubby holds our baseboard, the sled is in that cubby. This is true
    //   even if other cubbies are unidentified, because a baseboard can only be
    //   in one cubby.
    // * Otherwise, if any cubby is unidentified, the sled could be in it, so
    //   the result is `Unidentified`.
    // * The sled is `Absent` only if every cubby the scan had to identify holds
    //   some other baseboard.
    pub fn for_scan(
        target: &BaseboardId,
        mgs: SocketAddrV6,
        identities: &IdOrdMap<SledCubbyIdentityEntry>,
    ) -> Self {
        let mut other_baseboards = IdOrdMap::new();
        let mut unidentified = IdOrdMap::new();
        for entry in identities {
            match &entry.identity {
                SledCubbyIdentity::Known(found) => {
                    if found == target {
                        return Self::InCubby { slot: entry.slot };
                    }
                    other_baseboards
                        .insert_unique(SledCubbyBaseboard {
                            slot: entry.slot,
                            baseboard_id: found.clone(),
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
                absence: SledExpungeRackAbsence { mgs, other_baseboards },
            }
        } else {
            Self::Unidentified {
                cubbies: SledExpungeUnidentifiedCubbies::new(unidentified)
                    .expect("checked non-empty above"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iddqd::id_ord_map;
    use nexus_types::sled_expunge::CubbyUnidentified;
    use proptest::prelude::*;
    use std::net::Ipv6Addr;
    use test_strategy::proptest;

    // --- Cubbies to identify ---

    fn present(id: SpIgnitionSystemType, power: bool) -> SpIgnition {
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
    fn test_sled_expunge_cubbies_to_identify_new() {
        let list = [
            SledCubbyIgnition { slot: 0, ignition: SpIgnition::Absent },
            SledCubbyIgnition {
                slot: 1,
                ignition: present(SpIgnitionSystemType::Gimlet, false),
            },
            SledCubbyIgnition {
                slot: 2,
                ignition: present(SpIgnitionSystemType::Gimlet, true),
            },
            SledCubbyIgnition {
                slot: 3,
                ignition: present(SpIgnitionSystemType::Cosmo, true),
            },
            SledCubbyIgnition {
                slot: 4,
                ignition: present(
                    SpIgnitionSystemType::Unknown { id: 9 },
                    true,
                ),
            },
            SledCubbyIgnition {
                slot: 5,
                ignition: present(SpIgnitionSystemType::Sidecar, true),
            },
            SledCubbyIgnition {
                slot: 6,
                ignition: present(SpIgnitionSystemType::Psc, false),
            },
            SledCubbyIgnition { slot: 7, ignition: SpIgnition::Absent },
        ];
        assert_eq!(
            SledExpungeCubbiesToIdentify::new(&list),
            Ok(SledExpungeCubbiesToIdentify {
                to_read: BTreeSet::from([2, 3, 4]),
                unidentifiable: id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 5,
                        identity: SledCubbyIdentity::Unidentified(
                            RackScanCubbyUnidentified::UnexpectedSystemType {
                                system_type: SpIgnitionSystemType::Sidecar,
                            },
                        ),
                    },
                    SledCubbyIdentityEntry {
                        slot: 6,
                        identity: SledCubbyIdentity::Unidentified(
                            RackScanCubbyUnidentified::UnexpectedSystemType {
                                system_type: SpIgnitionSystemType::Psc,
                            },
                        ),
                    },
                },
            }),
        );
        assert_eq!(
            SledExpungeCubbiesToIdentify::new(&[]),
            Ok(SledExpungeCubbiesToIdentify {
                to_read: BTreeSet::new(),
                unidentifiable: IdOrdMap::new(),
            }),
        );

        let mut repeated = list.to_vec();
        repeated.push(SledCubbyIgnition {
            slot: 1,
            ignition: present(SpIgnitionSystemType::Gimlet, true),
        });
        let error = SledExpungeCubbiesToIdentify::new(&repeated)
            .expect_err("a list that names a cubby twice is rejected");
        assert_eq!(error, IgnitionListRepeatsCubbyError { slot: 1 });
        assert_eq!(
            error.to_string(),
            "the ignition list names sled cubby 1 more than once",
        );
    }

    // --- Live presence ---

    const EXAMPLE_MGS: SocketAddrV6 = SocketAddrV6::new(
        Ipv6Addr::new(0xfd00, 0x1122, 0x3344, 0x101, 0, 0, 0, 2),
        12225,
        0,
        0,
    );

    fn sled_cubby_identities_strategy()
    -> impl Strategy<Value = IdOrdMap<SledCubbyIdentityEntry>> {
        let identity = prop_oneof![
            3 => prop::sample::select(live_presence_baseboard_pool().to_vec())
                .prop_map(SledCubbyIdentity::Known),
            1 => rack_scan_cubby_unidentified_strategy()
                .prop_map(SledCubbyIdentity::Unidentified),
        ];
        prop::collection::btree_map(0..32u16, identity, 0..=6).prop_map(
            |identities| {
                IdOrdMap::from_iter_unique(identities.into_iter().map(
                    |(slot, identity)| SledCubbyIdentityEntry {
                        slot,
                        identity,
                    },
                ))
                .expect("a BTreeMap has one entry per slot")
            },
        )
    }

    fn rack_scan_cubby_unidentified_strategy()
    -> impl Strategy<Value = RackScanCubbyUnidentified> {
        prop_oneof![
            "[a-z ]{0,8}".prop_map(|error| {
                RackScanCubbyUnidentified::ReadFailed {
                    reason: CubbyUnidentified::SpUnreachable { error },
                }
            }),
            "[a-z ]{0,8}".prop_map(|error| {
                RackScanCubbyUnidentified::ReadFailed {
                    reason: CubbyUnidentified::MgsRequestFailed { error },
                }
            }),
            prop::sample::select(vec![
                SpIgnitionSystemType::Sidecar,
                SpIgnitionSystemType::Psc,
            ])
            .prop_map(|system_type| {
                RackScanCubbyUnidentified::UnexpectedSystemType { system_type }
            }),
        ]
    }

    // TODO-RAINCLAUDE: The baseboards a generated scan finds. Our baseboard is
    // the first one, and it is in the pool so that scans which find it are
    // common.
    fn live_presence_baseboard_pool() -> [BaseboardId; 3] {
        ["ours", "other", "another"].map(|serial| BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: serial.to_string(),
        })
    }

    #[test]
    fn test_sled_expunge_live_presence_for_scan() {
        let baseboard = |serial: &str| BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: serial.to_string(),
        };
        let ours = baseboard("ours");
        let unreachable = RackScanCubbyUnidentified::ReadFailed {
            reason: CubbyUnidentified::SpUnreachable {
                error: "no SP".to_string(),
            },
        };
        let mgs_failed = RackScanCubbyUnidentified::ReadFailed {
            reason: CubbyUnidentified::MgsRequestFailed {
                error: "connection refused".to_string(),
            },
        };
        let cases = [
            (
                "a scan with no cubby to identify rules the sled out",
                IdOrdMap::new(),
                SledExpungeLivePresence::Absent {
                    absence: SledExpungeRackAbsence {
                        mgs: EXAMPLE_MGS,
                        other_baseboards: IdOrdMap::new(),
                    },
                },
            ),
            (
                "a scan that finds only other baseboards rules the sled out",
                id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 2,
                        identity: SledCubbyIdentity::Known(baseboard("other")),
                    },
                    SledCubbyIdentityEntry {
                        slot: 3,
                        identity: SledCubbyIdentity::Known(
                            baseboard("another"),
                        ),
                    },
                },
                SledExpungeLivePresence::Absent {
                    absence: SledExpungeRackAbsence {
                        mgs: EXAMPLE_MGS,
                        other_baseboards: id_ord_map! {
                            SledCubbyBaseboard {
                                slot: 2,
                                baseboard_id: baseboard("other"),
                            },
                            SledCubbyBaseboard {
                                slot: 3,
                                baseboard_id: baseboard("another"),
                            },
                        },
                    },
                },
            ),
            (
                "our baseboard places the sled even next to an unidentified \
                 cubby",
                id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 2,
                        identity: SledCubbyIdentity::Unidentified(
                            unreachable.clone(),
                        ),
                    },
                    SledCubbyIdentityEntry {
                        slot: 5,
                        identity: SledCubbyIdentity::Known(ours.clone()),
                    },
                },
                SledExpungeLivePresence::InCubby { slot: 5 },
            ),
            (
                "an unidentified cubby keeps the sled from being ruled out",
                id_ord_map! {
                    SledCubbyIdentityEntry {
                        slot: 2,
                        identity: SledCubbyIdentity::Known(baseboard("other")),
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
                SledExpungeLivePresence::Unidentified {
                    cubbies: SledExpungeUnidentifiedCubbies::new(id_ord_map! {
                        UnidentifiedCubby { slot: 3, reason: unreachable },
                        UnidentifiedCubby { slot: 4, reason: mgs_failed },
                    })
                    .expect("two unidentified cubbies are a non-empty set"),
                },
            ),
        ];
        for (description, identities, expected) in cases {
            assert_eq!(
                SledExpungeLivePresence::for_scan(
                    &ours,
                    EXAMPLE_MGS,
                    &identities,
                ),
                expected,
                "{description}",
            );
        }
    }

    // TODO-RAINCLAUDE: This checks properties that each result of `for_scan`
    // must have, rather than rebuilding the result another way.
    #[proptest]
    fn proptest_sled_expunge_live_presence_for_scan(
        #[strategy(sled_cubby_identities_strategy())] identities: IdOrdMap<
            SledCubbyIdentityEntry,
        >,
    ) {
        let [ours, _, _] = live_presence_baseboard_pool();
        let ours_known = SledCubbyIdentity::Known(ours.clone());
        let holds_ours =
            identities.iter().any(|entry| entry.identity == ours_known);
        let any_unidentified =
            identities.iter().any(|entry| match &entry.identity {
                SledCubbyIdentity::Known(_) => false,
                SledCubbyIdentity::Unidentified(_) => true,
            });

        let presence =
            SledExpungeLivePresence::for_scan(&ours, EXAMPLE_MGS, &identities);
        match presence {
            SledExpungeLivePresence::InCubby { slot } => {
                prop_assert_eq!(
                    identities.get(&slot).map(|entry| &entry.identity),
                    Some(&ours_known),
                    "the sled is placed in a cubby that holds our baseboard",
                );
            }
            SledExpungeLivePresence::Absent { absence: _ } => {
                prop_assert!(
                    !holds_ours,
                    "the sled is ruled out only if no cubby holds our \
                     baseboard",
                );
                prop_assert!(
                    !any_unidentified,
                    "the sled is ruled out only if every cubby was identified",
                );
            }
            SledExpungeLivePresence::Unidentified { cubbies: _ } => {
                prop_assert!(
                    !holds_ours,
                    "the sled is unidentified only if no cubby holds our \
                     baseboard",
                );
                prop_assert!(
                    any_unidentified,
                    "the sled is unidentified only if some cubby is \
                     unidentified",
                );
            }
        }
    }
}
