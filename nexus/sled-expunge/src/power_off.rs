// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::presence::SledExpungeLivePresence;
use nexus_types::internal_api::background::SledExpungeCubbyLocated;
use nexus_types::internal_api::background::SledExpungePowerOffWait;
use nexus_types::internal_api::background::SledExpungeRackAbsence;
use nexus_types::internal_api::background::SledExpungeSearch;
use nexus_types::internal_api::background::SledPoweredDown;
use nexus_types::inventory::PowerState;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
use nexus_types::sled_expunge::SledExpungeSpSlotSource;
use sled_hardware_types::BaseboardId;

/// The sled expunge state machine decision after trying to power off the sled
/// in its recorded cubby.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PowerOffAttemptDecision {
    /// Advance the state machine to the next state.
    Advance(SledPoweredDown),
    /// Wait until the next activation of the background task.
    Wait(SledExpungePowerOffWait),
    // TODO-RAINCLAUDE: Check the whole rack for the sled, because no MGS read
    // our baseboard in its recorded cubby.
    SearchRack(SledExpungeSearch),
}

impl PowerOffAttemptDecision {
    /// Decides what to do after trying to power off the sled in its recorded
    /// cubby.
    // TODO-RAINCLAUDE: If some MGS read our baseboard there but didn't power it
    // down, the request waits on that cubby. If no MGS read our baseboard
    // there, the rack-wide check runs, because the recorded cubby is only a
    // hint.
    pub fn for_outcome(
        slot: u16,
        source: SledExpungeSpSlotSource,
        outcome: PowerOffAtSlotOutcome,
    ) -> Self {
        let failed_attempts = match outcome {
            PowerOffAtSlotOutcome::PoweredDown(powered_down) => {
                return PowerOffAttemptDecision::Advance(powered_down);
            }
            PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts } => {
                failed_attempts
            }
        };
        // TODO-RAINCLAUDE: An MGS that reads our baseboard in the cubby either
        // powers the sled down or records a failed power-off. So some MGS read
        // our baseboard if and only if some attempt is a failed power-off.
        let located =
            failed_attempts.iter().any(|attempt| match attempt.failure {
                MgsPowerOffFailure::IgnitionPowerOffFailed { reason: _ } => {
                    true
                }
                MgsPowerOffFailure::Unidentified { reason: _ }
                | MgsPowerOffFailure::OtherBaseboardPresent { found: _ } => {
                    false
                }
            });
        if located {
            PowerOffAttemptDecision::Wait(
                SledExpungePowerOffWait::NotPoweredOff {
                    slot,
                    located: SledExpungeCubbyLocated::Recorded { source },
                    failed_attempts,
                },
            )
        } else {
            PowerOffAttemptDecision::SearchRack(
                SledExpungeSearch::NotInRecordedCubby {
                    slot,
                    source,
                    failed_attempts,
                },
            )
        }
    }
}

// TODO-RAINCLAUDE: What to do with the result of the rack-wide check:
// * `Absent` means the sled can't be running in any sled cubby of the rack, so
//   the request moves on to `expunging` without a power-off.
// * `Wait` means the check couldn't rule the sled out, so the request waits.
// * `RecordCubby` means the check found the sled in `slot`, which becomes the
//   recorded cubby. The task then powers the sled off there.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RackCheckDecision {
    Absent { search: SledExpungeSearch, absence: SledExpungeRackAbsence },
    Wait(SledExpungePowerOffWait),
    RecordCubby { slot: u16, located: SledExpungeCubbyLocated },
}

impl RackCheckDecision {
    // TODO-RAINCLAUDE: Decides what to do with the rack-wide check's
    // `presence` for a request that searched because of `search`. This never
    // returns `RecordCubby` for the cubby that is already recorded, because
    // recording that cubby again fails. If the check finds the sled in its
    // recorded cubby, the request waits instead.
    pub fn for_check(
        search: SledExpungeSearch,
        presence: SledExpungeLivePresence,
    ) -> Self {
        let found = match presence {
            SledExpungeLivePresence::InCubby { slot } => slot,
            SledExpungeLivePresence::Absent { absence } => {
                return RackCheckDecision::Absent { search, absence };
            }
            SledExpungeLivePresence::Unidentified { cubbies } => {
                return RackCheckDecision::Wait(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        search,
                        cubbies,
                    },
                );
            }
        };

        match search {
            SledExpungeSearch::AbsentAtCreation => {
                RackCheckDecision::RecordCubby {
                    slot: found,
                    located: SledExpungeCubbyLocated::FoundAfterAbsent,
                }
            }
            SledExpungeSearch::NotInRecordedCubby {
                slot,
                source,
                failed_attempts,
            } => {
                if slot == found {
                    // TODO-RAINCLAUDE: The rack-wide check found the sled in
                    // its recorded cubby, even though this activation's
                    // attempt there did not. There's nothing new to record, so
                    // the request waits on that cubby.
                    RackCheckDecision::Wait(
                        SledExpungePowerOffWait::NotPoweredOff {
                            slot,
                            located: SledExpungeCubbyLocated::Recorded {
                                source,
                            },
                            failed_attempts,
                        },
                    )
                } else {
                    RackCheckDecision::RecordCubby {
                        slot: found,
                        located: SledExpungeCubbyLocated::Relocated {
                            recorded_slot: slot,
                        },
                    }
                }
            }
        }
    }
}

/// Which power-off action to perform via MGS.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MgsPowerOffAction {
    /// Send an ignition power-off.
    SendPowerOff,
    /// The baseboard is already in A2, so don't send anything.
    AlreadyOff,
    /// A different baseboard is present.
    OtherBaseboardPresent { found: BaseboardId },
}

impl MgsPowerOffAction {
    pub fn for_baseboard(
        target: &BaseboardId,
        found: BaseboardId,
        power_state: PowerState,
    ) -> Self {
        if &found != target {
            return MgsPowerOffAction::OtherBaseboardPresent { found };
        }
        match power_state {
            PowerState::A2 => MgsPowerOffAction::AlreadyOff,
            PowerState::A0 | PowerState::A1 => MgsPowerOffAction::SendPowerOff,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iddqd::id_ord_map;
    use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
    use nexus_types::sled_expunge::CubbyUnidentified;
    use nexus_types::sled_expunge::IgnitionCommandFailure;
    use nexus_types::sled_expunge::RackScanCubbyUnidentified;
    use nexus_types::sled_expunge::SledCubbyBaseboard;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
    use nexus_types::sled_expunge::UnidentifiedCubby;
    use std::net::Ipv6Addr;
    use std::net::SocketAddrV6;

    const RECORDED_SLOT: u16 = 3;
    const MGS0: SocketAddrV6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 1, 0, 0);
    const MGS1: SocketAddrV6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 2, 0, 0);
    const SOURCE: SledExpungeSpSlotSource = SledExpungeSpSlotSource::AtCreation(
        SledExpungeCreationSpSlotSource::Inventory,
    );

    // --- Power-off attempt ---

    struct PowerOffAttemptCase {
        description: &'static str,
        outcome: PowerOffAtSlotOutcome,
        expected: PowerOffAttemptDecision,
    }

    #[test]
    fn test_power_off_attempt_decision_for_outcome() {
        let unreachable = MgsPowerOffFailure::Unidentified {
            reason: CubbyUnidentified::SpUnreachable {
                error: "timed out".to_string(),
            },
        };
        let power_off_failed = MgsPowerOffFailure::IgnitionPowerOffFailed {
            reason: IgnitionCommandFailure::SwitchSpRequestFailed {
                error: "timed out".to_string(),
            },
        };
        let other_baseboard = MgsPowerOffFailure::OtherBaseboardPresent {
            found: BaseboardId {
                part_number: "913-0000019".to_string(),
                serial_number: "BRM42220004".to_string(),
            },
        };
        let unreachable_then_failed = id_ord_map! {
            SledExpungeMgsPowerOffFailure {
                mgs: MGS0,
                failure: unreachable.clone(),
            },
            SledExpungeMgsPowerOffFailure {
                mgs: MGS1,
                failure: power_off_failed.clone(),
            },
        };
        let unreachable_then_other_baseboard = id_ord_map! {
            SledExpungeMgsPowerOffFailure {
                mgs: MGS0,
                failure: unreachable,
            },
            SledExpungeMgsPowerOffFailure {
                mgs: MGS1,
                failure: other_baseboard,
            },
        };
        let cases = [
            PowerOffAttemptCase {
                description: "a sled powered off settles",
                outcome: PowerOffAtSlotOutcome::PoweredDown(
                    SledPoweredDown::PoweredOff { mgs: MGS0 },
                ),
                expected: PowerOffAttemptDecision::Advance(
                    SledPoweredDown::PoweredOff { mgs: MGS0 },
                ),
            },
            PowerOffAttemptCase {
                description: "a sled found already off settles",
                outcome: PowerOffAtSlotOutcome::PoweredDown(
                    SledPoweredDown::AlreadyOff { mgs: MGS1 },
                ),
                expected: PowerOffAttemptDecision::Advance(
                    SledPoweredDown::AlreadyOff { mgs: MGS1 },
                ),
            },
            PowerOffAttemptCase {
                description: "a sled read in the cubby but not powered off \
                              waits there",
                outcome: PowerOffAtSlotOutcome::NotPoweredOff {
                    failed_attempts: unreachable_then_failed.clone(),
                },
                expected: PowerOffAttemptDecision::Wait(
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot: RECORDED_SLOT,
                        located: SledExpungeCubbyLocated::Recorded {
                            source: SOURCE,
                        },
                        failed_attempts: unreachable_then_failed,
                    },
                ),
            },
            PowerOffAttemptCase {
                description: "another baseboard in the cubby searches the rack",
                outcome: PowerOffAtSlotOutcome::NotPoweredOff {
                    failed_attempts: unreachable_then_other_baseboard.clone(),
                },
                expected: PowerOffAttemptDecision::SearchRack(
                    SledExpungeSearch::NotInRecordedCubby {
                        slot: RECORDED_SLOT,
                        source: SOURCE,
                        failed_attempts: unreachable_then_other_baseboard,
                    },
                ),
            },
        ];

        for PowerOffAttemptCase { description, outcome, expected } in cases {
            let decision = PowerOffAttemptDecision::for_outcome(
                RECORDED_SLOT,
                SOURCE,
                outcome,
            );
            assert_eq!(decision, expected, "{description}");
        }
    }

    // --- Rack-wide check ---

    const FOUND_SLOT: u16 = 5;

    struct RackCheckCase {
        description: &'static str,
        search: SledExpungeSearch,
        presence: SledExpungeLivePresence,
        expected: RackCheckDecision,
    }

    #[test]
    fn test_rack_check_decision_for_check() {
        let not_in_recorded_cubby = SledExpungeSearch::NotInRecordedCubby {
            slot: RECORDED_SLOT,
            source: SOURCE,
            failed_attempts: id_ord_map! {
                SledExpungeMgsPowerOffFailure {
                    mgs: MGS0,
                    failure: MgsPowerOffFailure::Unidentified {
                        reason: CubbyUnidentified::SpUnreachable {
                            error: "timed out".to_string(),
                        },
                    },
                },
            },
        };
        let absence = SledExpungeRackAbsence {
            mgs: MGS0,
            other_baseboards: id_ord_map! {
                SledCubbyBaseboard {
                    slot: 1,
                    baseboard_id: BaseboardId {
                        part_number: "913-0000019".to_string(),
                        serial_number: "BRM42220004".to_string(),
                    },
                },
            },
        };
        let cubbies = SledExpungeUnidentifiedCubbies::new(id_ord_map! {
            UnidentifiedCubby {
                slot: 7,
                reason: RackScanCubbyUnidentified::ReadFailed {
                    reason: CubbyUnidentified::MgsRequestFailed {
                        error: "connection refused".to_string(),
                    },
                },
            },
        })
        .expect("one unidentified cubby is a non-empty set");

        let mut cases = Vec::new();
        for search in
            [SledExpungeSearch::AbsentAtCreation, not_in_recorded_cubby.clone()]
        {
            cases.push(RackCheckCase {
                description: "a sled ruled out of the rack settles",
                search: search.clone(),
                presence: SledExpungeLivePresence::Absent {
                    absence: absence.clone(),
                },
                expected: RackCheckDecision::Absent {
                    search: search.clone(),
                    absence: absence.clone(),
                },
            });
            cases.push(RackCheckCase {
                description: "unidentified cubbies wait",
                search: search.clone(),
                presence: SledExpungeLivePresence::Unidentified {
                    cubbies: cubbies.clone(),
                },
                expected: RackCheckDecision::Wait(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        search,
                        cubbies: cubbies.clone(),
                    },
                ),
            });
        }
        cases.extend([
            RackCheckCase {
                description: "a sled absent at creation and found now records \
                              its cubby",
                search: SledExpungeSearch::AbsentAtCreation,
                presence: SledExpungeLivePresence::InCubby { slot: FOUND_SLOT },
                expected: RackCheckDecision::RecordCubby {
                    slot: FOUND_SLOT,
                    located: SledExpungeCubbyLocated::FoundAfterAbsent,
                },
            },
            RackCheckCase {
                description: "a sled found in its recorded cubby waits there, \
                              with the attempts made there",
                search: not_in_recorded_cubby.clone(),
                presence: SledExpungeLivePresence::InCubby {
                    slot: RECORDED_SLOT,
                },
                expected: RackCheckDecision::Wait(
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot: RECORDED_SLOT,
                        located: SledExpungeCubbyLocated::Recorded {
                            source: SOURCE,
                        },
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsPowerOffFailure {
                                mgs: MGS0,
                                failure: MgsPowerOffFailure::Unidentified {
                                    reason: CubbyUnidentified::SpUnreachable {
                                        error: "timed out".to_string(),
                                    },
                                },
                            },
                        },
                    },
                ),
            },
            RackCheckCase {
                description: "a sled found in another cubby records that cubby",
                search: not_in_recorded_cubby,
                presence: SledExpungeLivePresence::InCubby { slot: FOUND_SLOT },
                expected: RackCheckDecision::RecordCubby {
                    slot: FOUND_SLOT,
                    located: SledExpungeCubbyLocated::Relocated {
                        recorded_slot: RECORDED_SLOT,
                    },
                },
            },
        ]);

        for RackCheckCase { description, search, presence, expected } in cases {
            assert_eq!(
                RackCheckDecision::for_check(search, presence),
                expected,
                "{description}",
            );
        }
    }

    // --- Powering off through one MGS ---

    struct BaseboardCase {
        description: &'static str,
        found: BaseboardId,
        power_state: PowerState,
        expected: MgsPowerOffAction,
    }

    #[test]
    fn test_mgs_power_off_action_for_baseboard() {
        let target = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220001".to_string(),
        };
        let other_baseboard = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220004".to_string(),
        };
        let cases = [
            BaseboardCase {
                description: "our baseboard in A0 is powered off",
                found: target.clone(),
                power_state: PowerState::A0,
                expected: MgsPowerOffAction::SendPowerOff,
            },
            BaseboardCase {
                description: "our baseboard in A1 is powered off",
                found: target.clone(),
                power_state: PowerState::A1,
                expected: MgsPowerOffAction::SendPowerOff,
            },
            BaseboardCase {
                description: "our baseboard in A2 is already off",
                found: target.clone(),
                power_state: PowerState::A2,
                expected: MgsPowerOffAction::AlreadyOff,
            },
            BaseboardCase {
                description: "another baseboard in A0 is left alone",
                found: other_baseboard.clone(),
                power_state: PowerState::A0,
                expected: MgsPowerOffAction::OtherBaseboardPresent {
                    found: other_baseboard.clone(),
                },
            },
            BaseboardCase {
                description: "another baseboard in A2 is another baseboard, \
                              not our sled already off",
                found: other_baseboard.clone(),
                power_state: PowerState::A2,
                expected: MgsPowerOffAction::OtherBaseboardPresent {
                    found: other_baseboard,
                },
            },
        ];

        for BaseboardCase { description, found, power_state, expected } in cases
        {
            assert_eq!(
                MgsPowerOffAction::for_baseboard(&target, found, power_state),
                expected,
                "{description}",
            );
        }
    }
}
