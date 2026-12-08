// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::presence::SledExpungeScanPresence;
use crate::presence::SledPowerReading;
use nexus_types::internal_api::background::MgsPowerOffSuccess;
use nexus_types::internal_api::background::SledExpungeCubbyProvenance;
use nexus_types::internal_api::background::SledExpungePowerOffWait;
use nexus_types::internal_api::background::SledExpungeRackAbsence;
use nexus_types::internal_api::background::SledExpungeRackCheckReason;
use nexus_types::inventory::PowerState;
use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
use nexus_types::sled_expunge::SledExpungeRecordedCubby;
use nexus_types::sled_expunge::SledExpungeSpSlotSource;
use sled_hardware_types::BaseboardId;

/// The sled expunge state machine decision after trying to power off the sled
/// in its recorded cubby.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PowerOffAttemptDecision {
    /// Advance the state machine to the next state.
    Advance {
        cubby: SledExpungeRecordedCubby,
        provenance: SledExpungeCubbyProvenance,
        success: MgsPowerOffSuccess,
    },
    /// Wait until the next activation of the background task.
    Wait(SledExpungePowerOffWait),
}

impl PowerOffAttemptDecision {
    /// Decides what to do after trying to power off the sled in `cubby`.
    /// `provenance` indicates how the sled's location was determined.
    pub fn for_outcome(
        cubby: SledExpungeRecordedCubby,
        provenance: SledExpungeCubbyProvenance,
        outcome: PowerOffAtSlotOutcome,
    ) -> Self {
        match outcome {
            PowerOffAtSlotOutcome::PoweredDown(success) => {
                Self::Advance { cubby, provenance, success }
            }
            PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts } => {
                Self::Wait(SledExpungePowerOffWait::NotPoweredOff {
                    slot: cubby.slot,
                    provenance,
                    failed_attempts,
                })
            }
        }
    }
}

/// The sled expunge state machine decision after conducting a rack-wide check.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RackCheckDecision {
    /// Advance the state machine to the `expunging` state without conducting a
    /// power-off.
    ///
    /// This is returned when we positively know the sled isn't running in any
    /// cubby in the rack.
    Advance {
        check_reason: SledExpungeRackCheckReason,
        absence: SledExpungeRackAbsence,
    },
    /// Wait until the next activation of the background task.
    ///
    /// We were unable to establish that the sled isn't running in any
    /// cubby in the rack.
    Wait(SledExpungePowerOffWait),
    /// Record the cubby that the sled was found in, and proceed to power it
    /// off if that is required by `power`.
    RecordCubbyAndPowerOff {
        cubby: SledExpungeRecordedCubby,
        provenance: SledExpungeCubbyProvenance,
        power: SledPowerReading,
    },
}

impl RackCheckDecision {
    /// Decides what to do after conducting a rack-wide check.
    pub fn for_check(
        check_reason: SledExpungeRackCheckReason,
        presence: SledExpungeScanPresence,
    ) -> Self {
        match presence {
            SledExpungeScanPresence::Absent { absence } => {
                RackCheckDecision::Advance { check_reason, absence }
            }
            SledExpungeScanPresence::Unidentified { cubbies } => {
                RackCheckDecision::Wait(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason,
                        cubbies,
                    },
                )
            }
            SledExpungeScanPresence::InCubby {
                slot,
                power,
                scan_read_failures,
            } => match check_reason {
                SledExpungeRackCheckReason::AbsentAtCreation => {
                    RackCheckDecision::RecordCubbyAndPowerOff {
                        cubby: SledExpungeRecordedCubby {
                            slot,
                            source: SledExpungeSpSlotSource::FoundAfterAbsent,
                        },
                        provenance:
                            SledExpungeCubbyProvenance::FoundAfterAbsent {
                                scan_read_failures,
                            },
                        power,
                    }
                }
            },
        }
    }
}

/// What to do after reading the SP in the target sled's cubby through MGS.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SpReadingDecision {
    /// Send an ignition power-off.
    SendPowerOff,
    /// The baseboard is already in A2, so don't send anything.
    AlreadyOff,
    /// A different baseboard is present.
    OtherBaseboardPresent { found: BaseboardId },
}

impl SpReadingDecision {
    pub fn for_reading(
        target: &BaseboardId,
        found: BaseboardId,
        power_state: PowerState,
    ) -> Self {
        if &found != target {
            return SpReadingDecision::OtherBaseboardPresent { found };
        }
        match power_state {
            PowerState::A2 => SpReadingDecision::AlreadyOff,
            PowerState::A0 | PowerState::A1 => SpReadingDecision::SendPowerOff,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iddqd::IdOrdMap;
    use iddqd::id_ord_map;
    use nexus_types::internal_api::background::MgsPowerOffSuccessKind;
    use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
    use nexus_types::sled_expunge::CubbyUnidentifiedReason;
    use nexus_types::sled_expunge::MgsPowerOffFailure;
    use nexus_types::sled_expunge::RackScanCubbyUnidentifiedReason;
    use nexus_types::sled_expunge::SledCubbyBaseboard;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeMgsReadFailure;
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
    const RECORDED: SledExpungeRecordedCubby =
        SledExpungeRecordedCubby { slot: RECORDED_SLOT, source: SOURCE };
    const RECORDED_PROVENANCE: SledExpungeCubbyProvenance =
        SledExpungeCubbyProvenance::Recorded { source: SOURCE };

    // --- Power-off attempt ---

    struct PowerOffAttemptCase {
        description: &'static str,
        outcome: PowerOffAtSlotOutcome,
        expected: PowerOffAttemptDecision,
    }

    #[test]
    fn test_power_off_attempt_decision_for_outcome() {
        let other_baseboard = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220004".to_string(),
        };
        let unreachable_at_mgs0 = id_ord_map! {
            SledExpungeMgsPowerOffFailure {
                mgs: MGS0,
                failure: MgsPowerOffFailure::Unidentified {
                    reason: CubbyUnidentifiedReason::SpUnreachable {
                        error: "timed out".to_string(),
                    },
                },
            },
        };
        let unreachable_and_other_baseboard = id_ord_map! {
            SledExpungeMgsPowerOffFailure {
                mgs: MGS0,
                failure: MgsPowerOffFailure::Unidentified {
                    reason: CubbyUnidentifiedReason::SpUnreachable {
                        error: "timed out".to_string(),
                    },
                },
            },
            SledExpungeMgsPowerOffFailure {
                mgs: MGS1,
                failure: MgsPowerOffFailure::OtherBaseboardPresent {
                    found: other_baseboard.clone(),
                },
            },
        };
        let cases = [
            PowerOffAttemptCase {
                description: "a sled powered off settles",
                outcome: PowerOffAtSlotOutcome::PoweredDown(
                    MgsPowerOffSuccess {
                        mgs: MGS0,
                        kind: MgsPowerOffSuccessKind::PoweredOff,
                        prior_failures: IdOrdMap::new(),
                    },
                ),
                expected: PowerOffAttemptDecision::Advance {
                    cubby: RECORDED,
                    provenance: RECORDED_PROVENANCE,
                    success: MgsPowerOffSuccess {
                        mgs: MGS0,
                        kind: MgsPowerOffSuccessKind::PoweredOff,
                        prior_failures: IdOrdMap::new(),
                    },
                },
            },
            PowerOffAttemptCase {
                description: "a sled found already off settles",
                outcome: PowerOffAtSlotOutcome::PoweredDown(
                    MgsPowerOffSuccess {
                        mgs: MGS1,
                        kind: MgsPowerOffSuccessKind::AlreadyOff,
                        prior_failures: IdOrdMap::new(),
                    },
                ),
                expected: PowerOffAttemptDecision::Advance {
                    cubby: RECORDED,
                    provenance: RECORDED_PROVENANCE,
                    success: MgsPowerOffSuccess {
                        mgs: MGS1,
                        kind: MgsPowerOffSuccessKind::AlreadyOff,
                        prior_failures: IdOrdMap::new(),
                    },
                },
            },
            PowerOffAttemptCase {
                description: "a sled not powered off waits",
                outcome: PowerOffAtSlotOutcome::NotPoweredOff {
                    failed_attempts: unreachable_at_mgs0.clone(),
                },
                expected: PowerOffAttemptDecision::Wait(
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot: RECORDED_SLOT,
                        provenance: RECORDED_PROVENANCE,
                        failed_attempts: unreachable_at_mgs0.clone(),
                    },
                ),
            },
            PowerOffAttemptCase {
                description: "another baseboard in the recorded cubby means \
                              that the request stays in the power-off state",
                outcome: PowerOffAtSlotOutcome::NotPoweredOff {
                    failed_attempts: unreachable_and_other_baseboard.clone(),
                },
                expected: PowerOffAttemptDecision::Wait(
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot: RECORDED_SLOT,
                        provenance: RECORDED_PROVENANCE,
                        failed_attempts: unreachable_and_other_baseboard,
                    },
                ),
            },
        ];

        for PowerOffAttemptCase { description, outcome, expected } in cases {
            let decision = PowerOffAttemptDecision::for_outcome(
                RECORDED,
                RECORDED_PROVENANCE,
                outcome,
            );
            assert_eq!(decision, expected, "{description}");
        }
    }

    // --- Rack-wide check ---

    const FOUND_SLOT: u16 = 5;
    const FOUND_POWER: SledPowerReading =
        SledPowerReading { mgs: MGS0, power_state: PowerState::A0 };

    struct RackCheckCase {
        description: &'static str,
        check_reason: SledExpungeRackCheckReason,
        presence: SledExpungeScanPresence,
        expected: RackCheckDecision,
    }

    #[test]
    fn test_rack_check_decision_for_check() {
        let absence = SledExpungeRackAbsence {
            mgs: MGS0,
            prior_failures: IdOrdMap::new(),
            other_baseboards: id_ord_map! {
                SledCubbyBaseboard {
                    slot: 1,
                    baseboard_id: BaseboardId {
                        part_number: "913-0000019".to_string(),
                        serial_number: "BRM42220004".to_string(),
                    },
                    prior_failures: IdOrdMap::new(),
                },
            },
        };
        let scan_read_failures = id_ord_map! {
            SledExpungeMgsReadFailure {
                mgs: MGS1,
                reason: CubbyUnidentifiedReason::SpUnreachable {
                    error: "timed out".to_string(),
                },
            },
        };
        let cubbies = SledExpungeUnidentifiedCubbies::new(id_ord_map! {
            UnidentifiedCubby {
                slot: 7,
                reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                    failed_attempts: id_ord_map! {
                        SledExpungeMgsReadFailure {
                            mgs: MGS0,
                            reason: CubbyUnidentifiedReason::MgsRequestFailed {
                                error: "connection refused".to_string(),
                            },
                        },
                    },
                },
            },
        })
        .expect("passed in a non-empty set");

        let cases = [
            RackCheckCase {
                description: "a sled absent from the rack settles",
                check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
                presence: SledExpungeScanPresence::Absent {
                    absence: absence.clone(),
                },
                expected: RackCheckDecision::Advance {
                    check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
                    absence,
                },
            },
            RackCheckCase {
                description: "unidentified cubbies wait",
                check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
                presence: SledExpungeScanPresence::Unidentified {
                    cubbies: cubbies.clone(),
                },
                expected: RackCheckDecision::Wait(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason:
                            SledExpungeRackCheckReason::AbsentAtCreation,
                        cubbies,
                    },
                ),
            },
            RackCheckCase {
                description: "a sled absent at creation and found now records \
                              its cubby",
                check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
                presence: SledExpungeScanPresence::InCubby {
                    slot: FOUND_SLOT,
                    power: FOUND_POWER,
                    scan_read_failures: scan_read_failures.clone(),
                },
                expected: RackCheckDecision::RecordCubbyAndPowerOff {
                    cubby: SledExpungeRecordedCubby {
                        slot: FOUND_SLOT,
                        source: SledExpungeSpSlotSource::FoundAfterAbsent,
                    },
                    provenance: SledExpungeCubbyProvenance::FoundAfterAbsent {
                        scan_read_failures,
                    },
                    power: FOUND_POWER,
                },
            },
        ];

        for RackCheckCase { description, check_reason, presence, expected } in
            cases
        {
            assert_eq!(
                RackCheckDecision::for_check(check_reason, presence),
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
        expected: SpReadingDecision,
    }

    #[test]
    fn test_sp_reading_decision_for_reading() {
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
                expected: SpReadingDecision::SendPowerOff,
            },
            BaseboardCase {
                description: "our baseboard in A1 is powered off",
                found: target.clone(),
                power_state: PowerState::A1,
                expected: SpReadingDecision::SendPowerOff,
            },
            BaseboardCase {
                description: "our baseboard in A2 is already off",
                found: target.clone(),
                power_state: PowerState::A2,
                expected: SpReadingDecision::AlreadyOff,
            },
            BaseboardCase {
                description: "another baseboard in A0 is left alone",
                found: other_baseboard.clone(),
                power_state: PowerState::A0,
                expected: SpReadingDecision::OtherBaseboardPresent {
                    found: other_baseboard.clone(),
                },
            },
            BaseboardCase {
                description: "another baseboard in A2 is another baseboard, \
                              not our sled already off",
                found: other_baseboard.clone(),
                power_state: PowerState::A2,
                expected: SpReadingDecision::OtherBaseboardPresent {
                    found: other_baseboard,
                },
            },
        ];

        for BaseboardCase { description, found, power_state, expected } in cases
        {
            assert_eq!(
                SpReadingDecision::for_reading(&target, found, power_state),
                expected,
                "{description}",
            );
        }
    }
}
