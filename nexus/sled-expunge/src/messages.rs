// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::trust_quorum::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
use nexus_types::internal_api::background::SledExpungePowerOffWait;
use nexus_types::internal_api::background::SledExpungeRackCheckReason;
use nexus_types::sled_expunge::CubbyUnidentifiedReason;
use nexus_types::sled_expunge::IgnitionCommandFailure;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use nexus_types::sled_expunge::SledExpungePowerOff;
use nexus_types::trust_quorum::SledTqRemovalPreparing;
use std::collections::BTreeSet;
use std::fmt;
use trust_quorum_types::types::Epoch;

#[derive(Clone, Debug)]
pub enum NeedsAttention {
    TqRemovalStuckPreparing(SledTqRemovalPreparing),
    PowerOff(SledExpungePowerOffWait),
}

/// Displays the operator-facing `last_error` text for this reason.
impl fmt::Display for NeedsAttention {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NeedsAttention::TqRemovalStuckPreparing(preparing) => {
                let SledTqRemovalPreparing {
                    rack_id,
                    epoch: tq_epoch,
                    coordinator,
                    min_acks,
                    acknowledged,
                    unacknowledged,
                } = preparing;
                write!(
                    f,
                    "The rack membership change that removes this sled \
                     (version {tq_epoch}) has stayed preparing for more than \
                     {} minutes. It needs {min_acks} acknowledgements to \
                     commit, and has {} so far.",
                    REMOVAL_PREPARING_ATTENTION_THRESHOLD.num_minutes(),
                    acknowledged.len(),
                )?;
                if !unacknowledged.is_empty() {
                    write!(f, " These members have not acknowledged it:")?;
                    let mut sep = " ";
                    for member in unacknowledged {
                        write!(f, "{sep}{member}")?;
                        sep = ", ";
                    }
                    write!(f, ".")?;
                }
                write!(
                    f,
                    " The change's coordinator is {coordinator}. To give up \
                     on this change, abort version {tq_epoch} for rack \
                     {rack_id} with rack_membership_abort, and then submit a \
                     new expunge request for this sled."
                )
            }
            NeedsAttention::PowerOff(wait) => write_power_off_wait(f, wait),
        }
    }
}

/// Why a request was moved to the `invariant_violation` state.
#[derive(Clone, Copy, Debug)]
pub enum InvariantViolationReason {
    TqRemovalConfigMissing {
        tq_epoch: Epoch,
    },
    /// The removal was aborted, but trust quorum recorded the
    /// `Prehistoric` abort kind.
    ///
    /// Only configurations aborted before sled expunge requests were added can
    /// have the `Prehistoric` kind.
    TqRemovalAbortKindPrehistoric {
        tq_epoch: Epoch,
    },
    /// The removal was aborted because the sled coordinating
    /// it was no longer in service. This cannot happen through supported
    /// mechanisms, because:
    ///
    /// * The coordinator is chosen from in-service sleds.
    /// * Trust Quorum has an expunge gate which bans expunging members of the
    ///   latest configuration. (In other words, the sled must be removed from
    ///   TQ before it is expunged.)
    TqRemovalAbortKindCoordinatorNotInService {
        tq_epoch: Epoch,
    },
    /// The sled had already been expunged outside this request.
    ///
    /// We expunge the sled and progress past this state in the same
    /// transaction, so it's not possible for the sled expunge state machine
    /// itself to cause this. This necessarily indicates, say, a backdoor sled
    /// expunge via omdb.
    SledAlreadyExpunged {
        tq_epoch: Epoch,
        /// The result of the request's power-off step.
        ///
        /// This message is reported to the operator.
        power_off: SledExpungePowerOff,
    },
}

/// Displays the operator-facing `stop_reason` text for this reason.
impl fmt::Display for InvariantViolationReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InvariantViolationReason::TqRemovalConfigMissing { tq_epoch } => {
                write!(
                    f,
                    "This request's rack membership change (version {tq_epoch}) \
                     could not be found, so the sled was not expunged. \
                     Contact Oxide support."
                )
            }
            InvariantViolationReason::TqRemovalAbortKindPrehistoric {
                tq_epoch,
            } => {
                write!(
                    f,
                    "This request's rack membership change (version {tq_epoch}) \
                     was aborted, but the system could not determine how it \
                     was aborted. The sled was not expunged. Contact Oxide \
                     support."
                )
            }
            InvariantViolationReason::TqRemovalAbortKindCoordinatorNotInService {
                tq_epoch,
            } => {
                write!(
                    f,
                    "This request's rack membership change (version {tq_epoch}) \
                     was aborted because the sled coordinating it was no \
                     longer in service. This should not be possible through \
                     operator-supported mechanisms. The sled was not expunged. \
                     Contact Oxide support."
                )
            }
            InvariantViolationReason::SledAlreadyExpunged {
                tq_epoch,
                power_off,
            } => {
                let power_off_text = match power_off {
                    SledExpungePowerOff::PoweredOff { cubby: _ } => {
                        "The sled had been powered off."
                    }
                    SledExpungePowerOff::AlreadyOff { cubby: _ } => {
                        "The sled had been found already powered off."
                    }
                    SledExpungePowerOff::NotFound { last_known_cubby: _ } => {
                        "The sled had not been found powered on anywhere in \
                         the rack (it may already be powered off)."
                    }
                };
                write!(
                    f,
                    "The sled was expunged outside this request while the \
                     request was in progress (rack membership version \
                     {tq_epoch}), so it was not expunged by this request. \
                     {power_off_text} Contact Oxide support."
                )
            }
        }
    }
}

const KEEPS_RETRYING: &str = "The system will keep retrying.";

fn write_power_off_wait(
    f: &mut fmt::Formatter<'_>,
    wait: &SledExpungePowerOffWait,
) -> fmt::Result {
    match wait {
        SledExpungePowerOffWait::NoMgs => {
            // TODO: better wording?
            write!(
                f,
                "All management gateways for the rack this sled is in were \
                 unreachable, so it could not be powered off. \
                 {KEEPS_RETRYING}"
            )
        }
        SledExpungePowerOffWait::NotPoweredOff {
            slot: _,
            provenance: _,
            failed_attempts,
        } => {
            // Dedup operator-facing failure text from each MGS. The goal is to
            // find a balance between being informative to the operator and not
            // overwhelming them with too much detail (so e.g. we don't provide
            // MGS addresses). But it means that if both MGSes are down in the
            // same way, we'd produce the same message twice, which is
            // unhelpful.
            //
            // omdb still shows each failure individually, though.
            //
            // (We should feel free to iterate on this and other operator-facing
            // messages.)
            let failures: BTreeSet<_> = failed_attempts
                .iter()
                .map(|attempt| power_off_failure_text(&attempt.failure))
                .collect();
            write!(f, "The sled could not be powered off (")?;
            let mut sep = "";
            for failure in failures {
                write!(f, "{sep}{failure}")?;
                sep = "; ";
            }
            write!(f, "). {KEEPS_RETRYING}")
        }
        SledExpungePowerOffWait::IgnitionUnavailable {
            check_reason,
            failed_attempts: _,
        } => {
            write_rack_check_reason(f, check_reason)?;
            write!(
                f,
                ": neither management gateway could read the rack's Ignition \
                 state. {KEEPS_RETRYING}"
            )
        }
        SledExpungePowerOffWait::CubbiesUnidentified {
            check_reason,
            cubbies,
        } => {
            write_rack_check_reason(f, check_reason)?;
            // cubbies is a non-empty set (cubbies.len() is a NonZeroUsize), so
            // we don't need to handle the case with zero cubbies.
            if cubbies.len().get() == 1 {
                f.write_str(": the baseboard of the sled in cubby ")?;
            } else {
                f.write_str(": the baseboards of the sleds in cubbies ")?;
            }
            let mut sep = "";
            for cubby in cubbies.iter() {
                write!(f, "{sep}{}", cubby.slot)?;
                sep = ", ";
            }
            if cubbies.len().get() == 1 {
                f.write_str(
                    " could not be identified, so the expunged sled may still \
                     be running in that cubby.",
                )?;
            } else {
                f.write_str(
                    " could not be identified, so the expunged sled may still \
                     be running in one of those cubbies.",
                )?;
            }
            write!(f, " {KEEPS_RETRYING}")
        }
    }
}

fn power_off_failure_text(failure: &MgsPowerOffFailure) -> &'static str {
    match failure {
        MgsPowerOffFailure::Unidentified {
            reason: CubbyUnidentifiedReason::MgsRequestFailed { error: _ },
        } => "a request to a management gateway for the sled's state failed",
        MgsPowerOffFailure::Unidentified {
            reason: CubbyUnidentifiedReason::SpUnreachable { error: _ },
        } => {
            "a management gateway could not reach the sled's service processor"
        }
        MgsPowerOffFailure::OtherBaseboardPresent { found: _ } => {
            "another baseboard was found in the cubby"
        }
        MgsPowerOffFailure::IgnitionPowerOffFailed {
            reason: IgnitionCommandFailure::MgsRequestFailed { error: _ },
        } => "a request to a management gateway to power off the sled failed",
        MgsPowerOffFailure::IgnitionPowerOffFailed {
            reason: IgnitionCommandFailure::SwitchSpRequestFailed { error: _ },
        } => "a management gateway did not confirm the power-off",
    }
}

fn write_rack_check_reason(
    f: &mut fmt::Formatter<'_>,
    check_reason: &SledExpungeRackCheckReason,
) -> fmt::Result {
    match check_reason {
        SledExpungeRackCheckReason::AbsentAtCreation => f.write_str(
            "This sled was not found when the request was created, and the \
             system cannot yet confirm that it is gone",
        ),
        SledExpungeRackCheckReason::NotSeenInRecordedCubby {
            slot,
            source: _,
            failed_attempts: _,
        } => write!(
            f,
            "This sled was not found in cubby {slot}, where it was last known \
             to be, and the system cannot yet confirm that it is gone from the \
             rack"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_types::ignition::SpIgnitionSystemType;
    use iddqd::id_ord_map;
    use nexus_types::internal_api::background::SledExpungeCubbyProvenance;
    use nexus_types::internal_api::background::SledExpungeMgsFailure;
    use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
    use nexus_types::sled_expunge::RackScanCubbyUnidentifiedReason;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeMgsReadFailure;
    use nexus_types::sled_expunge::SledExpungeRecordedCubby;
    use nexus_types::sled_expunge::SledExpungeSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
    use nexus_types::sled_expunge::UnidentifiedCubby;
    use omicron_uuid_kinds::RackUuid;
    use sled_hardware_types::BaseboardId;
    use std::net::Ipv6Addr;
    use std::net::SocketAddrV6;
    use swrite::SWrite;
    use swrite::swriteln;

    #[test]
    fn test_sled_expunge_messages() {
        let rack_id =
            RackUuid::from_u128(0x1b2b4c4f_42a5_4e3c_8b28_a1c1f2f3a0b1);
        let tq_epoch = Epoch(2);
        let baseboard1 = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220001".to_string(),
        };
        let baseboard2 = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220002".to_string(),
        };
        let baseboard3 = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220003".to_string(),
        };
        let power_off_unconfirmed =
            MgsPowerOffFailure::IgnitionPowerOffFailed {
                reason: IgnitionCommandFailure::SwitchSpRequestFailed {
                    error: "error".to_string(),
                },
            };
        let power_off_request_failed =
            MgsPowerOffFailure::IgnitionPowerOffFailed {
                reason: IgnitionCommandFailure::MgsRequestFailed {
                    error: "error".to_string(),
                },
            };
        let mgs = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 1, 0, 0);
        let attention = [
            (
                "a removal that some members have not acknowledged",
                NeedsAttention::TqRemovalStuckPreparing(
                    SledTqRemovalPreparing {
                        rack_id,
                        epoch: tq_epoch,
                        coordinator: baseboard1.clone(),
                        min_acks: 3,
                        acknowledged: BTreeSet::from([baseboard1.clone()]),
                        unacknowledged: BTreeSet::from([
                            baseboard2.clone(),
                            baseboard3.clone(),
                        ]),
                    },
                ),
            ),
            (
                "a removal that every member has acknowledged",
                NeedsAttention::TqRemovalStuckPreparing(
                    SledTqRemovalPreparing {
                        rack_id,
                        epoch: tq_epoch,
                        coordinator: baseboard1.clone(),
                        min_acks: 3,
                        acknowledged: BTreeSet::from([
                            baseboard1, baseboard2, baseboard3,
                        ]),
                        unacknowledged: BTreeSet::new(),
                    },
                ),
            ),
            (
                "a power-off with no MGS for the rack",
                NeedsAttention::PowerOff(SledExpungePowerOffWait::NoMgs),
            ),
            (
                "a power-off that failed in every way, with repeats",
                NeedsAttention::PowerOff(
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot: 3,
                        provenance: SledExpungeCubbyProvenance::Recorded {
                            source: SledExpungeSpSlotSource::AtCreation(
                                SledExpungeCreationSpSlotSource::Inventory,
                            ),
                        },
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsPowerOffFailure {
                                mgs,
                                failure: power_off_unconfirmed.clone(),
                            },
                            SledExpungeMgsPowerOffFailure {
                                mgs: SocketAddrV6::new(
                                    Ipv6Addr::LOCALHOST, 2, 0, 0,
                                ),
                                failure: MgsPowerOffFailure::Unidentified {
                                    reason:
                                        CubbyUnidentifiedReason::MgsRequestFailed {
                                            error: "error".to_string(),
                                        },
                                },
                            },
                            SledExpungeMgsPowerOffFailure {
                                mgs: SocketAddrV6::new(
                                    Ipv6Addr::LOCALHOST, 3, 0, 0,
                                ),
                                failure: power_off_unconfirmed.clone(),
                            },
                            SledExpungeMgsPowerOffFailure {
                                mgs: SocketAddrV6::new(
                                    Ipv6Addr::LOCALHOST, 4, 0, 0,
                                ),
                                failure:
                                    MgsPowerOffFailure::OtherBaseboardPresent {
                                        found: BaseboardId {
                                            part_number: "913-0000019"
                                                .to_string(),
                                            serial_number: "BRM42220004"
                                                .to_string(),
                                        },
                                    },
                            },
                            SledExpungeMgsPowerOffFailure {
                                mgs: SocketAddrV6::new(
                                    Ipv6Addr::LOCALHOST, 5, 0, 0,
                                ),
                                failure: MgsPowerOffFailure::Unidentified {
                                    reason: CubbyUnidentifiedReason::SpUnreachable {
                                        error: "error".to_string(),
                                    },
                                },
                            },
                            SledExpungeMgsPowerOffFailure {
                                mgs: SocketAddrV6::new(
                                    Ipv6Addr::LOCALHOST, 6, 0, 0,
                                ),
                                failure: power_off_request_failed,
                            },
                        },
                    },
                ),
            ),
            (
                "a sled absent at creation, and the Ignition list could not be \
                 obtained",
                NeedsAttention::PowerOff(
                    SledExpungePowerOffWait::IgnitionUnavailable {
                        check_reason:
                            SledExpungeRackCheckReason::AbsentAtCreation,
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsFailure {
                                mgs,
                                error: "error".to_string(),
                            },
                        },
                    },
                ),
            ),
            (
                "a sled absent at creation, with one unidentified cubby",
                NeedsAttention::PowerOff(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason:
                            SledExpungeRackCheckReason::AbsentAtCreation,
                        cubbies: SledExpungeUnidentifiedCubbies::new(
                            id_ord_map! {
                                UnidentifiedCubby {
                                    slot: 2,
                                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                                        failed_attempts: id_ord_map! {
                                            SledExpungeMgsReadFailure {
                                                mgs,
                                                reason: CubbyUnidentifiedReason::SpUnreachable {
                                                    error: "error".to_string(),
                                                },
                                            },
                                        },
                                    },
                                },
                            },
                        )
                        .expect("passed in a non-empty set"),
                    },
                ),
            ),
            (
                "a sled absent at creation, with an unidentified cubby of each \
                 kind",
                NeedsAttention::PowerOff(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason:
                            SledExpungeRackCheckReason::AbsentAtCreation,
                        cubbies: SledExpungeUnidentifiedCubbies::new(
                            id_ord_map! {
                                UnidentifiedCubby {
                                    slot: 2,
                                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                                        failed_attempts: id_ord_map! {
                                            SledExpungeMgsReadFailure {
                                                mgs,
                                                reason: CubbyUnidentifiedReason::SpUnreachable {
                                                    error: "error".to_string(),
                                                },
                                            },
                                        },
                                    },
                                },
                                UnidentifiedCubby {
                                    slot: 5,
                                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                                        failed_attempts: id_ord_map! {
                                            SledExpungeMgsReadFailure {
                                                mgs,
                                                reason: CubbyUnidentifiedReason::MgsRequestFailed {
                                                    error: "error".to_string(),
                                                },
                                            },
                                        },
                                    },
                                },
                                UnidentifiedCubby {
                                    slot: 9,
                                    reason: RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                                        system_type: SpIgnitionSystemType::Sidecar,
                                    },
                                },
                            },
                        )
                        .expect("passed in a non-empty set"),
                    },
                ),
            ),
            (
                "a sled not seen in its recorded cubby, with one unidentified cubby",
                NeedsAttention::PowerOff(
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason:
                            SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                                slot: 3,
                                source: SledExpungeSpSlotSource::AtCreation(
                                    SledExpungeCreationSpSlotSource::Inventory,
                                ),
                                failed_attempts: id_ord_map! {
                                    SledExpungeMgsPowerOffFailure {
                                        mgs,
                                        failure:
                                            MgsPowerOffFailure::OtherBaseboardPresent {
                                                found: BaseboardId {
                                                    part_number: "913-0000019"
                                                        .to_string(),
                                                    serial_number: "BRM42220004"
                                                        .to_string(),
                                                },
                                            },
                                    },
                                },
                            },
                        cubbies: SledExpungeUnidentifiedCubbies::new(
                            id_ord_map! {
                                UnidentifiedCubby {
                                    slot: 2,
                                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                                        failed_attempts: id_ord_map! {
                                            SledExpungeMgsReadFailure {
                                                mgs,
                                                reason: CubbyUnidentifiedReason::SpUnreachable {
                                                    error: "error".to_string(),
                                                },
                                            },
                                        },
                                    },
                                },
                            },
                        )
                        .expect("passed in a non-empty set"),
                    },
                ),
            ),
        ];
        let cubby = SledExpungeRecordedCubby {
            slot: 3,
            source: SledExpungeSpSlotSource::AtCreation(
                SledExpungeCreationSpSlotSource::Inventory,
            ),
        };
        let invariant_violations = [
            (
                "a missing removal configuration",
                InvariantViolationReason::TqRemovalConfigMissing { tq_epoch },
            ),
            (
                "a removal configuration aborted with the prehistoric kind",
                InvariantViolationReason::TqRemovalAbortKindPrehistoric {
                    tq_epoch,
                },
            ),
            (
                "a removal configuration aborted because the coordinator was \
                 not in service",
                InvariantViolationReason::TqRemovalAbortKindCoordinatorNotInService {
                    tq_epoch,
                },
            ),
            (
                "a sled expunged elsewhere after Nexus powered it off",
                InvariantViolationReason::SledAlreadyExpunged {
                    tq_epoch,
                    power_off: SledExpungePowerOff::PoweredOff { cubby },
                },
            ),
            (
                "a sled expunged elsewhere after Nexus found it already off",
                InvariantViolationReason::SledAlreadyExpunged {
                    tq_epoch,
                    power_off: SledExpungePowerOff::AlreadyOff { cubby },
                },
            ),
            (
                "a sled expunged elsewhere after Nexus did not find it powered \
                 on across the rack",
                InvariantViolationReason::SledAlreadyExpunged {
                    tq_epoch,
                    power_off: SledExpungePowerOff::NotFound {
                        last_known_cubby: Some(cubby),
                    },
                },
            ),
        ];

        let mut out = String::new();
        for (description, attention) in attention {
            swriteln!(out, "{description}:");
            swriteln!(out, "  {attention}");
            swriteln!(out);
        }
        for (description, reason) in invariant_violations {
            swriteln!(out, "{description}:");
            swriteln!(out, "  {reason}");
            swriteln!(out);
        }

        expectorate::assert_contents("tests/output/messages.txt", &out);
    }
}
