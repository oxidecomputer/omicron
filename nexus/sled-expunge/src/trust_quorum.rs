// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use chrono::TimeDelta;
use nexus_types::sled_expunge::SledExpungeAbortKind;
use nexus_types::trust_quorum::SledTqRemovalPreparing;
use nexus_types::trust_quorum::SledTqRemovalStatus;
use nexus_types::trust_quorum::TrustQuorumAbortKind;

/// How long a removal may stay preparing before we indicate to the operator
/// (via `last_error`) that it is stuck.
///
/// This is measured from the request's `time_created`.
pub const REMOVAL_PREPARING_ATTENTION_THRESHOLD: TimeDelta =
    TimeDelta::minutes(10);

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TqDecision {
    AdvanceToPoweringOff,
    Wait,
    Stuck(SledTqRemovalPreparing),
    Abort {
        kind: SledExpungeAbortKind,
        reason: String,
    },
    /// The removal was aborted with the `Unknown` kind.
    /// 
    /// This can only exists for rows added before sled expunge requests were
    /// introduced, so the presence of these is an invariant violation.
    AbortKindUnknown,
}

impl TqDecision {
    /// Decides what to do with a request that is waiting for Trust Quorum.
    pub fn for_status(status: SledTqRemovalStatus, age: TimeDelta) -> Self {
        match status {
            SledTqRemovalStatus::SledRemoved => {
                TqDecision::AdvanceToPoweringOff
            }
            SledTqRemovalStatus::RemovalPreparing(preparing) => {
                if age < REMOVAL_PREPARING_ATTENTION_THRESHOLD {
                    TqDecision::Wait
                } else {
                    TqDecision::Stuck(preparing)
                }
            }
            SledTqRemovalStatus::RemovalAborted { kind, reason } => {
                match kind {
                    TrustQuorumAbortKind::Operator => TqDecision::Abort {
                        kind: SledExpungeAbortKind::Operator,
                        reason,
                    },
                    TrustQuorumAbortKind::CoordinatorNotInService => {
                        TqDecision::Abort {
                            kind: SledExpungeAbortKind::CoordinatorNotInService,
                            reason,
                        }
                    }
                    TrustQuorumAbortKind::Unknown => {
                        TqDecision::AbortKindUnknown
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use omicron_uuid_kinds::RackUuid;
    use sled_hardware_types::BaseboardId;
    use std::collections::BTreeSet;
    use trust_quorum_types::types::Epoch;

    struct TqCase {
        description: &'static str,
        status: SledTqRemovalStatus,
        age: TimeDelta,
        expected: TqDecision,
    }

    #[test]
    fn test_tq_decision_for_status() {
        let preparing = SledTqRemovalPreparing {
            rack_id: RackUuid::from_u128(
                0x1b2b4c4f_42a5_4e3c_8b28_a1c1f2f3a0b1,
            ),
            epoch: Epoch(2),
            coordinator: BaseboardId {
                part_number: "913-0000019".to_string(),
                serial_number: "BRM42220001".to_string(),
            },
            min_acks: 3,
            acknowledged: BTreeSet::new(),
            unacknowledged: BTreeSet::new(),
        };
        let cases = [
            TqCase {
                description: "a removed sled advances",
                status: SledTqRemovalStatus::SledRemoved,
                age: TimeDelta::zero(),
                expected: TqDecision::AdvanceToPoweringOff,
            },
            TqCase {
                description: "a removed sled advances even past the \
                              threshold",
                status: SledTqRemovalStatus::SledRemoved,
                age: REMOVAL_PREPARING_ATTENTION_THRESHOLD,
                expected: TqDecision::AdvanceToPoweringOff,
            },
            TqCase {
                description: "an operator-aborted removal aborts with its \
                              kind and reason",
                status: SledTqRemovalStatus::RemovalAborted {
                    kind: TrustQuorumAbortKind::Operator,
                    reason: "operator gave up".to_string(),
                },
                age: TimeDelta::zero(),
                expected: TqDecision::Abort {
                    kind: SledExpungeAbortKind::Operator,
                    reason: "operator gave up".to_string(),
                },
            },
            TqCase {
                description: "a removal aborted because the coordinator is \
                              not in service aborts with its kind and reason",
                status: SledTqRemovalStatus::RemovalAborted {
                    kind: TrustQuorumAbortKind::CoordinatorNotInService,
                    reason: "coordinator gave up".to_string(),
                },
                age: TimeDelta::zero(),
                expected: TqDecision::Abort {
                    kind: SledExpungeAbortKind::CoordinatorNotInService,
                    reason: "coordinator gave up".to_string(),
                },
            },
            TqCase {
                description: "an aborted removal aborts even past the \
                              threshold",
                status: SledTqRemovalStatus::RemovalAborted {
                    kind: TrustQuorumAbortKind::CoordinatorNotInService,
                    reason: "coordinator gave up".to_string(),
                },
                age: REMOVAL_PREPARING_ATTENTION_THRESHOLD,
                expected: TqDecision::Abort {
                    kind: SledExpungeAbortKind::CoordinatorNotInService,
                    reason: "coordinator gave up".to_string(),
                },
            },
            TqCase {
                description: "a removal aborted with an unknown kind is an \
                              invariant violation",
                status: SledTqRemovalStatus::RemovalAborted {
                    kind: TrustQuorumAbortKind::Unknown,
                    reason: "aborted long ago".to_string(),
                },
                age: TimeDelta::zero(),
                expected: TqDecision::AbortKindUnknown,
            },
            TqCase {
                description: "a preparing removal one second before the \
                              threshold waits",
                status: SledTqRemovalStatus::RemovalPreparing(
                    preparing.clone(),
                ),
                age: REMOVAL_PREPARING_ATTENTION_THRESHOLD
                    - TimeDelta::seconds(1),
                expected: TqDecision::Wait,
            },
            TqCase {
                description: "a preparing removal exactly at the \
                              threshold is stuck",
                status: SledTqRemovalStatus::RemovalPreparing(
                    preparing.clone(),
                ),
                age: REMOVAL_PREPARING_ATTENTION_THRESHOLD,
                expected: TqDecision::Stuck(preparing.clone()),
            },
        ];

        for TqCase { description, status, age, expected } in cases {
            assert_eq!(
                TqDecision::for_status(status, age),
                expected,
                "{description}"
            );
        }
    }
}
