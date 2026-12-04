// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::trust_quorum::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
use nexus_types::trust_quorum::SledTqRemovalPreparing;
use swrite::SWrite;
use swrite::swrite;
use trust_quorum_types::types::Epoch;

#[derive(Clone, Debug)]
pub enum NeedsAttention {
    TqRemovalStuckPreparing(SledTqRemovalPreparing),
}

impl NeedsAttention {
    /// Renders the operator-facing `last_error` text for this reason.
    pub fn render(&self) -> String {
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
                let mut text = format!(
                    "The rack membership change that removes this sled \
                     (version {tq_epoch}) has stayed preparing for more than \
                     {} minutes. It needs {min_acks} acknowledgements to \
                     commit, and has {} so far.",
                    REMOVAL_PREPARING_ATTENTION_THRESHOLD.num_minutes(),
                    acknowledged.len(),
                );
                if !unacknowledged.is_empty() {
                    swrite!(text, " These members have not acknowledged it:");
                    let mut sep = " ";
                    for member in unacknowledged {
                        swrite!(text, "{sep}{member}");
                        sep = ", ";
                    }
                    swrite!(text, ".");
                }
                swrite!(
                    text,
                    " The change's coordinator is {coordinator}. To give up \
                     on this change, abort version {tq_epoch} for rack \
                     {rack_id} with rack_membership_abort, and then submit a \
                     new expunge request for this sled."
                );
                text
            }
        }
    }
}

/// Why a request was moved to the `invariant_violation` state.
#[derive(Clone, Copy, Debug)]
pub enum InvariantViolationReason {
    TqRemovalConfigMissing { tq_epoch: Epoch },
}

impl InvariantViolationReason {
    /// Renders the operator-facing `stop_reason` text for this reason.
    pub fn render(self) -> String {
        match self {
            InvariantViolationReason::TqRemovalConfigMissing { tq_epoch } => {
                format!(
                    "This request's rack membership change (version {tq_epoch}) \
                 could not be found, so the sled was not expunged. \
                 Contact Oxide support."
                )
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
    use swrite::swriteln;

    #[test]
    fn test_sled_expunge_messages() {
        let rack_id =
            RackUuid::from_u128(0x1b2b4c4f_42a5_4e3c_8b28_a1c1f2f3a0b1);
        let tq_epoch = Epoch(2);
        let attention = [
            (
                "a removal that some members have not acknowledged",
                NeedsAttention::TqRemovalStuckPreparing(
                    SledTqRemovalPreparing {
                        rack_id,
                        epoch: tq_epoch,
                        coordinator: BaseboardId {
                            part_number: "913-0000019".to_string(),
                            serial_number: "BRM42220001".to_string(),
                        },
                        min_acks: 3,
                        acknowledged: BTreeSet::from([BaseboardId {
                            part_number: "913-0000019".to_string(),
                            serial_number: "BRM42220001".to_string(),
                        }]),
                        unacknowledged: BTreeSet::from([
                            BaseboardId {
                                part_number: "913-0000019".to_string(),
                                serial_number: "BRM42220002".to_string(),
                            },
                            BaseboardId {
                                part_number: "913-0000019".to_string(),
                                serial_number: "BRM42220003".to_string(),
                            },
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
                        coordinator: BaseboardId {
                            part_number: "913-0000019".to_string(),
                            serial_number: "BRM42220001".to_string(),
                        },
                        min_acks: 3,
                        acknowledged: BTreeSet::from([
                            BaseboardId {
                                part_number: "913-0000019".to_string(),
                                serial_number: "BRM42220001".to_string(),
                            },
                            BaseboardId {
                                part_number: "913-0000019".to_string(),
                                serial_number: "BRM42220002".to_string(),
                            },
                            BaseboardId {
                                part_number: "913-0000019".to_string(),
                                serial_number: "BRM42220003".to_string(),
                            },
                        ]),
                        unacknowledged: BTreeSet::new(),
                    },
                ),
            ),
        ];

        let mut out = String::new();
        for (description, attention) in attention {
            swriteln!(out, "{description}:");
            swriteln!(out, "  {}", attention.render());
            swriteln!(out);
        }
        swriteln!(out, "a missing removal configuration:");
        swriteln!(
            out,
            "  {}",
            InvariantViolationReason::TqRemovalConfigMissing { tq_epoch }
                .render(),
        );

        expectorate::assert_contents("tests/output/messages.txt", &out);
    }
}
