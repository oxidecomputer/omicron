// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_types::component::SpType;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use nexus_networking::GatewaySpError;
use nexus_networking::RackGateways;
use nexus_sled_expunge::MgsPowerOffAction;
use nexus_types::internal_api::background::MgsPowerOffSuccess;
use nexus_types::internal_api::background::MgsPowerOffSuccessKind;
use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
use nexus_types::sled_expunge::CubbyUnidentified;
use nexus_types::sled_expunge::IgnitionCommandFailure;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
use omicron_uuid_kinds::RackUuid;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog::info;
use slog::warn;
use slog_error_chain::InlineErrorChain;

/// Sled expunge's view of a rack's MGS instances.
#[derive(Debug)]
pub(crate) struct RackMgs {
    rack: RackGateways,
}

impl RackMgs {
    pub(crate) fn new(rack: RackGateways) -> Self {
        Self { rack }
    }

    /// Powers off the sled in one cubby, trying one MGS at a time.
    ///
    /// This is a plain loop rather than nexus-mgs-updates'
    /// `MgsClients::try_all_serially`, because that function moves on to the
    /// next MGS only after a communication error and returns only the last
    /// error. Here:
    ///
    /// * Any failure from one MGS causes us to try the next one.
    /// * All errors are reported, not just the last one.
    pub(crate) async fn power_off_sled_at_slot(
        &self,
        log: &Logger,
        target: &BaseboardId,
        slot: u16,
    ) -> PowerOffAtSlotOutcome {
        let mut failed_attempts = IdOrdMap::new();
        for mgs in &self.rack.gateways {
            // We read the cubby's full `BaseboardId` again right before the
            // power-off, because the sled may have been moved or replaced since
            // its cubby was recorded or found.
            //
            // A sled can still potentially be swapped in the narrow race
            // between this read and the power-off -- whatever baseboard is in
            // the cubby by then would be powered off. We accept that race,
            // because moving a sled inherently involves cutting its power
            // anyway, and at this point the trust quorum reconfiguration that
            // removes the sled is past `Preparing`.
            let failure = match mgs.read_sp(SpType::Sled, slot).await {
                Ok(baseboard) => match MgsPowerOffAction::for_baseboard(
                    target,
                    baseboard.baseboard_id,
                    baseboard.power_state,
                ) {
                    MgsPowerOffAction::SendPowerOff => {
                        let result =
                            mgs.ignition_power_off(SpType::Sled, slot).await;
                        match result {
                            Ok(()) => {
                                info!(
                                    log,
                                    "powered off sled through ignition";
                                    "mgs_addr" => %mgs.addr,
                                    "slot" => slot,
                                );
                                return PowerOffAtSlotOutcome::PoweredDown(
                                    MgsPowerOffSuccess {
                                        mgs: mgs.addr,
                                        kind:
                                            MgsPowerOffSuccessKind::PoweredOff,
                                        prior_failures: failed_attempts,
                                    },
                                );
                            }
                            Err(error) => {
                                warn!(
                                    log,
                                    "failed to power off sled through ignition";
                                    "mgs_addr" => %mgs.addr,
                                    "slot" => slot,
                                    "error" => %InlineErrorChain::new(&error),
                                );
                                MgsPowerOffFailure::IgnitionPowerOffFailed {
                                    reason: IgnitionCommandFailure::from(
                                        &error,
                                    ),
                                }
                            }
                        }
                    }
                    MgsPowerOffAction::AlreadyOff => {
                        info!(
                            log,
                            "not powering off sled: it is already in A2";
                            "mgs_addr" => %mgs.addr,
                            "slot" => slot,
                            "target" => %target,
                        );
                        return PowerOffAtSlotOutcome::PoweredDown(
                            MgsPowerOffSuccess {
                                mgs: mgs.addr,
                                kind: MgsPowerOffSuccessKind::AlreadyOff,
                                prior_failures: failed_attempts,
                            },
                        );
                    }
                    MgsPowerOffAction::OtherBaseboardPresent { found } => {
                        warn!(
                            log,
                            "not powering off sled: its cubby holds another \
                             baseboard";
                            "mgs_addr" => %mgs.addr,
                            "slot" => slot,
                            "target" => %target,
                            "found" => %found,
                        );
                        // Positive evidence of a different baseboard in the
                        // cubby ends the attempt, because we know for sure that
                        // our sled is not in that cubby.
                        failed_attempts
                            .insert_unique(SledExpungeMgsPowerOffFailure {
                                mgs: mgs.addr,
                                failure:
                                    MgsPowerOffFailure::OtherBaseboardPresent {
                                        found,
                                    },
                            })
                            .expect(
                                "GatewaysByRack holds each MGS address once",
                            );
                        return PowerOffAtSlotOutcome::NotPoweredOff {
                            failed_attempts,
                        };
                    }
                },
                Err(error) => {
                    match &error {
                        GatewaySpError::SpUnreachable(_) => info!(
                            log,
                            "MGS could not reach the sled's SP";
                            "mgs_addr" => %mgs.addr,
                            "slot" => slot,
                            "error" => %InlineErrorChain::new(&error),
                        ),
                        GatewaySpError::MgsRequestFailed(_) => warn!(
                            log,
                            "reading the sled's SP state through MGS failed";
                            "mgs_addr" => %mgs.addr,
                            "slot" => slot,
                            "error" => %InlineErrorChain::new(&error),
                        ),
                    }
                    MgsPowerOffFailure::Unidentified {
                        reason: CubbyUnidentified::from(&error),
                    }
                }
            };
            failed_attempts
                .insert_unique(SledExpungeMgsPowerOffFailure {
                    mgs: mgs.addr,
                    failure,
                })
                .expect("GatewaysByRack holds each MGS address once");
        }
        PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts }
    }
}

impl IdOrdItem for RackMgs {
    type Key<'a> = RackUuid;

    fn key(&self) -> Self::Key<'_> {
        self.rack.rack_id
    }

    id_upcast!();
}
