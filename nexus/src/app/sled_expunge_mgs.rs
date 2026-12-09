// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use futures::future::join_all;
use gateway_types::component::SpType;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use nexus_networking::GatewayClient;
use nexus_networking::GatewaySpError;
use nexus_networking::RackGateways;
use nexus_networking::SpReading;
use nexus_sled_expunge::RackCubbyScan;
use nexus_sled_expunge::SledCubbyIdentity;
use nexus_sled_expunge::SledCubbyIdentityEntry;
use nexus_sled_expunge::SledExpungeCubbiesToScan;
use nexus_sled_expunge::SledPowerReading;
use nexus_sled_expunge::SpReadingDecision;
use nexus_types::internal_api::background::MgsPowerOffSuccess;
use nexus_types::internal_api::background::MgsPowerOffSuccessKind;
use nexus_types::internal_api::background::SledExpungeMgsFailure;
use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
use nexus_types::inventory::PowerState;
use nexus_types::sled_expunge::CubbyUnidentifiedReason;
use nexus_types::sled_expunge::IgnitionCommandFailure;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
use nexus_types::sled_expunge::RackScanCubbyUnidentifiedReason;
use nexus_types::sled_expunge::SledExpungeMgsReadFailure;
use omicron_uuid_kinds::RackUuid;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog::info;
use slog::o;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::iter;
use tokio::sync::OnceCell;

/// Sled expunge's view of a rack's MGS instances.
#[derive(Debug)]
pub(crate) struct RackMgs {
    rack: RackGateways,
    /// Cached rack-wide cubby scan.
    cubby_scan: OnceCell<RackCubbyScan>,
}

impl RackMgs {
    pub(crate) fn new(rack: RackGateways) -> Self {
        Self { rack, cubby_scan: OnceCell::new() }
    }

    /// Powers off the sled in one cubby, trying one MGS at a time.
    ///
    /// This is a plain loop rather than nexus-mgs-updates'
    /// `MgsClients::try_all_serially`, because that function moves on to the
    /// next MGS only after a communication error and returns only the last
    /// error. Here:
    ///
    /// * Any failure from one MGS causes us to try the next one, unless that
    ///   MGS found a different baseboard in the cubby.
    /// * All errors are reported, not just the last one.
    pub(crate) async fn power_off_sled_at_slot(
        &self,
        log: &Logger,
        target: &BaseboardId,
        slot: u16,
    ) -> PowerOffAtSlotOutcome {
        let mut failed_attempts = IdOrdMap::new();
        for mgs in &self.rack.gateways {
            let result =
                check_identity_and_send_power_off(log, mgs, target, slot).await;
            let failure = match result {
                // Successfully powered off the sled, we're done here!
                Ok(kind) => {
                    return PowerOffAtSlotOutcome::PoweredDown(
                        MgsPowerOffSuccess {
                            mgs: mgs.addr,
                            kind,
                            prior_failures: failed_attempts,
                        },
                    );
                }
                Err(failure) => failure,
            };

            // If a different baseboard is found in the cubby, we don't try any
            // more MGSes, because we know for sure that our sled is not in that
            // cubby.
            let found_other_baseboard = match failure {
                MgsPowerOffFailure::OtherBaseboardPresent { found: _ } => true,
                MgsPowerOffFailure::Unidentified { reason: _ }
                | MgsPowerOffFailure::IgnitionPowerOffFailed { reason: _ } => {
                    false
                }
            };
            failed_attempts
                .insert_unique(SledExpungeMgsPowerOffFailure {
                    mgs: mgs.addr,
                    failure,
                })
                .expect("GatewaysByRack is keyed by MGS address");
            if found_other_baseboard {
                break;
            }
        }
        PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts }
    }

    /// Powers off the sled that the rack-wide scan just found in cubby `slot`,
    /// where the current power state is `power`.
    ///
    /// If `power` is `A2`, then this is a no-op.
    pub(crate) async fn power_off_found_sled(
        &self,
        log: &Logger,
        slot: u16,
        power: SledPowerReading,
    ) -> PowerOffAtSlotOutcome {
        // You might notice that this looks very similar to
        // `Self::power_off_sled_at_slot`. And it is! But because the power
        // reading is already known, this function is different enough that
        // attempting to deduplicate it further will most likely hurt
        // readability.
        //
        // Note that unlike `power_off_sled_at_slot`, during the rack-wide scan
        // we just performed, we verified that the SP is correct. So we don't
        // have to read the SP again (and so we don't have to handle the case
        // where there's a different baseboard in the cubby.)
        match power.power_state {
            PowerState::A2 => {
                info!(
                    log,
                    "not powering off sled: the rack-wide scan found it \
                     already in A2";
                    "mgs_addr" => %power.mgs,
                    "slot" => slot,
                );
                return PowerOffAtSlotOutcome::PoweredDown(
                    MgsPowerOffSuccess {
                        mgs: power.mgs,
                        kind: MgsPowerOffSuccessKind::AlreadyOff,
                        prior_failures: IdOrdMap::new(),
                    },
                );
            }
            PowerState::A0 | PowerState::A1 => {}
        }
        let mut failed_attempts = IdOrdMap::new();
        for mgs in &self.rack.gateways {
            match send_power_off(log, mgs, slot).await {
                Ok(()) => {
                    return PowerOffAtSlotOutcome::PoweredDown(
                        MgsPowerOffSuccess {
                            mgs: mgs.addr,
                            kind: MgsPowerOffSuccessKind::PoweredOff,
                            prior_failures: failed_attempts,
                        },
                    );
                }
                Err(failure) => {
                    failed_attempts
                        .insert_unique(SledExpungeMgsPowerOffFailure {
                            mgs: mgs.addr,
                            failure,
                        })
                        .expect("GatewaysByRack is keyed by MGS address");
                }
            }
        }
        PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts }
    }

    /// Performs or returns a cached cubby scan.
    pub(crate) async fn get_or_scan_cubbies(
        &self,
        log: &Logger,
    ) -> &RackCubbyScan {
        // Note that this does negative caching of the failure if this fails.
        // This cache is within the scope of a single background task
        // activation.
        self.cubby_scan.get_or_init(|| self.scan_cubbies(log)).await
    }

    /// Scans the rack's sled cubbies, and returns information about baseboard
    /// identities and power states.
    async fn scan_cubbies(&self, log: &Logger) -> RackCubbyScan {
        let log = &log.new(o!("rack_id" => self.rack.rack_id.to_string()));
        let mut failed_attempts = IdOrdMap::new();
        for mgs in &self.rack.gateways {
            // We only look at results from a single MGS instance. This has a
            // gap -- if the corresponding switch's link to a cubby is broken, a
            // running sled there looks absent and is treated as absent. We
            // could check the other MGS as well but that adds a lot of
            // complexity that probably isn't worth it.
            //
            // In the future, if one MGS says some Ignition targets are absent,
            // maybe we could query the second MGS as well to double-check that.
            // It doesn't seem worth it for now.
            let ignition = match mgs.ignition_list().await {
                Ok(ignition) => ignition,
                Err(error) => {
                    let error = InlineErrorChain::new(&error).to_string();
                    warn!(
                        log,
                        "failed to fetch the rack's ignition state";
                        "mgs_addr" => %mgs.addr,
                        "error" => &error,
                    );
                    failed_attempts
                        .insert_unique(SledExpungeMgsFailure {
                            mgs: mgs.addr,
                            error,
                        })
                        .expect("GatewaysByRack is keyed by MGS address");
                    continue;
                }
            };
            info!(
                log,
                "fetched the rack's ignition state";
                "mgs_addr" => %mgs.addr,
            );
            let to_scan = SledExpungeCubbiesToScan::new(&ignition);
            return self
                .identify_cubbies(log, mgs, failed_attempts, to_scan)
                .await;
        }
        RackCubbyScan::IgnitionUnavailable { failed_attempts }
    }

    /// Identifies the baseboards in the requested list of cubbies.
    async fn identify_cubbies(
        &self,
        log: &Logger,
        listing_mgs: &GatewayClient,
        prior_failures: IdOrdMap<SledExpungeMgsFailure>,
        to_scan: SledExpungeCubbiesToScan,
    ) -> RackCubbyScan {
        // We scan all cubbies in parallel since there are at most 32 cubbies in
        // a rack.
        let identified = join_all(
            to_scan
                .slots_to_read()
                .iter()
                .map(|slot| self.identify_cubby(log, listing_mgs, *slot)),
        )
        .await;
        let mut identities = to_scan.into_not_sleds();
        for entry in identified {
            identities.insert_unique(entry).expect(
                "SledExpungeCubbiesToScan puts each cubby in one of its \
                 two sets",
            );
        }
        RackCubbyScan::Completed {
            mgs: listing_mgs.addr,
            prior_failures,
            identities,
        }
    }

    /// Identifies the baseboard in a single cubby.
    async fn identify_cubby(
        &self,
        log: &Logger,
        listing_mgs: &GatewayClient,
        slot: u16,
    ) -> SledCubbyIdentityEntry {
        // Try the MGS from which we were able to list the cubbies first, since
        // it is probably more reliable than any others.
        let in_order = iter::once(listing_mgs).chain(
            self.rack
                .gateways
                .iter()
                .filter(|mgs| mgs.addr != listing_mgs.addr),
        );
        let mut failed_attempts = IdOrdMap::new();
        for mgs in in_order {
            match read_sled_cubby(log, mgs, slot).await {
                Ok(reading) => {
                    return SledCubbyIdentityEntry {
                        slot,
                        identity: SledCubbyIdentity::Known {
                            baseboard_id: reading.baseboard_id,
                            power: SledPowerReading {
                                mgs: mgs.addr,
                                power_state: reading.power_state,
                            },
                            prior_failures: failed_attempts,
                        },
                    };
                }
                Err(reason) => {
                    failed_attempts
                        .insert_unique(SledExpungeMgsReadFailure {
                            mgs: mgs.addr,
                            reason,
                        })
                        .expect("GatewaysByRack is keyed by MGS address");
                }
            }
        }
        SledCubbyIdentityEntry {
            slot,
            identity: SledCubbyIdentity::Unidentified(
                RackScanCubbyUnidentifiedReason::ReadFailed { failed_attempts },
            ),
        }
    }
}

impl IdOrdItem for RackMgs {
    type Key<'a> = RackUuid;

    fn key(&self) -> Self::Key<'_> {
        self.rack.rack_id
    }

    id_upcast!();
}

/// Attempts to power off a sled through a single gateway client.
///
/// Returns:
///
/// * `Ok` if the sled is now off, either because we sent it an Ignition
///   power-off or because it was already in A2
/// * `MgsPowerOffFailure` if the sled was not successfully determined
///   to be powered off.
async fn check_identity_and_send_power_off(
    log: &Logger,
    mgs: &GatewayClient,
    target: &BaseboardId,
    slot: u16,
) -> Result<MgsPowerOffSuccessKind, MgsPowerOffFailure> {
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
    let reading = read_sled_cubby(log, mgs, slot)
        .await
        .map_err(|reason| MgsPowerOffFailure::Unidentified { reason })?;

    let decision = SpReadingDecision::for_reading(
        target,
        reading.baseboard_id,
        reading.power_state,
    );
    match decision {
        SpReadingDecision::SendPowerOff => {
            send_power_off(log, mgs, slot).await?;
            Ok(MgsPowerOffSuccessKind::PoweredOff)
        }
        SpReadingDecision::AlreadyOff => {
            info!(
                log,
                "not powering off sled: it is already in A2";
                "mgs_addr" => %mgs.addr,
                "slot" => slot,
                "target" => %target,
            );
            Ok(MgsPowerOffSuccessKind::AlreadyOff)
        }
        SpReadingDecision::OtherBaseboardPresent { found } => {
            warn!(
                log,
                "not powering off sled: found a sled with a different \
                 baseboard in this cubby";
                "mgs_addr" => %mgs.addr,
                "slot" => slot,
                "target" => %target,
                "found" => %found,
            );
            Err(MgsPowerOffFailure::OtherBaseboardPresent { found })
        }
    }
}

/// Requests that the sled in the provided cubby be powered off via Ignition,
/// logging the result.
async fn send_power_off(
    log: &Logger,
    mgs: &GatewayClient,
    slot: u16,
) -> Result<(), MgsPowerOffFailure> {
    mgs.ignition_power_off(SpType::Sled, slot).await.map_err(|error| {
        warn!(
            log,
            "failed to power off sled through ignition";
            "mgs_addr" => %mgs.addr,
            "slot" => slot,
            "error" => %InlineErrorChain::new(&error),
        );
        MgsPowerOffFailure::IgnitionPowerOffFailed {
            reason: IgnitionCommandFailure::from(&error),
        }
    })?;
    info!(
        log,
        "powered off sled through ignition";
        "mgs_addr" => %mgs.addr,
        "slot" => slot,
    );
    Ok(())
}

/// Reads the baseboard in sled cubby `slot`.
async fn read_sled_cubby(
    log: &Logger,
    mgs: &GatewayClient,
    slot: u16,
) -> Result<SpReading, CubbyUnidentifiedReason> {
    mgs.read_sp(SpType::Sled, slot).await.map_err(|error| {
        match &error {
            // An unreachable SP is logged at `info`, not `warn`, because it is
            // expected while expunging. Once ignition powers a sled off, its SP
            // stops answering, so in a later attempt we'd see it as
            // unreachable.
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
        CubbyUnidentifiedReason::from(&error)
    })
}
