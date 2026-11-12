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
use nexus_sled_expunge::MgsPowerOffAction;
use nexus_sled_expunge::RackCubbyScan;
use nexus_sled_expunge::SledCubbyIdentity;
use nexus_sled_expunge::SledCubbyIdentityEntry;
use nexus_sled_expunge::SledExpungeCubbiesToIdentify;
use nexus_sled_expunge::SledExpungeInventoriedCubbies;
use nexus_types::internal_api::background::SledExpungeMgsFailure;
use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
use nexus_types::internal_api::background::SledPoweredDown;
use nexus_types::sled_expunge::CubbyUnidentified;
use nexus_types::sled_expunge::IgnitionCommandFailure;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
use nexus_types::sled_expunge::RackScanCubbyUnidentified;
use omicron_uuid_kinds::RackUuid;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog::info;
use slog::o;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use tokio::sync::OnceCell;

/// Sled expunge's view of a rack's MGS instances.
#[derive(Debug)]
pub(crate) struct RackMgs {
    rack: RackGateways,
    // TODO-RAINCLAUDE: The cubbies that the scan counts as identified without
    // an `sp_get`. Request creation fills this from the latest inventory
    // collection through `with_inventoried_cubbies`. The `sled_expunge` task
    // builds its `RackMgs` with `new`, so this is empty there.
    inventoried: SledExpungeInventoriedCubbies,
    // TODO-RAINCLAUDE: The rack-wide cubby scan, which runs at most once for
    // each `RackMgs`. Request creation builds a new `RackMgs` for each call.
    // The `sled_expunge` task builds one per rack for each activation, and
    // runs the scan only when a request needs it, because most activations
    // don't. Later requests in the rack get the same result, even if it is an
    // unavailable ignition list or minutes old. If the request that started
    // the scan times out, the next request starts it over.
    cubby_scan: OnceCell<RackCubbyScan>,
}

impl RackMgs {
    // TODO-RAINCLAUDE: Creates a `RackMgs` whose scan reads every cubby
    // through MGS. The `sled_expunge` task uses this, because only MGS reads
    // made after the removal reached `Committing` may decide a request's
    // outcome, and an inventory collection may be older than that.
    pub(crate) fn new(rack: RackGateways) -> Self {
        Self::with_inventoried_cubbies(
            rack,
            SledExpungeInventoriedCubbies::default(),
        )
    }

    // TODO-RAINCLAUDE: Creates a `RackMgs` whose scan counts the cubbies in
    // `inventoried` as identified without an `sp_get`. Request creation uses
    // this with the baseboards from the latest inventory collection.
    pub(crate) fn with_inventoried_cubbies(
        rack: RackGateways,
        inventoried: SledExpungeInventoriedCubbies,
    ) -> Self {
        Self { rack, inventoried, cubby_scan: OnceCell::new() }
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
        // TODO: If we fail to send a request via one MGS and were successful
        // via the second one, report the failure in
        // `SledExpungePowerCheck::PoweredDown` too and surface it in omdb.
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
            let failure = match read_sled_cubby(log, mgs, slot).await {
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
                                    SledPoweredDown::PoweredOff {
                                        mgs: mgs.addr,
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
                            SledPoweredDown::AlreadyOff { mgs: mgs.addr },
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
                Err(reason) => MgsPowerOffFailure::Unidentified { reason },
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

    // TODO-RAINCLAUDE: Returns the rack's cubby scan, running it only if this
    // `RackMgs` hasn't already (in the task, for an earlier request in the
    // same activation). In the task, `log` is the activation's logger, because
    // the scan serves every request in the rack.
    pub(crate) async fn cubby_scan(&self, log: &Logger) -> &RackCubbyScan {
        self.cubby_scan.get_or_init(|| self.scan_cubbies(log)).await
    }

    // TODO-RAINCLAUDE: Scans the rack's sled cubbies. The ignition list comes
    // from the first MGS, in discovery order, that returns a usable one,
    // because one MGS's list is enough to rule a sled out of the rack. Every
    // cubby that list says to identify is then read with an `sp_get`, unless
    // `inventoried` has its baseboard. Nothing here retries, other than by
    // failing over to the next MGS.
    //
    // TODO-RAINCLAUDE: Trusting one MGS has a known gap. Each switch reaches
    // each cubby over its own ignition link, so if this switch's link to a
    // cubby is broken, a running sled there looks absent and gets ruled out.
    // We accept that risk, since it needs a broken link and a read of that
    // switch's side of it, and requiring both switches' lists added a lot of
    // complexity.
    async fn scan_cubbies(&self, log: &Logger) -> RackCubbyScan {
        let log = &log.new(o!("rack_id" => self.rack.rack_id.to_string()));
        let mut failed_attempts = IdOrdMap::new();
        for mgs in &self.rack.gateways {
            let error = match mgs.fetch_sled_cubby_ignition(log).await {
                Ok(ignition) => {
                    match SledExpungeCubbiesToIdentify::new(&ignition) {
                        Ok(to_identify) => {
                            return self
                                .identify_cubbies(log, mgs, to_identify)
                                .await;
                        }
                        Err(error) => {
                            warn!(
                                log,
                                "MGS returned an unusable ignition list";
                                "mgs_addr" => %mgs.addr,
                                "error" => %error,
                            );
                            error.to_string()
                        }
                    }
                }
                Err(error) => error,
            };
            failed_attempts
                .insert_unique(SledExpungeMgsFailure { mgs: mgs.addr, error })
                .expect("GatewaysByRack holds each MGS address once");
        }
        RackCubbyScan::IgnitionUnavailable { failed_attempts }
    }

    // TODO-RAINCLAUDE: Identifies the baseboard in every cubby that
    // `to_identify` says to read, which came from `listing_mgs`'s ignition
    // list. All of the cubbies are read at once, which is fine because a rack
    // has at most 32 sled cubbies.
    async fn identify_cubbies(
        &self,
        log: &Logger,
        listing_mgs: &GatewayClient,
        to_identify: SledExpungeCubbiesToIdentify,
    ) -> RackCubbyScan {
        let identified = join_all(
            to_identify
                .to_read()
                .iter()
                .map(|slot| self.identify_cubby(log, listing_mgs, *slot)),
        )
        .await;
        let mut identities = to_identify.into_unidentifiable();
        for entry in identified {
            identities.insert_unique(entry).expect(
                "SledExpungeCubbiesToIdentify puts each cubby in one of its \
                 two sets",
            );
        }
        RackCubbyScan::Scanned { mgs: listing_mgs.addr, identities }
    }

    // TODO-RAINCLAUDE: Identifies the baseboard in one sled cubby. If
    // `inventoried` has the cubby's baseboard, that baseboard is the answer,
    // and no MGS is asked. Otherwise, each MGS is asked in turn, starting with
    // `listing_mgs`, until one reads a baseboard there. A baseboard read
    // through any MGS is conclusive. If no MGS reads one, only `listing_mgs`'s
    // reason is kept, because `SledCubbyIdentity::Unidentified` carries a
    // single reason. Each failure is logged in `read_sled_cubby`.
    async fn identify_cubby(
        &self,
        log: &Logger,
        listing_mgs: &GatewayClient,
        slot: u16,
    ) -> SledCubbyIdentityEntry {
        // TODO-RAINCLAUDE: Without this lookup, an inventoried SP that has
        // since stopped answering would make creation return a 409.
        if let Some(baseboard) = self.inventoried.get(slot) {
            return SledCubbyIdentityEntry {
                slot,
                identity: SledCubbyIdentity::Known(baseboard.clone()),
            };
        }
        // TODO-RAINCLAUDE: The MGS that returned the ignition list is tried
        // first, because the MGSes before it in discovery order just failed.
        // If one of them is hung, trying it again would make every cubby wait
        // on it, and would report its failure instead of a useful reason.
        let reason = match read_sled_cubby(log, listing_mgs, slot).await {
            Ok(reading) => {
                return SledCubbyIdentityEntry {
                    slot,
                    identity: SledCubbyIdentity::Known(reading.baseboard_id),
                };
            }
            Err(reason) => reason,
        };
        for mgs in
            self.rack.gateways.iter().filter(|mgs| mgs.addr != listing_mgs.addr)
        {
            if let Ok(reading) = read_sled_cubby(log, mgs, slot).await {
                return SledCubbyIdentityEntry {
                    slot,
                    identity: SledCubbyIdentity::Known(reading.baseboard_id),
                };
            }
        }
        SledCubbyIdentityEntry {
            slot,
            identity: SledCubbyIdentity::Unidentified(
                RackScanCubbyUnidentified::ReadFailed { reason },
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

// TODO-RAINCLAUDE: Reads the baseboard in sled cubby `slot` through `mgs`,
// logging a failure. An unreachable SP is logged at `info`, because a sled
// that is powered off (often by us) is expected while expunging.
async fn read_sled_cubby(
    log: &Logger,
    mgs: &GatewayClient,
    slot: u16,
) -> Result<SpReading, CubbyUnidentified> {
    mgs.read_sp(SpType::Sled, slot).await.map_err(|error| {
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
        CubbyUnidentified::from(&error)
    })
}
