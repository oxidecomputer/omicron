// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The background task that drives operator-requested sled expunges.
//!
//! For more information, see RFD 747.

use crate::app::background::Activator;
use crate::app::background::BackgroundTask;
use chrono::DateTime;
use chrono::Utc;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::future::join_all;
use futures::stream;
use gateway_types::component::SpType;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use internal_dns_resolver::Resolver;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::SledExpungeRequestCompleteOutcome;
use nexus_db_queries::db::datastore::SledExpungeRequestUpdateOutcome;
use nexus_db_queries::db::datastore::SledTqRemovalStatusOutcome;
use nexus_networking::GatewayClient;
use nexus_networking::GatewaySpError;
use nexus_networking::GatewaysByRack;
use nexus_networking::RackGateways;
use nexus_networking::SpReading;
use nexus_networking::UnknownGateway;
use nexus_sled_expunge::AtRecordedCubby;
use nexus_sled_expunge::InvariantViolationReason;
use nexus_sled_expunge::MgsPowerOffAction;
use nexus_sled_expunge::NeedsAttention;
use nexus_sled_expunge::PresenceDecision;
use nexus_sled_expunge::RackCubbyScan;
use nexus_sled_expunge::SledCubbyIdentity;
use nexus_sled_expunge::SledCubbyIdentityEntry;
use nexus_sled_expunge::SledExpungeCubbiesToIdentify;
use nexus_sled_expunge::SledExpungeLivePresence;
use nexus_sled_expunge::TqDecision;
use nexus_types::internal_api::background::SledExpungeCubbyLocated;
use nexus_types::internal_api::background::SledExpungeMgsDiscovery;
use nexus_types::internal_api::background::SledExpungeMgsFailure;
use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
use nexus_types::internal_api::background::SledExpungePowerCheck;
use nexus_types::internal_api::background::SledExpungePowerOffWait;
use nexus_types::internal_api::background::SledExpungeRequestActivity;
use nexus_types::internal_api::background::SledExpungeRequestStatus;
use nexus_types::internal_api::background::SledExpungeSearch;
use nexus_types::internal_api::background::SledExpungeStatus;
use nexus_types::internal_api::background::SledExpungeTaskOperation;
use nexus_types::internal_api::background::SledPoweredDown;
use nexus_types::sled_expunge::CubbyUnidentified;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
use nexus_types::sled_expunge::RackScanCubbyUnidentified;
use nexus_types::sled_expunge::SledExpungePowerOff;
use nexus_types::sled_expunge::SledExpungePowerOffOutcome;
use nexus_types::sled_expunge::SledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeRequestState;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use omicron_common::api::external::Error;
use omicron_common::now_db_precision;
use omicron_uuid_kinds::RackUuid;
use serde_json::json;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog::debug;
use slog::error;
use slog::info;
use slog::o;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Maximum concurrency for requests driven at once.
const MAX_CONCURRENT_REQUESTS: usize = 16;

/// Timeout for the power-off pass of a single request.
///
/// This is set above the worst case of about 60 seconds, in which each of the
/// two MGSes takes the full 15s client timeout for each of its passes (`sp_get`
/// and the ignition power-off).
///
/// If a request hits this timeout, the next activation will pick it up from
/// whatever state it reached.
const POWER_OFF_PER_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

pub struct SledExpunge {
    datastore: Arc<DataStore>,
    resolver: Resolver,
    activators: SledExpungeActivators,
}

impl SledExpunge {
    pub fn new(
        datastore: Arc<DataStore>,
        resolver: Resolver,
        activators: SledExpungeActivators,
    ) -> Self {
        Self { datastore, resolver, activators }
    }

    /// Runs one activation.
    ///
    /// `now` is passed in so that tests can easily move the clock past the
    /// stuck-preparing threshold.
    pub(crate) async fn actually_activate(
        &mut self,
        opctx: &OpContext,
        now: DateTime<Utc>,
    ) -> SledExpungeStatus {
        let requests = match self
            .datastore
            .sled_expunge_request_list_unfinished_batched(opctx)
            .await
        {
            Ok(requests) => requests,
            Err(error) => {
                error!(
                    &opctx.log,
                    "failed to list unfinished sled expunge requests";
                    &error,
                );
                return SledExpungeStatus::ListError {
                    error: format!(
                        "listing unfinished requests: {}",
                        InlineErrorChain::new(&error),
                    ),
                };
            }
        };

        self.run_passes(
            opctx,
            async |resolver| MgsDiscovery::discover(&opctx.log, resolver).await,
            requests,
            now,
        )
        .await
    }

    /// Runs one activation's passes over the listed requests.
    ///
    /// The `discover_mgs` callback is called if information about MGS addresses
    /// is needed.
    ///
    /// Why is this structured as a set of passes as opposed to a single actor
    /// per request? For a couple of different reasons:
    ///
    /// 1. We have to gather data (e.g., MGS state) between passes. This data
    ///    is shared by all sleds being expunged in a single rack, and this way
    ///    we can limit MGS reads to one per activation.
    ///
    /// 2. We make it so that an MGS read to double-check the baseboard in a
    ///    particular cubby always comes after we're past TQ removal for that
    ///    sled. Doing all TQ removals in one pass, then all MGS reads after
    ///    that, ensures that we never work on data read before we've
    ///    finished TQ removal for that sled.
    async fn run_passes<D>(
        &self,
        opctx: &OpContext,
        discover_mgs: D,
        // These are unique, but are sorted by (time_created, sled UUID) rather
        // than by the request UUID.
        requests: Vec<SledExpungeRequest>,
        now: DateTime<Utc>,
    ) -> SledExpungeStatus
    where
        D: AsyncFnOnce(&Resolver) -> MgsDiscovery,
    {
        // TODO: Trying to handle multiple passes in one activation is probably
        // too complicated. We should look at simplifying this down to a single
        // pass per activation as recommended in RFD 704.
        let mut statuses = IdOrdMap::new();
        let mut waiting = Vec::new();
        let mut to_power_off = Vec::new();
        let mut to_expunge = Vec::new();
        for request in requests {
            match request.state {
                SledExpungeRequestState::WaitingForTrustQuorum {
                    cubby: _,
                    last_error: _,
                } => {
                    waiting.push(request);
                }
                SledExpungeRequestState::PoweringOff {
                    cubby: _,
                    last_error: _,
                } => {
                    to_power_off.push(PowerOffPassRequest {
                        current: request.clone(),
                        listed: request,
                        progress: RequestProgress::new(
                            SledExpungeTaskOperation::FindingMgs,
                        ),
                    });
                }
                SledExpungeRequestState::Expunging {
                    power_off,
                    last_error: _,
                } => {
                    to_expunge.push(ExpungePassRequest {
                        current: request.clone(),
                        listed: request,
                        power_off,
                        progress: RequestProgress::new(
                            SledExpungeTaskOperation::Completing,
                        ),
                    });
                }
                SledExpungeRequestState::Done { power_off: _ }
                | SledExpungeRequestState::Aborted { cubby: _, reason: _ }
                | SledExpungeRequestState::InvariantViolation {
                    power_off: _,
                    reason: _,
                } => {
                    // These states should not occur because we expect to only
                    // receive unfinished expunge requests.
                    let progress = RequestProgress::new(
                        SledExpungeTaskOperation::DispatchingListedRequest,
                    );
                    statuses
                        .insert_unique(SledExpungeRequestStatus::new(
                            &request,
                            operation_failed_activity(
                                &request_log(&opctx.log, &request),
                                &progress,
                                &Error::internal_error(format!(
                                    "listed as unfinished, but in state {}",
                                    request.state.kind(),
                                )),
                            ),
                        ))
                        .expect("requests have unique request IDs");
                }
            }
        }

        let (stopped, advanced) =
            self.trust_quorum_pass(opctx, waiting, now).await;
        for status in stopped {
            statuses
                .insert_unique(status)
                .expect("requests have unique request IDs");
        }
        to_power_off.extend(advanced);

        let mgs_discovery = if to_power_off.is_empty() {
            SledExpungeMgsDiscovery::NotDone
        } else {
            let mgs = discover_mgs(&self.resolver).await;
            let driver = ActivationDriver { task: self, opctx, mgs: &mgs };
            let (stopped, advanced) =
                power_off_pass(&opctx.log, to_power_off, &driver).await;
            for status in stopped {
                statuses
                    .insert_unique(status)
                    .expect("requests have unique request IDs");
            }
            to_expunge.extend(advanced);
            mgs.status()
        };

        for status in self.expunge_pass(opctx, to_expunge).await {
            statuses
                .insert_unique(status)
                .expect("requests have unique request IDs");
        }
        SledExpungeStatus::Listed { requests: statuses, mgs_discovery }
    }

    /// Runs the trust quorum pass.
    async fn trust_quorum_pass(
        &self,
        opctx: &OpContext,
        waiting: Vec<SledExpungeRequest>,
        now: DateTime<Utc>,
    ) -> (Vec<SledExpungeRequestStatus>, Vec<PowerOffPassRequest>) {
        let driven = stream::iter(waiting)
            .map(|request| async move {
                let log = request_log(&opctx.log, &request);
                let mut progress = RequestProgress::new(
                    SledExpungeTaskOperation::CheckingTrustQuorum,
                );
                let outcome = self
                    .drive_waiting_for_trust_quorum(
                        opctx,
                        &log,
                        &request,
                        now,
                        &mut progress,
                    )
                    .await;
                (request, progress, outcome)
            })
            .buffer_unordered(MAX_CONCURRENT_REQUESTS)
            .collect::<Vec<_>>()
            .await;

        let mut stopped = Vec::new();
        let mut advanced = Vec::new();
        for (request, progress, outcome) in driven {
            match outcome {
                WaitingForTrustQuorumOutcome::Stopped(activity) => {
                    stopped.push(SledExpungeRequestStatus::new(
                        &request, activity,
                    ));
                }
                WaitingForTrustQuorumOutcome::AdvancedToPoweringOff(
                    powering_off,
                ) => {
                    advanced.push(PowerOffPassRequest {
                        listed: request,
                        current: powering_off,
                        progress,
                    });
                }
            }
        }
        (stopped, advanced)
    }

    async fn drive_waiting_for_trust_quorum(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        now: DateTime<Utc>,
        progress: &mut RequestProgress,
    ) -> WaitingForTrustQuorumOutcome {
        let status = match self
            .datastore
            .sled_expunge_request_tq_removal_status(opctx, request)
            .await
        {
            Ok(SledTqRemovalStatusOutcome::Status(status)) => status,
            Ok(SledTqRemovalStatusOutcome::RemovalConfigMissing) => {
                error!(
                    log,
                    "no trust quorum configuration exists at the request's \
                     removal epoch"
                );
                return WaitingForTrustQuorumOutcome::Stopped(
                    self.record_invariant_violation(
                        opctx,
                        log,
                        request,
                        InvariantViolationReason::TqRemovalConfigMissing {
                            tq_epoch: request.tq_epoch,
                        },
                        progress,
                    )
                    .await,
                );
            }
            Err(error) => {
                return WaitingForTrustQuorumOutcome::Stopped(
                    operation_failed_activity(log, progress, &error),
                );
            }
        };
        let activity = match TqDecision::for_status(
            status,
            now - request.time_created,
        ) {
            TqDecision::AdvanceToPoweringOff => {
                progress.operation =
                    SledExpungeTaskOperation::AdvancingToPoweringOff;
                let result = self
                    .datastore
                    .sled_expunge_request_to_powering_off(opctx, request)
                    .await;
                let powering_off =
                    match WriteOutcome::new(log, progress, result) {
                        WriteOutcome::Updated(powering_off) => powering_off,
                        WriteOutcome::Stopped(activity) => {
                            return WaitingForTrustQuorumOutcome::Stopped(
                                activity,
                            );
                        }
                    };
                info!(
                    log,
                    "trust quorum removed the sled; powering it off in this \
                     activation's power-off pass"
                );
                return WaitingForTrustQuorumOutcome::AdvancedToPoweringOff(
                    powering_off,
                );
            }
            TqDecision::Wait => {
                debug!(log, "waiting for the removal to finish preparing");
                SledExpungeRequestActivity::RemovalPreparing
            }
            TqDecision::Stuck(preparing) => {
                self.set_last_error(
                    opctx,
                    log,
                    request,
                    NeedsAttention::TqRemovalStuckPreparing(preparing),
                    progress,
                )
                .await
            }
            TqDecision::Abort { reason } => {
                progress.operation = SledExpungeTaskOperation::Aborting;
                let result = self
                    .datastore
                    .sled_expunge_request_abort(opctx, request, reason.clone())
                    .await;
                match WriteOutcome::new(log, progress, result) {
                    WriteOutcome::Updated(_) => {
                        info!(
                            log,
                            "the rack membership change to remove this sled \
                             was aborted, aborting the sled expunge request";
                            "reason" => &reason,
                        );
                        SledExpungeRequestActivity::Aborted { reason }
                    }
                    WriteOutcome::Stopped(activity) => activity,
                }
            }
        };
        WaitingForTrustQuorumOutcome::Stopped(activity)
    }

    async fn drive_powering_off(
        &self,
        opctx: &OpContext,
        log: &Logger,
        mgs: &MgsDiscovery,
        request: &SledExpungeRequest,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        progress.operation = SledExpungeTaskOperation::FindingMgs;
        let rack_id = request.rack_id;
        let Some(rack_mgs) = mgs.gateways_for(rack_id) else {
            // This means that we either failed to obtain MGS addresses at all,
            // or couldn't find any for the rack. We report both as NoMgs in
            // operator-facing text.
            debug!(
                log,
                "cannot power off the sled: found no MGS for the request's \
                 rack";
                "rack_id" => %rack_id,
            );
            return self
                .record_power_off_wait(
                    opctx,
                    log,
                    request,
                    SledExpungePowerOffWait::NoMgs,
                    progress,
                )
                .await;
        };
        self.power_off(opctx, log, request, rack_mgs, progress).await
    }

    /// Runs the power-off step.
    // TODO-RAINCLAUDE: The power-off step locates the sled and then powers it
    // off.
    //
    // The recorded cubby is only a hint, and it is tried first. If no MGS reads
    // the sled's baseboard there, or if there is no recorded cubby, the
    // rack-wide check runs. If the check rules the sled out of the rack, the
    // request moves on to `expunging` without a power-off. If the check finds
    // the sled in another sled cubby, we record that cubby and power the sled
    // off there.
    // TODO-RAINCLAUDE: A sled that was ruled out of the rack could still come
    // back. If it restarts, it can reconstruct its secret once it has shares
    // from `threshold - 1` other members of the old configuration that haven't
    // committed the new epoch. (Members that have committed answer with
    // `Expunged`.) Sleds removed in the same reconfiguration never commit, so
    // they always count toward that number.
    //
    // v1 accepts this window for the `NotFound` outcome. The alternative is to
    // wait until every member of the new configuration has committed, and that
    // would never finish if one of them is dead.
    // TODO-RAINCLAUDE: The rack-wide check reaches only this rack's MGSes, so a
    // sled that was moved to another rack looks gone here. This is acceptable
    // for single-rack deployments.
    async fn power_off(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        rack_mgs: &RackMgs,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        // Re-read the request before a power-off because another Nexus may
        // already have done this in the interim. (There's still a race here,
        // but the goal is to make it as narrow as possible.)
        progress.operation = SledExpungeTaskOperation::ReReadingRequest;
        let current = match self
            .datastore
            .sled_expunge_request_get(opctx, request.id)
            .await
        {
            Ok(current) => current,
            Err(error) => {
                return PoweringOffOutcome::Stopped(operation_failed_activity(
                    log, progress, &error,
                ));
            }
        };
        match current.state.kind() {
            SledExpungeRequestStateKind::PoweringOff => {}
            SledExpungeRequestStateKind::WaitingForTrustQuorum
            | SledExpungeRequestStateKind::Expunging
            | SledExpungeRequestStateKind::Done
            | SledExpungeRequestStateKind::Aborted
            | SledExpungeRequestStateKind::InvariantViolation => {
                return PoweringOffOutcome::Stopped(stale_activity(
                    log,
                    progress.operation,
                    &current,
                ));
            }
        }
        let target = &current.baseboard_id;

        let search = match current.state.recorded_cubby() {
            Some(cubby) => {
                let slot = cubby.slot;
                let source = cubby.source;
                progress.operation = SledExpungeTaskOperation::SendingPowerOff;
                let outcome =
                    rack_mgs.power_off_sled_at_slot(log, target, slot).await;
                match AtRecordedCubby::for_outcome(slot, source, outcome) {
                    AtRecordedCubby::PoweredDown(powered_down) => {
                        progress.power_check =
                            Some(SledExpungePowerCheck::PoweredDown {
                                slot,
                                located: SledExpungeCubbyLocated::Recorded {
                                    source,
                                },
                                powered_down,
                            });
                        let power_off = SledExpungePowerOff::for_powered_down(
                            powered_down,
                            cubby,
                        );
                        return self
                            .advance_to_expunging(
                                opctx, log, &current, power_off, progress,
                            )
                            .await;
                    }
                    AtRecordedCubby::Wait(wait) => {
                        return self
                            .record_power_off_wait(
                                opctx, log, &current, wait, progress,
                            )
                            .await;
                    }
                    AtRecordedCubby::SearchRack(search) => {
                        info!(
                            log,
                            "no MGS found the sled in its recorded cubby; \
                             checking the whole rack";
                            "slot" => slot,
                        );
                        search
                    }
                }
            }
            None => SledExpungeSearch::AbsentAtCreation,
        };

        progress.operation = SledExpungeTaskOperation::SearchingRack;
        let presence = match rack_mgs.cubby_scan(&opctx.log).await {
            RackCubbyScan::Scanned { mgs, identities } => {
                SledExpungeLivePresence::for_scan(target, *mgs, identities)
            }
            RackCubbyScan::IgnitionUnavailable { failed_attempts } => {
                return self
                    .record_power_off_wait(
                        opctx,
                        log,
                        &current,
                        SledExpungePowerOffWait::IgnitionUnavailable {
                            search,
                            failed_attempts: failed_attempts.clone(),
                        },
                        progress,
                    )
                    .await;
            }
        };
        let (found, located) = match PresenceDecision::for_check(
            search, presence,
        ) {
            PresenceDecision::Absent { search, absence } => {
                info!(
                    log,
                    "every sled cubby the ignition list shows powered holds \
                     another baseboard; the sled cannot be running in any \
                     sled cubby";
                    "mgs_addr" => %absence.mgs,
                );
                progress.power_check =
                    Some(SledExpungePowerCheck::Absent { search, absence });
                // TODO-RAINCLAUDE: `NotFound` can also mean that a Nexus
                // powered the sled off and never recorded it. Say Nexus A
                // powers the sled off through ignition, which also cuts power
                // to its SP. Before A advances the request, Nexus B drives
                // the same request, can't reach the SP, and writes a
                // `last_error`, so A's advance loses the compare-and-swap. (A
                // crash or a failed write between the power-off and the
                // advance has the same effect.) From then on, no MGS can read
                // the sled's baseboard, so the rack-wide check runs and ends
                // up here, even though the sled is still in its cubby.
                //
                // We accept this for now, because the sled is powered off
                // either way, so expunging it is still safe. Only the
                // recorded outcome is wrong. Recording the power-off before
                // calling ignition would fix it, at the cost of an extra
                // write and a schema change.
                let power_off = SledExpungePowerOff::NotFound {
                    last_known_cubby: current.state.recorded_cubby(),
                };
                return self
                    .advance_to_expunging(
                        opctx, log, &current, power_off, progress,
                    )
                    .await;
            }
            PresenceDecision::Wait(wait) => {
                return self
                    .record_power_off_wait(opctx, log, &current, wait, progress)
                    .await;
            }
            PresenceDecision::RecordCubby { slot, located } => (slot, located),
        };
        info!(
            log,
            "the rack-wide check found the sled in another sled cubby; \
             recording that cubby";
            "slot" => found,
        );

        progress.operation = SledExpungeTaskOperation::RecordingSpSlot;
        let result = self
            .datastore
            .sled_expunge_request_record_sp_slot(opctx, &current, found)
            .await;
        let recorded = match WriteOutcome::new(log, progress, result) {
            WriteOutcome::Updated(recorded) => recorded,
            WriteOutcome::Stopped(activity) => {
                return PoweringOffOutcome::Stopped(activity);
            }
        };
        let Some(recorded_cubby) = recorded.state.recorded_cubby() else {
            let error = Error::internal_error(format!(
                "recording cubby {found} left the request in state {} \
                 without a recorded cubby",
                recorded.state.kind(),
            ));
            return PoweringOffOutcome::Stopped(operation_failed_activity(
                log, progress, &error,
            ));
        };

        // TODO-RAINCLAUDE: We follow the sled to a newly recorded cubby only
        // once per activation. If the sled isn't powered down there, the
        // request waits and doesn't run the rack-wide check again. The next
        // activation starts from the newly recorded cubby.
        progress.operation = SledExpungeTaskOperation::SendingPowerOff;
        match rack_mgs.power_off_sled_at_slot(log, target, found).await {
            PowerOffAtSlotOutcome::PoweredDown(powered_down) => {
                progress.power_check =
                    Some(SledExpungePowerCheck::PoweredDown {
                        slot: found,
                        located,
                        powered_down,
                    });
                let power_off = SledExpungePowerOff::for_powered_down(
                    powered_down,
                    recorded_cubby,
                );
                self.advance_to_expunging(
                    opctx, log, &recorded, power_off, progress,
                )
                .await
            }
            PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts } => {
                self.record_power_off_wait(
                    opctx,
                    log,
                    &recorded,
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot: found,
                        located,
                        failed_attempts,
                    },
                    progress,
                )
                .await
            }
        }
    }

    async fn record_power_off_wait(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        wait: SledExpungePowerOffWait,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        progress.power_check =
            Some(SledExpungePowerCheck::Waiting { wait: wait.clone() });
        PoweringOffOutcome::Stopped(
            self.set_last_error(
                opctx,
                log,
                request,
                NeedsAttention::PowerOff(wait),
                progress,
            )
            .await,
        )
    }

    async fn advance_to_expunging(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        power_off: SledExpungePowerOff,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        progress.operation = SledExpungeTaskOperation::AdvancingToExpunging;
        let result = self
            .datastore
            .sled_expunge_request_to_expunging(
                opctx,
                request,
                SledExpungePowerOffOutcome::from(power_off),
            )
            .await;
        let expunging = match WriteOutcome::new(log, progress, result) {
            WriteOutcome::Updated(expunging) => expunging,
            WriteOutcome::Stopped(activity) => {
                return PoweringOffOutcome::Stopped(activity);
            }
        };
        info!(
            log,
            "the power-off step is finished; expunging the sled in this \
             activation's expunge pass";
            "power_off_outcome" => power_off.label(),
        );
        PoweringOffOutcome::AdvancedToExpunging { expunging, power_off }
    }

    // TODO-RAINCLAUDE: Runs the expunge pass. Unlike the power-off pass, it
    // drives requests without a per-request timeout, because like the trust
    // quorum pass it only writes to the database.
    async fn expunge_pass(
        &self,
        opctx: &OpContext,
        requests: Vec<ExpungePassRequest>,
    ) -> Vec<SledExpungeRequestStatus> {
        stream::iter(requests)
            .map(|request| async move {
                let ExpungePassRequest {
                    listed,
                    current,
                    power_off,
                    mut progress,
                } = request;
                let log = request_log(&opctx.log, &current);
                let activity = self
                    .drive_expunging(
                        opctx,
                        &log,
                        &current,
                        power_off,
                        &mut progress,
                    )
                    .await;
                SledExpungeRequestStatus {
                    power_check: progress.power_check,
                    ..SledExpungeRequestStatus::new(&listed, activity)
                }
            })
            .buffer_unordered(MAX_CONCURRENT_REQUESTS)
            .collect()
            .await
    }

    // TODO-RAINCLAUDE: Runs RFD 747's `expunging` step. It doesn't resolve the
    // sled's identity again, because v1 never powers a sled back on, and a
    // request only reaches `expunging` once its sled was powered down.
    async fn drive_expunging(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        power_off: SledExpungePowerOff,
        progress: &mut RequestProgress,
    ) -> SledExpungeRequestActivity {
        progress.operation = SledExpungeTaskOperation::Completing;
        match self.datastore.sled_expunge_request_complete(opctx, request).await
        {
            Ok(SledExpungeRequestCompleteOutcome::Completed) => {
                info!(log, "expunged the sled; sled expunge request is done");
                // TODO-RAINCLAUDE: We activate the same two tasks that the
                // lockstep API's sled expunge activates (see
                // `Nexus::sled_expunge`). `instance_watcher` marks the VMMs on
                // the expunged sled as failed sooner, and the planner acts on
                // the expungement sooner.
                self.activators.activate();
                SledExpungeRequestActivity::Completed
            }
            Ok(SledExpungeRequestCompleteOutcome::Stale { current }) => {
                stale_activity(log, progress.operation, &current)
            }
            // TODO-RAINCLAUDE: The completion transaction rolled back without
            // writing anything, so `request` is still the latest row we've
            // seen. `record_invariant_violation` is a compare-and-swap, so if
            // another Nexus changed the request in the meantime, we report
            // `Stale` instead.
            Ok(SledExpungeRequestCompleteOutcome::SledAlreadyExpunged) => {
                error!(
                    log,
                    "the sled was expunged outside this request after the \
                     request was created; recording an invariant violation"
                );
                self.record_invariant_violation(
                    opctx,
                    log,
                    request,
                    InvariantViolationReason::SledAlreadyExpunged {
                        tq_epoch: request.tq_epoch,
                        power_off,
                    },
                    progress,
                )
                .await
            }
            // TODO-RAINCLAUDE: The expunge may have committed before the error
            // reached us (for example, on a database timeout), so we activate
            // the tasks anyway.
            Err(error) => {
                self.activators.activate();
                operation_failed_activity(log, progress, &error)
            }
        }
    }

    async fn set_last_error(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        attention: NeedsAttention,
        progress: &mut RequestProgress,
    ) -> SledExpungeRequestActivity {
        let last_error = attention.to_string();
        let activity = match attention {
            NeedsAttention::TqRemovalStuckPreparing(_) => {
                SledExpungeRequestActivity::RemovalStuck {
                    last_error: last_error.clone(),
                }
            }
            NeedsAttention::PowerOff(_) => {
                SledExpungeRequestActivity::PowerOffWaiting
            }
        };
        // Skip the write when the message hasn't changed, so that
        // `time_modified` indicates when the request last changed.
        if request.state.last_error() == Some(last_error.as_str()) {
            warn!(
                log,
                "sled expunge request still needs attention";
                "last_error" => &last_error,
                "time_modified" => %request.time_modified,
            );
            return activity;
        }
        progress.operation = SledExpungeTaskOperation::SettingLastError;
        let result = self
            .datastore
            .sled_expunge_request_set_last_error(
                opctx,
                request,
                last_error.clone(),
            )
            .await;
        match WriteOutcome::new(log, progress, result) {
            WriteOutcome::Updated(_) => {
                warn!(
                    log,
                    "sled expunge request needs attention";
                    "last_error" => &last_error,
                );
                activity
            }
            WriteOutcome::Stopped(activity) => activity,
        }
    }

    async fn record_invariant_violation(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        reason: InvariantViolationReason,
        progress: &mut RequestProgress,
    ) -> SledExpungeRequestActivity {
        progress.operation =
            SledExpungeTaskOperation::RecordingInvariantViolation;
        let reason = reason.to_string();
        let result = self
            .datastore
            .sled_expunge_request_record_invariant_violation(
                opctx,
                request,
                reason.clone(),
            )
            .await;
        match WriteOutcome::new(log, progress, result) {
            WriteOutcome::Updated(_) => {
                error!(
                    log,
                    "sled expunge request cannot complete due to an invariant \
                     violation";
                    "reason" => &reason,
                );
                SledExpungeRequestActivity::InvariantViolation { reason }
            }
            WriteOutcome::Stopped(activity) => activity,
        }
    }
}

impl BackgroundTask for SledExpunge {
    fn activate<'a>(
        &'a mut self,
        opctx: &'a OpContext,
    ) -> BoxFuture<'a, serde_json::Value> {
        Box::pin(async {
            let status =
                self.actually_activate(opctx, now_db_precision()).await;
            match serde_json::to_value(status) {
                Ok(val) => val,
                Err(err) => {
                    json!({ "error": format!("failed to serialize status: {err}") })
                }
            }
        })
    }
}

/// The result of [`SledExpunge::drive_waiting_for_trust_quorum`].
enum WaitingForTrustQuorumOutcome {
    /// The request stopped in this activation.
    Stopped(SledExpungeRequestActivity),
    /// The request advanced to the power-off step.
    AdvancedToPoweringOff(SledExpungeRequest),
}

// TODO-RAINCLAUDE: The result of driving one request through the power-off
// step. `Stopped` means we're done with the request for this activation.
// `AdvancedToExpunging` carries the request on to the expunge pass, with the
// row returned by the advance to `expunging` and the power-off result.
#[derive(Debug, PartialEq)]
enum PoweringOffOutcome {
    Stopped(SledExpungeRequestActivity),
    AdvancedToExpunging {
        expunging: SledExpungeRequest,
        power_off: SledExpungePowerOff,
    },
}

// TODO-RAINCLAUDE: The background tasks that act on a sled once it is
// expunged. The task activates them whenever an expunge may have committed.
pub struct SledExpungeActivators {
    pub instance_watcher: Activator,
    pub blueprint_planner: Activator,
}

impl SledExpungeActivators {
    fn activate(&self) {
        self.instance_watcher.activate();
        self.blueprint_planner.activate();
    }

    #[cfg(test)]
    fn wired_up() -> Self {
        let activators = Self {
            instance_watcher: Activator::new(),
            blueprint_planner: Activator::new(),
        };
        activators
            .instance_watcher
            .mark_wired_up()
            .expect("a new activator is wired up once");
        activators
            .blueprint_planner
            .mark_wired_up()
            .expect("a new activator is wired up once");
        activators
    }
}

/// Progress tracking for requests.
struct RequestProgress {
    operation: SledExpungeTaskOperation,
    power_check: Option<SledExpungePowerCheck>,
}

impl RequestProgress {
    fn new(operation: SledExpungeTaskOperation) -> Self {
        Self { operation, power_check: None }
    }
}

struct PowerOffPassRequest {
    listed: SledExpungeRequest,
    current: SledExpungeRequest,
    progress: RequestProgress,
}

// TODO-RAINCLAUDE: A request for the expunge pass to drive. `current` is
// either the row as listed or, for a request the power-off pass advanced, the
// row returned by that advance. We keep `listed` because the status reports
// the state the request was listed in, and `progress` because it holds the
// power-off pass's power check.
struct ExpungePassRequest {
    listed: SledExpungeRequest,
    current: SledExpungeRequest,
    power_off: SledExpungePowerOff,
    progress: RequestProgress,
}

/// Drives one request through the power-off pass.
///
/// This is a trait and not a closure so that:
///
/// * The future returned by the async fn can borrow `request` and `progress`.
/// * Stall injection for tests.
trait PowerOffDriver {
    async fn drive(
        &self,
        request: &SledExpungeRequest,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome;
}

struct ActivationDriver<'x> {
    task: &'x SledExpunge,
    opctx: &'x OpContext,
    mgs: &'x MgsDiscovery,
}

impl PowerOffDriver for ActivationDriver<'_> {
    async fn drive(
        &self,
        request: &SledExpungeRequest,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        let log = &request_log(&self.opctx.log, request);
        self.task
            .drive_powering_off(self.opctx, log, self.mgs, request, progress)
            .await
    }
}

fn request_log(log: &Logger, request: &SledExpungeRequest) -> Logger {
    log.new(o!(
        "sled_expunge_request_id" => request.id.to_string(),
        "sled_id" => request.sled_id.to_string(),
        "tq_epoch" => request.tq_epoch.0,
        "state" => request.state.kind().to_string(),
    ))
}

// TODO-RAINCLAUDE: Runs the power-off pass, driving each request under
// `POWER_OFF_PER_REQUEST_TIMEOUT`. It returns the statuses of the requests that
// stopped, and the requests it advanced to `expunging`, which the expunge pass
// carries on with.
async fn power_off_pass<D: PowerOffDriver>(
    log: &Logger,
    requests: Vec<PowerOffPassRequest>,
    driver: &D,
) -> (Vec<SledExpungeRequestStatus>, Vec<ExpungePassRequest>) {
    let driven = stream::iter(requests)
        .map(|request| async move {
            let PowerOffPassRequest { listed, current, mut progress } = request;
            let outcome = match tokio::time::timeout(
                POWER_OFF_PER_REQUEST_TIMEOUT,
                driver.drive(&current, &mut progress),
            )
            .await
            {
                Ok(outcome) => outcome,
                Err(_) => PoweringOffOutcome::Stopped(timed_out_activity(
                    &request_log(log, &current),
                    &progress,
                )),
            };
            (listed, progress, outcome)
        })
        .buffer_unordered(MAX_CONCURRENT_REQUESTS)
        .collect::<Vec<_>>()
        .await;

    let mut stopped = Vec::new();
    let mut advanced = Vec::new();
    for (listed, progress, outcome) in driven {
        match outcome {
            PoweringOffOutcome::Stopped(activity) => {
                stopped.push(SledExpungeRequestStatus {
                    power_check: progress.power_check,
                    ..SledExpungeRequestStatus::new(&listed, activity)
                });
            }
            PoweringOffOutcome::AdvancedToExpunging {
                expunging,
                power_off,
            } => {
                advanced.push(ExpungePassRequest {
                    listed,
                    current: expunging,
                    power_off,
                    progress,
                });
            }
        }
    }
    (stopped, advanced)
}

fn timed_out_activity(
    log: &Logger,
    progress: &RequestProgress,
) -> SledExpungeRequestActivity {
    let operation = progress.operation;
    error!(
        log,
        "driving sled expunge request timed out (it will be retried \
         on the next activation)";
        "timeout" => ?POWER_OFF_PER_REQUEST_TIMEOUT,
        "operation" => operation.description(),
    );
    SledExpungeRequestActivity::PowerOffTimedOut { operation }
}

/// The result of a compare-and-swap write to the database.
enum WriteOutcome {
    /// The row was updated successfully.
    Updated(SledExpungeRequest),
    /// The row was not updated, either because it was stale or due to a
    /// miscellaneous error like a database error.
    Stopped(SledExpungeRequestActivity),
}

impl WriteOutcome {
    fn new(
        log: &Logger,
        progress: &RequestProgress,
        result: Result<SledExpungeRequestUpdateOutcome, Error>,
    ) -> Self {
        match result {
            Ok(SledExpungeRequestUpdateOutcome::Updated { request }) => {
                Self::Updated(request)
            }
            Ok(SledExpungeRequestUpdateOutcome::Stale { current }) => {
                Self::Stopped(stale_activity(log, progress.operation, &current))
            }
            Err(error) => {
                Self::Stopped(operation_failed_activity(log, progress, &error))
            }
        }
    }
}

enum MgsDiscovery {
    Failed(String),
    Discovered {
        racks: IdOrdMap<RackMgs>,
        rack_id_unknown: IdOrdMap<SledExpungeMgsFailure>,
    },
}

impl MgsDiscovery {
    async fn discover(log: &Logger, resolver: &Resolver) -> Self {
        match GatewaysByRack::resolve_all_gateways(log, resolver).await {
            Ok(gateways) => {
                let mut rack_id_unknown = IdOrdMap::new();
                for UnknownGateway { client, error } in gateways.unknown() {
                    rack_id_unknown
                        .insert_unique(SledExpungeMgsFailure {
                            mgs: client.addr,
                            error: InlineErrorChain::new(error).to_string(),
                        })
                        .expect(
                            "gateways.unknown() has the same key as \
                             SledExpungeMgsFailure (the MGS address)",
                        );
                }
                let mut racks = IdOrdMap::new();
                for rack in gateways.into_discovered() {
                    racks.insert_unique(RackMgs::new(rack)).expect(
                        "gateways.into_discovered() has the same key as \
                         RackMgs (the rack ID)",
                    );
                }
                MgsDiscovery::Discovered { racks, rack_id_unknown }
            }
            Err(error) => {
                let error = format!("{error:#}");
                error!(
                    log,
                    "cannot power off any expunged sleds, because MGS clients \
                     could not be discovered";
                    "error" => &error,
                );
                MgsDiscovery::Failed(error)
            }
        }
    }

    /// Returns the MGSes discovered for `rack_id`.
    fn gateways_for(&self, rack_id: RackUuid) -> Option<&RackMgs> {
        match self {
            MgsDiscovery::Failed(_) => None,
            MgsDiscovery::Discovered { racks, rack_id_unknown: _ } => {
                racks.get(&rack_id)
            }
        }
    }

    fn status(&self) -> SledExpungeMgsDiscovery {
        match self {
            MgsDiscovery::Failed(error) => {
                SledExpungeMgsDiscovery::Failed { error: error.clone() }
            }
            MgsDiscovery::Discovered { racks: _, rack_id_unknown } => {
                SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: rack_id_unknown.clone(),
                }
            }
        }
    }
}

#[derive(Debug)]
struct RackMgs {
    rack: RackGateways,
    // TODO-RAINCLAUDE: The rack-wide cubby scan, shared by every request in
    // the rack for one activation. It is lazy, because whether a rack needs a
    // scan is known only after each request's attempt at its recorded cubby,
    // and most activations need none. The first request that needs it runs
    // it, and later requests get the same result, including an unavailable
    // ignition list. If that first request times out mid-scan, the next one
    // starts the scan over. A later request may see results that are minutes
    // old.
    cubby_scan: OnceCell<RackCubbyScan>,
}

impl RackMgs {
    fn new(rack: RackGateways) -> Self {
        Self { rack, cubby_scan: OnceCell::new() }
    }

    // TODO-RAINCLAUDE: Scans the rack's sled cubbies, unless a request in this
    // activation already has. The ignition list comes from the first MGS, in
    // discovery order, that returns a usable one, because one MGS's list is
    // enough to rule a sled out of the rack. Every cubby that list says to
    // identify is then read with an `sp_get`. Nothing here retries, other than
    // by failing over to the next MGS. `log` is the activation's logger,
    // because the scan serves every request in the rack.
    async fn cubby_scan(&self, log: &Logger) -> &RackCubbyScan {
        self.cubby_scan
            .get_or_init(|| async {
                let log =
                    &log.new(o!("rack_id" => self.rack.rack_id.to_string()));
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
                                        "MGS returned an unusable ignition \
                                         list";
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
                        .insert_unique(SledExpungeMgsFailure {
                            mgs: mgs.addr,
                            error,
                        })
                        .expect(
                            "resolve_all_gateways returns each MGS address once",
                        );
                }
                RackCubbyScan::IgnitionUnavailable { failed_attempts }
            })
            .await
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
        let mut identities = to_identify.unidentifiable;
        let identified = join_all(
            to_identify
                .to_read
                .iter()
                .map(|slot| self.identify_cubby(log, listing_mgs, *slot)),
        )
        .await;
        for entry in identified {
            identities.insert_unique(entry).expect(
                "SledExpungeCubbiesToIdentify puts each cubby in one of its \
                 two sets",
            );
        }
        RackCubbyScan::Scanned { mgs: listing_mgs.addr, identities }
    }

    // TODO-RAINCLAUDE: Identifies the baseboard in one sled cubby by asking
    // each MGS in turn, starting with `listing_mgs`, until one reads a
    // baseboard there. A baseboard read through any MGS is conclusive. If no
    // MGS reads one, only `listing_mgs`'s reason is kept, because
    // `SledCubbyIdentity::Unidentified` carries a single reason. Each failure
    // is logged in `read_sled_cubby`.
    async fn identify_cubby(
        &self,
        log: &Logger,
        listing_mgs: &GatewayClient,
        slot: u16,
    ) -> SledCubbyIdentityEntry {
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

    /// Powers off the sled in one cubby, trying one MGS at a time.
    ///
    /// This is a plain loop rather than nexus-mgs-updates'
    /// `MgsClients::try_all_serially`, because that function moves on to the
    /// next MGS only after a communication error and returns only the last
    /// error. Here:
    ///
    /// * Any failure from one MGS causes us to try the next one.
    /// * All errors are reported, not just the last one.
    async fn power_off_sled_at_slot(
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
            let failure = match read_sled_cubby(log, mgs, slot).await {
                Ok(baseboard) => match MgsPowerOffAction::for_baseboard(
                    target,
                    baseboard.baseboard_id,
                    baseboard.power_state,
                ) {
                    MgsPowerOffAction::SendPowerOff => {
                        match mgs.ignition_power_off_sled(log, slot).await {
                            Ok(()) => {
                                return PowerOffAtSlotOutcome::PoweredDown(
                                    SledPoweredDown::PoweredOff {
                                        mgs: mgs.addr,
                                    },
                                );
                            }
                            Err(failure) => failure,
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

fn stale_activity(
    log: &Logger,
    operation: SledExpungeTaskOperation,
    current: &SledExpungeRequest,
) -> SledExpungeRequestActivity {
    info!(
        log,
        "sled expunge request changed concurrently; leaving it to the next \
         activation";
        "operation" => operation.description(),
        "current_state" => %current.state.kind(),
    );
    SledExpungeRequestActivity::Stale { current_state: current.state.kind() }
}

/// Logs an operation that failed due to a temporary error and reports it in the
/// task's status.
///
/// This is unrelated to the operator-facing `last_error`.
fn operation_failed_activity(
    log: &Logger,
    progress: &RequestProgress,
    error: &Error,
) -> SledExpungeRequestActivity {
    let operation = progress.operation.description();
    if error.retryable() {
        warn!(
            log,
            "sled expunge request operation failed";
            "operation" => operation,
            error,
        );
    } else {
        error!(
            log,
            "sled expunge request operation failed";
            "operation" => operation,
            error,
        );
    }
    SledExpungeRequestActivity::OperationFailed {
        error: format!("{operation}: {}", InlineErrorChain::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_bb8_diesel::AsyncRunQueryDsl;
    use chrono::TimeDelta;
    use diesel::prelude::*;
    use gateway_client::types::IgnitionCommand;
    use gateway_client::types::PowerState;
    use gateway_test_utils::setup::TwoSwitchSimRack;
    use gateway_test_utils::setup::sim_gimlet_baseboard_id;
    use gateway_types::component::SpType;
    use gateway_types::ignition::SpIgnition;
    use iddqd::id_ord_map;
    use nexus_auth::authz;
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::HwBaseboardId;
    use nexus_db_model::SledState;
    use nexus_db_queries::db::pub_test_utils::TestDatabase;
    use nexus_db_queries::db::pub_test_utils::helpers::create_hw_baseboard_ids;
    use nexus_db_queries::db::pub_test_utils::helpers::ensure_hw_baseboard_id;
    use nexus_db_queries::db::pub_test_utils::helpers::insert_sled_for_baseboard;
    use nexus_db_queries::db::pub_test_utils::sled_expunge_request::TestSledExpungeRequest;
    use nexus_db_queries::db::pub_test_utils::sled_expunge_request::backdate_sled_expunge_request;
    use nexus_db_queries::db::pub_test_utils::trust_quorum::TEST_TQ_ABORT_REASON;
    use nexus_db_queries::db::pub_test_utils::trust_quorum::TrustQuorumConfigDriver;
    use nexus_db_schema::schema::sled::dsl as sled_dsl;
    use nexus_sled_expunge::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
    use nexus_types::external_api::sled::SledPolicy;
    use nexus_types::internal_api::background::SledExpungeRackAbsence;
    use nexus_types::sled_expunge::SledCubbyBaseboard;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungePowerOffProgress;
    use nexus_types::sled_expunge::SledExpungeRecordedCubby;
    use nexus_types::sled_expunge::SledExpungeSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
    use nexus_types::sled_expunge::UnidentifiedCubby;
    use nexus_types::trust_quorum::SledTqRemovalStatus;
    use omicron_common::api::external::LookupType;
    use omicron_generation_kinds::SledExpungeRequestGeneration;
    use omicron_test_utils::dev;
    use omicron_test_utils::dev::tcp_proxy::ProxyTarget;
    use omicron_test_utils::dev::tcp_proxy::RetargetableTcpProxy;
    use omicron_uuid_kinds::DbBaseboardUuid;
    use omicron_uuid_kinds::GenericUuid;
    use omicron_uuid_kinds::SledExpungeRequestUuid;
    use omicron_uuid_kinds::SledUuid;
    use slog::Discard;
    use sp_sim::Responsiveness;
    use sp_sim::SimulatedSp;
    use std::collections::BTreeSet;
    use std::net::Ipv6Addr;
    use std::net::SocketAddrV6;
    use std::sync::Mutex;
    use tokio::time::Instant;
    use trust_quorum_types::membership::TrustQuorumMembers;
    use trust_quorum_types::types::Epoch;

    // --- Shared helpers ---

    /// Simulation of a rack whose committed epoch 1 trust quorum has five
    /// members.
    struct TestRack {
        rack_id: RackUuid,
        members: BTreeSet<BaseboardId>,
        target: BaseboardId,
        target_cubby: Option<u16>,
        sled_id: SledUuid,
    }

    impl TestRack {
        /// Creates a rack whose target has a made-up baseboard and no recorded
        /// cubby.
        async fn new(db: &TestDatabase) -> Self {
            let target = create_hw_baseboard_ids(db, 1)
                .await
                .pop()
                .expect("created one baseboard");
            Self::with_target(db, target, None).await
        }

        /// Creates a rack whose target is the simulated gimlet in `slot`.
        async fn at_sim_gimlet(db: &TestDatabase, slot: u16) -> Self {
            let target = ensure_hw_baseboard_id(
                db.datastore(),
                sim_gimlet_baseboard_id(slot),
            )
            .await;
            Self::with_target(db, target, Some(slot)).await
        }

        async fn with_target(
            db: &TestDatabase,
            target: HwBaseboardId,
            target_cubby: Option<u16>,
        ) -> Self {
            let (opctx, datastore) = (db.opctx(), db.datastore());
            let others = create_hw_baseboard_ids(db, 4).await;
            let rack_id = RackUuid::new_v4();
            let sled_id =
                insert_sled_for_baseboard(datastore, rack_id, &target).await;
            insert_sled_for_baseboard(datastore, rack_id, &others[0]).await;

            let members: BTreeSet<BaseboardId> = others
                .iter()
                .chain([&target])
                .cloned()
                .map(BaseboardId::from)
                .collect();
            let conn = datastore
                .pool_connection_for_tests()
                .await
                .expect("got a database connection");
            DataStore::tq_insert_rss_config_after_handoff(
                opctx,
                &conn,
                authz::TrustQuorumConfig::for_rack_id(rack_id),
                TrustQuorumMembers::new(members.clone())
                    .expect("test membership is within the size bounds"),
                BaseboardId::from(others[0].clone()),
            )
            .await
            .expect("inserted the epoch 1 trust quorum config");

            Self {
                rack_id,
                members,
                target: BaseboardId::from(target),
                target_cubby,
                sled_id,
            }
        }

        fn members_without(
            &self,
            removed: &[&BaseboardId],
        ) -> BTreeSet<BaseboardId> {
            self.members
                .iter()
                .filter(|member| !removed.contains(member))
                .cloned()
                .collect()
        }

        fn tq<'a>(&self, db: &'a TestDatabase) -> TrustQuorumConfigDriver<'a> {
            TrustQuorumConfigDriver {
                opctx: db.opctx(),
                datastore: db.datastore(),
                rack_id: self.rack_id,
            }
        }

        async fn propose_removal(&self, db: &TestDatabase) {
            self.tq(db)
                .propose(2, 1, &self.members_without(&[&self.target]))
                .await;
        }

        async fn insert_request(
            &self,
            db: &TestDatabase,
            tq_epoch: u64,
            state: SledExpungeRequestStateKind,
        ) -> SledExpungeRequest {
            TestSledExpungeRequest {
                rack_id: self.rack_id,
                sled_id: self.sled_id,
                ..TestSledExpungeRequest::new(Epoch(tq_epoch), state)
            }
            .insert(db.datastore(), &self.target)
            .await
        }

        /// Commits the removal at epoch 2 and inserts a `powering_off` request
        /// for it, with `target_cubby` as the recorded cubby.
        ///
        /// A `target_cubby` of `None` simulates the situation where the sled
        /// was not found at creation.
        async fn insert_powering_off(
            &self,
            db: &TestDatabase,
        ) -> SledExpungeRequest {
            self.propose_removal(db).await;
            self.tq(db).commit(2).await;
            TestSledExpungeRequest {
                rack_id: self.rack_id,
                sled_id: self.sled_id,
                sp_slot: self.target_cubby,
                ..TestSledExpungeRequest::new(
                    Epoch(2),
                    SledExpungeRequestStateKind::PoweringOff,
                )
            }
            .insert(db.datastore(), &self.target)
            .await
        }

        /// Returns MGS discovery that found `mgs` for this rack.
        fn mgs_discovery(&self, mgs: Vec<GatewayClient>) -> MgsDiscovery {
            MgsDiscovery::Discovered {
                racks: id_ord_map! {
                    RackMgs::new(RackGateways {
                        rack_id: self.rack_id,
                        gateways: mgs,
                    }),
                },
                rack_id_unknown: IdOrdMap::new(),
            }
        }
    }

    /// Creates a task whose resolver has no DNS servers.
    ///
    /// No servers means that MGS discovery always fails, as a result of which a
    /// `powering_off` request will wait.
    fn sled_expunge_task_without_mgs(db: &TestDatabase) -> SledExpunge {
        let resolver = Resolver::new_from_addrs(db.opctx().log.clone(), &[])
            .expect("created a DNS resolver with no servers");
        // TODO-RAINCLAUDE: `Activator::assert_activated` needs wired-up
        // activators, and tests call it through `task.activators`.
        SledExpunge::new(
            db.datastore().clone(),
            resolver,
            SledExpungeActivators::wired_up(),
        )
    }

    async fn assert_aborted(db: &TestDatabase, last_read: &SledExpungeRequest) {
        let aborted = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), last_read.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            aborted,
            SledExpungeRequest {
                state: SledExpungeRequestState::Aborted {
                    cubby: last_read.state.recorded_cubby(),
                    reason: TEST_TQ_ABORT_REASON.to_string(),
                },
                time_modified: aborted.time_modified,
                time_state_updated: aborted.time_modified,
                generation: last_read.generation.next(),
                ..last_read.clone()
            },
        );
    }

    async fn ignition_power(mgs: &GatewayClient, slot: u16) -> bool {
        let ignition = mgs
            .client
            .ignition_list()
            .await
            .expect("listed ignition state")
            .into_inner();
        let info = ignition
            .iter()
            .find(|info| info.id.typ == SpType::Sled && info.id.slot == slot)
            .expect("ignition reports the sled cubby");
        match info.details {
            SpIgnition::Present { power, .. } => power,
            SpIgnition::Absent => {
                panic!("ignition reports cubby {slot} present")
            }
        }
    }

    const NORMALIZED_ERROR: &str = "<normalized>";

    /// Replaces the error text in each failed attempt with
    /// `NORMALIZED_ERROR`.
    ///
    /// Avoids having to try and compare error texts -- we're only interested in
    /// the failure kinds/baseboards etc.
    fn normalize_errors(outcome: &mut PowerOffAtSlotOutcome) {
        match outcome {
            PowerOffAtSlotOutcome::PoweredDown(_) => {}
            PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts } => {
                normalize_attempt_errors(failed_attempts);
            }
        }
    }

    fn normalize_attempt_errors(
        failed_attempts: &mut IdOrdMap<SledExpungeMgsPowerOffFailure>,
    ) {
        for mut attempt in failed_attempts.iter_mut() {
            match &mut attempt.failure {
                MgsPowerOffFailure::Unidentified {
                    reason:
                        CubbyUnidentified::MgsRequestFailed { error }
                        | CubbyUnidentified::SpUnreachable { error },
                }
                | MgsPowerOffFailure::IgnitionPowerOffFailed { error } => {
                    *error = NORMALIZED_ERROR.to_owned()
                }
                MgsPowerOffFailure::OtherBaseboardPresent { .. } => {}
            }
        }
    }

    // TODO-RAINCLAUDE: Replaces the MGS error texts in each request's power
    // check with `NORMALIZED_ERROR`, so that a test can compare whole
    // statuses. The `last_error` texts never include MGS error texts, so the
    // statuses carry nothing else to normalize.
    fn normalize_status_errors(status: &mut SledExpungeStatus) {
        match status {
            SledExpungeStatus::ListError { error: _ } => {}
            SledExpungeStatus::Listed { requests, mgs_discovery: _ } => {
                for mut request in requests.iter_mut() {
                    match &mut request.power_check {
                        None
                        | Some(SledExpungePowerCheck::PoweredDown { .. }) => {}
                        Some(SledExpungePowerCheck::Absent {
                            search,
                            absence: _,
                        }) => normalize_search_errors(search),
                        Some(SledExpungePowerCheck::Waiting { wait }) => {
                            normalize_wait_errors(wait)
                        }
                    }
                }
            }
        }
    }

    fn normalize_search_errors(search: &mut SledExpungeSearch) {
        match search {
            SledExpungeSearch::AbsentAtCreation => {}
            SledExpungeSearch::NotInRecordedCubby {
                slot: _,
                source: _,
                failed_attempts,
            } => normalize_attempt_errors(failed_attempts),
        }
    }

    fn normalize_wait_errors(wait: &mut SledExpungePowerOffWait) {
        match wait {
            SledExpungePowerOffWait::NoMgs => {}
            SledExpungePowerOffWait::NotPoweredOff {
                slot: _,
                located: _,
                failed_attempts,
            } => normalize_attempt_errors(failed_attempts),
            SledExpungePowerOffWait::IgnitionUnavailable {
                search,
                failed_attempts,
            } => {
                normalize_search_errors(search);
                for mut attempt in failed_attempts.iter_mut() {
                    attempt.error = NORMALIZED_ERROR.to_owned();
                }
            }
            SledExpungePowerOffWait::CubbiesUnidentified {
                search,
                cubbies,
            } => {
                normalize_search_errors(search);
                let mut normalized = IdOrdMap::from(cubbies.clone());
                for mut cubby in normalized.iter_mut() {
                    match &mut cubby.reason {
                        RackScanCubbyUnidentified::ReadFailed {
                            reason:
                                CubbyUnidentified::MgsRequestFailed { error }
                                | CubbyUnidentified::SpUnreachable { error },
                        } => *error = NORMALIZED_ERROR.to_owned(),
                        RackScanCubbyUnidentified::UnexpectedSystemType {
                            ..
                        } => {}
                    }
                }
                *cubbies = SledExpungeUnidentifiedCubbies::new(normalized)
                    .expect("normalizing error texts keeps every cubby");
            }
        }
    }

    // --- Trust quorum step ---

    #[tokio::test]
    async fn test_sled_expunge_stuck_preparing_sets_last_error() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_stuck_preparing_sets_last_error",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let mut task = sled_expunge_task_without_mgs(&db);
        let rack = TestRack::new(&db).await;
        rack.propose_removal(&db).await;
        let inserted = rack
            .insert_request(
                &db,
                2,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        let request =
            backdate_sled_expunge_request(db.datastore(), &inserted).await;
        let threshold_at =
            request.time_created + REMOVAL_PREPARING_ATTENTION_THRESHOLD;

        assert_eq!(
            task.actually_activate(
                db.opctx(),
                threshold_at - TimeDelta::microseconds(1),
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus::new(
                        &request,
                        SledExpungeRequestActivity::RemovalPreparing,
                    ),
                },
                mgs_discovery: SledExpungeMgsDiscovery::NotDone,
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), request.id)
                .await
                .expect("read the sled expunge request"),
            request
        );

        let SledTqRemovalStatus::RemovalPreparing(preparing) =
            SledTqRemovalStatus::from_removal_config(
                &rack.tq(&db).config(2).await,
            )
            .expect("the removal configuration is a valid removal")
        else {
            panic!("the version 2 removal is preparing");
        };
        let stuck_text =
            NeedsAttention::TqRemovalStuckPreparing(preparing).to_string();
        assert_eq!(
            task.actually_activate(db.opctx(), threshold_at).await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus::new(
                        &request,
                        SledExpungeRequestActivity::RemovalStuck {
                            last_error: stuck_text.clone(),
                        },
                    ),
                },
                mgs_discovery: SledExpungeMgsDiscovery::NotDone,
            },
        );
        let stuck = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), request.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            stuck,
            SledExpungeRequest {
                state: SledExpungeRequestState::WaitingForTrustQuorum {
                    cubby: request.state.recorded_cubby(),
                    last_error: Some(stuck_text.clone()),
                },
                time_modified: stuck.time_modified,
                generation: request.generation.next(),
                ..request.clone()
            },
        );
        assert!(stuck.time_modified > request.time_modified);

        // Run the activation again at `threshold_at`. The request is still
        // stuck, which shows that its age is measured from `time_created`.
        assert_eq!(
            task.actually_activate(db.opctx(), threshold_at).await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus::new(
                        &stuck,
                        SledExpungeRequestActivity::RemovalStuck {
                            last_error: stuck_text,
                        },
                    ),
                },
                mgs_discovery: SledExpungeMgsDiscovery::NotDone,
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), request.id)
                .await
                .expect("read the sled expunge request"),
            stuck
        );

        // Now simulate the operator following the `last_error` advice and
        // aborting the TQ reconfiguration.
        rack.tq(&db).abort(2).await;
        assert_eq!(
            task.actually_activate(db.opctx(), threshold_at).await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus::new(
                        &stuck,
                        SledExpungeRequestActivity::Aborted {
                            reason: TEST_TQ_ABORT_REASON.to_string(),
                        },
                    ),
                },
                mgs_discovery: SledExpungeMgsDiscovery::NotDone,
            },
        );
        assert_aborted(&db, &stuck).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test for a stale row (another Nexus already advanced the request).
    #[tokio::test]
    async fn test_sled_expunge_stale_row() {
        let logctx = dev::test_setup_log("test_sled_expunge_stale_row");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);

        let rack = TestRack::new(&db).await;
        rack.propose_removal(&db).await;
        rack.tq(&db).ack_all_prepares(2).await;
        let stale = rack
            .insert_request(
                &db,
                2,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        let advanced = db
            .datastore()
            .sled_expunge_request_to_powering_off(db.opctx(), &stale)
            .await
            .expect("advanced the request as another Nexus");
        let SledExpungeRequestUpdateOutcome::Updated { request: advanced_row } =
            advanced
        else {
            panic!("another Nexus advanced the request: {advanced:?}");
        };
        assert_eq!(
            task.run_passes(
                db.opctx(),
                async |_| panic!("a stale request reaches no MGS step"),
                vec![stale.clone()],
                now_db_precision()
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus::new(
                        &stale,
                        SledExpungeRequestActivity::Stale {
                            current_state:
                                SledExpungeRequestStateKind::PoweringOff,
                        },
                    ),
                },
                mgs_discovery: SledExpungeMgsDiscovery::NotDone,
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), stale.id)
                .await
                .expect("read the sled expunge request"),
            advanced_row
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Power-off step ---

    /// Test the different scenarios in which the recorded cubby can settle.
    #[tokio::test]
    async fn test_sled_expunge_recorded_cubby_outcomes() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_recorded_cubby_outcomes");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &logctx.log;
        let sim = TwoSwitchSimRack::start(
            "test_sled_expunge_recorded_cubby_outcomes",
            log,
            2,
        )
        .await;
        let both = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];

        // For setting state it doesn't matter which MGS we reach the SP via,
        // since there's a unified sp-sim view across both MGSes. But for the
        // assertions in the test it does, since the sled expunge task tries
        // the MGSes in the order they're listed.
        let first = both[0].clone();
        first
            .client
            .sp_power_state_set(&SpType::Sled, 0, PowerState::A2)
            .await
            .expect("put sim gimlet 0 in A2");

        let already_off = TestRack::at_sim_gimlet(&db, 0).await;
        let already_off_request = already_off.insert_powering_off(&db).await;
        let mgs = already_off.mgs_discovery(both.clone());
        assert_eq!(
            task.run_passes(
                db.opctx(),
                async |_| mgs,
                vec![already_off_request.clone()],
                now_db_precision(),
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::PoweredDown {
                            slot: 0,
                            located: SledExpungeCubbyLocated::Recorded {
                                source: SledExpungeSpSlotSource::AtCreation(
                                    SledExpungeCreationSpSlotSource::Inventory,
                                ),
                            },
                            powered_down: SledPoweredDown::AlreadyOff {
                                mgs: first.addr,
                            },
                        }),
                        ..SledExpungeRequestStatus::new(
                            &already_off_request,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), already_off_request.id)
                .await
                .expect("read the sled expunge request")
                .state,
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::AlreadyOff {
                    cubby: SledExpungeRecordedCubby {
                        slot: 0,
                        source: SledExpungeSpSlotSource::AtCreation(
                            SledExpungeCreationSpSlotSource::Inventory,
                        ),
                    },
                },
            },
        );

        let powered_off = TestRack::at_sim_gimlet(&db, 1).await;
        let powered_off_request = powered_off.insert_powering_off(&db).await;
        let mgs = powered_off.mgs_discovery(both);
        assert_eq!(
            task.run_passes(
                db.opctx(),
                async |_| mgs,
                vec![powered_off_request.clone()],
                now_db_precision(),
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::PoweredDown {
                            slot: 1,
                            located: SledExpungeCubbyLocated::Recorded {
                                source: SledExpungeSpSlotSource::AtCreation(
                                    SledExpungeCreationSpSlotSource::Inventory,
                                ),
                            },
                            powered_down: SledPoweredDown::PoweredOff {
                                mgs: first.addr,
                            },
                        }),
                        ..SledExpungeRequestStatus::new(
                            &powered_off_request,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), powered_off_request.id)
                .await
                .expect("read the sled expunge request")
                .state,
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::PoweredOff {
                    cubby: SledExpungeRecordedCubby {
                        slot: 1,
                        source: SledExpungeSpSlotSource::AtCreation(
                            SledExpungeCreationSpSlotSource::Inventory,
                        ),
                    },
                },
            },
        );

        assert!(
            ignition_power(&first, 0).await,
            "the task leaves ignition power on for cubby 0",
        );
        assert!(
            !ignition_power(&first, 1).await,
            "the task powers off cubby 1 through ignition",
        );

        sim.teardown().await.expect("simulated rack was torn down cleanly");
        db.terminate().await;
        logctx.cleanup_successful();
    }

    // TODO-RAINCLAUDE: This shows how the rack-wide check handles a request
    // with no recorded cubby, against a simulated rack behind two MGSes. A
    // sled that is back in the rack is found, recorded and powered off. A sled
    // that isn't in the rack waits while a cubby is unidentified or no MGS
    // returns an ignition list. Once every powered cubby holds another
    // baseboard, the request moves on without a power-off.
    #[tokio::test]
    async fn test_sled_expunge_absent_at_creation() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_absent_at_creation");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &logctx.log;
        let sim = TwoSwitchSimRack::start(
            "test_sled_expunge_absent_at_creation",
            log,
            3,
        )
        .await;
        let both = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];
        // TODO-RAINCLAUDE: The ignition list and a successful power-off both
        // come from the first MGS listed.
        let first = both[0].clone();
        let refusing = RetargetableTcpProxy::bind(ProxyTarget::Refuse, log)
            .await
            .expect("bound a refusing TCP proxy");
        let down = GatewayClient::from_addr(log, refusing.local_addr());
        let gimlet0 = sim_gimlet_baseboard_id(0);
        let gimlet2 = sim_gimlet_baseboard_id(2);

        let reappeared = TestRack {
            target_cubby: None,
            ..TestRack::at_sim_gimlet(&db, 1).await
        };
        let reappeared_request = reappeared.insert_powering_off(&db).await;
        let mgs = reappeared.mgs_discovery(both.clone());
        assert_eq!(
            task.run_passes(
                db.opctx(),
                async |_| mgs,
                vec![reappeared_request.clone()],
                now_db_precision(),
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::PoweredDown {
                            slot: 1,
                            located: SledExpungeCubbyLocated::FoundAfterAbsent,
                            powered_down: SledPoweredDown::PoweredOff {
                                mgs: first.addr,
                            },
                        }),
                        ..SledExpungeRequestStatus::new(
                            &reappeared_request,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), reappeared_request.id)
                .await
                .expect("read the sled expunge request")
                .state,
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::PoweredOff {
                    cubby: SledExpungeRecordedCubby {
                        slot: 1,
                        source: SledExpungeSpSlotSource::FoundAfterAbsent,
                    },
                },
            },
        );

        // TODO-RAINCLAUDE: Cubby 1 was powered off above, so only cubbies 0
        // and 2 are identified from here on. Gimlet 2 doesn't answer, so the
        // check can't rule out a sled in cubby 2.
        sim.simrack.gimlets[2]
            .set_responsiveness(Responsiveness::Unresponsive)
            .await;
        let absent = TestRack::new(&db).await;
        let absent_request = absent.insert_powering_off(&db).await;
        let no_ignition = TestRack::new(&db).await;
        let no_ignition_request = no_ignition.insert_powering_off(&db).await;
        let unidentified = SledExpungePowerOffWait::CubbiesUnidentified {
            search: SledExpungeSearch::AbsentAtCreation,
            cubbies: SledExpungeUnidentifiedCubbies::new(id_ord_map! {
                UnidentifiedCubby {
                    slot: 2,
                    reason: RackScanCubbyUnidentified::ReadFailed {
                        reason: CubbyUnidentified::SpUnreachable {
                            error: NORMALIZED_ERROR.to_owned(),
                        },
                    },
                },
            })
            .expect("one unidentified cubby is a non-empty set"),
        };
        let ignition_unavailable =
            SledExpungePowerOffWait::IgnitionUnavailable {
                search: SledExpungeSearch::AbsentAtCreation,
                failed_attempts: id_ord_map! {
                    SledExpungeMgsFailure {
                        mgs: down.addr,
                        error: NORMALIZED_ERROR.to_owned(),
                    },
                },
            };
        let mgs = MgsDiscovery::Discovered {
            racks: id_ord_map! {
                RackMgs::new(RackGateways {
                    rack_id: absent.rack_id,
                    gateways: both.clone(),
                }),
                RackMgs::new(RackGateways {
                    rack_id: no_ignition.rack_id,
                    gateways: vec![down],
                }),
            },
            rack_id_unknown: IdOrdMap::new(),
        };
        let mut status = task
            .run_passes(
                db.opctx(),
                async |_| mgs,
                vec![absent_request.clone(), no_ignition_request.clone()],
                now_db_precision(),
            )
            .await;
        normalize_status_errors(&mut status);
        assert_eq!(
            status,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::Waiting {
                            wait: unidentified.clone(),
                        }),
                        ..SledExpungeRequestStatus::new(
                            &absent_request,
                            SledExpungeRequestActivity::PowerOffWaiting,
                        )
                    },
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::Waiting {
                            wait: ignition_unavailable,
                        }),
                        ..SledExpungeRequestStatus::new(
                            &no_ignition_request,
                            SledExpungeRequestActivity::PowerOffWaiting,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        let waiting = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), absent_request.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            waiting,
            SledExpungeRequest {
                state: SledExpungeRequestState::PoweringOff {
                    cubby: None,
                    last_error: Some(
                        NeedsAttention::PowerOff(unidentified).to_string()
                    ),
                },
                time_modified: waiting.time_modified,
                generation: absent_request.generation.next(),
                ..absent_request.clone()
            },
        );

        sim.simrack.gimlets[2]
            .set_responsiveness(Responsiveness::Responsive)
            .await;
        let mgs = absent.mgs_discovery(both);
        assert_eq!(
            task.run_passes(
                db.opctx(),
                async |_| mgs,
                vec![waiting.clone()],
                now_db_precision(),
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::Absent {
                            search: SledExpungeSearch::AbsentAtCreation,
                            absence: SledExpungeRackAbsence {
                                mgs: first.addr,
                                other_baseboards: id_ord_map! {
                                    SledCubbyBaseboard {
                                        slot: 0,
                                        baseboard_id: gimlet0,
                                    },
                                    SledCubbyBaseboard {
                                        slot: 2,
                                        baseboard_id: gimlet2,
                                    },
                                },
                            },
                        }),
                        ..SledExpungeRequestStatus::new(
                            &waiting,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), absent_request.id)
                .await
                .expect("read the sled expunge request")
                .state,
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::NotFound {
                    last_known_cubby: None,
                },
            },
        );

        refusing.shutdown().await;
        sim.teardown().await.expect("simulated rack was torn down cleanly");
        db.terminate().await;
        logctx.cleanup_successful();
    }

    // TODO-RAINCLAUDE: This shows each way the rack-wide check finishes the
    // power-off step for a request whose sled isn't in its recorded cubby.
    // The first activation changes no cubby's power, so both of its rack-wide
    // checks see the same rack. Each request is in its own rack.
    #[tokio::test]
    async fn test_sled_expunge_not_in_recorded_cubby() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_not_in_recorded_cubby");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &logctx.log;
        let sim = TwoSwitchSimRack::start(
            "test_sled_expunge_not_in_recorded_cubby",
            log,
            4,
        )
        .await;
        let both = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];
        let first = both[0].clone();
        let gimlet0 = sim_gimlet_baseboard_id(0);
        let gimlet1 = sim_gimlet_baseboard_id(1);
        let gimlet3 = sim_gimlet_baseboard_id(3);
        first
            .client
            .ignition_command(&SpType::Sled, 2, IgnitionCommand::PowerOff)
            .await
            .expect("powered off cubby 2");
        let inventory = SledExpungeSpSlotSource::AtCreation(
            SledExpungeCreationSpSlotSource::Inventory,
        );
        let unreachable = MgsPowerOffFailure::Unidentified {
            reason: CubbyUnidentified::SpUnreachable {
                error: NORMALIZED_ERROR.to_owned(),
            },
        };
        let absence = SledExpungeRackAbsence {
            mgs: first.addr,
            other_baseboards: id_ord_map! {
                SledCubbyBaseboard { slot: 0, baseboard_id: gimlet0.clone() },
                SledCubbyBaseboard { slot: 1, baseboard_id: gimlet1 },
                SledCubbyBaseboard { slot: 3, baseboard_id: gimlet3.clone() },
            },
        };

        // TODO-RAINCLAUDE: `other_baseboard`'s sled is in no cubby, and its
        // recorded cubby 0 holds gimlet 0. `powered_down`'s sled is gimlet 2,
        // whose cubby is unpowered, so no MGS can read it there.
        let other_baseboard =
            TestRack { target_cubby: Some(0), ..TestRack::new(&db).await };
        let other_baseboard_request =
            other_baseboard.insert_powering_off(&db).await;
        let powered_down = TestRack::at_sim_gimlet(&db, 2).await;
        let powered_down_request = powered_down.insert_powering_off(&db).await;
        let mgs = MgsDiscovery::Discovered {
            racks: id_ord_map! {
                RackMgs::new(RackGateways {
                    rack_id: other_baseboard.rack_id,
                    gateways: both.clone(),
                }),
                RackMgs::new(RackGateways {
                    rack_id: powered_down.rack_id,
                    gateways: both.clone(),
                }),
            },
            rack_id_unknown: IdOrdMap::new(),
        };
        let mut status = task
            .run_passes(
                db.opctx(),
                async |_| mgs,
                vec![
                    other_baseboard_request.clone(),
                    powered_down_request.clone(),
                ],
                now_db_precision(),
            )
            .await;
        normalize_status_errors(&mut status);
        assert_eq!(
            status,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::Absent {
                            search: SledExpungeSearch::NotInRecordedCubby {
                                slot: 0,
                                source: inventory,
                                failed_attempts: id_ord_map! {
                                    SledExpungeMgsPowerOffFailure {
                                        mgs: first.addr,
                                        failure:
                                            MgsPowerOffFailure::OtherBaseboardPresent {
                                                found: gimlet0,
                                            },
                                    },
                                },
                            },
                            absence: absence.clone(),
                        }),
                        ..SledExpungeRequestStatus::new(
                            &other_baseboard_request,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::Absent {
                            search: SledExpungeSearch::NotInRecordedCubby {
                                slot: 2,
                                source: inventory,
                                failed_attempts: id_ord_map! {
                                    SledExpungeMgsPowerOffFailure {
                                        mgs: both[0].addr,
                                        failure: unreachable.clone(),
                                    },
                                    SledExpungeMgsPowerOffFailure {
                                        mgs: both[1].addr,
                                        failure: unreachable,
                                    },
                                },
                            },
                            absence,
                        }),
                        ..SledExpungeRequestStatus::new(
                            &powered_down_request,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        for (request, slot) in
            [(&other_baseboard_request, 0), (&powered_down_request, 2)]
        {
            assert_eq!(
                db.datastore()
                    .sled_expunge_request_get(db.opctx(), request.id)
                    .await
                    .expect("read the sled expunge request")
                    .state,
                SledExpungeRequestState::Done {
                    power_off: SledExpungePowerOff::NotFound {
                        last_known_cubby: Some(SledExpungeRecordedCubby {
                            slot,
                            source: inventory,
                        }),
                    },
                },
            );
        }

        // TODO-RAINCLAUDE: `relocated`'s sled is gimlet 3, but its recorded
        // cubby 0 holds gimlet 0. The rack-wide check finds gimlet 3 in cubby
        // 3, which is then recorded and powered off.
        let relocated = TestRack {
            target_cubby: Some(0),
            ..TestRack::at_sim_gimlet(&db, 3).await
        };
        let relocated_request = relocated.insert_powering_off(&db).await;
        let mgs = relocated.mgs_discovery(both);
        assert_eq!(
            task.run_passes(
                db.opctx(),
                async |_| mgs,
                vec![relocated_request.clone()],
                now_db_precision(),
            )
            .await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    SledExpungeRequestStatus {
                        power_check: Some(SledExpungePowerCheck::PoweredDown {
                            slot: 3,
                            located: SledExpungeCubbyLocated::Relocated {
                                recorded_slot: 0,
                            },
                            powered_down: SledPoweredDown::PoweredOff {
                                mgs: first.addr,
                            },
                        }),
                        ..SledExpungeRequestStatus::new(
                            &relocated_request,
                            SledExpungeRequestActivity::Completed,
                        )
                    },
                },
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), relocated_request.id)
                .await
                .expect("read the sled expunge request")
                .state,
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::PoweredOff {
                    cubby: SledExpungeRecordedCubby {
                        slot: 3,
                        source: SledExpungeSpSlotSource::Relocated,
                    },
                },
            },
        );

        let mut powered = Vec::new();
        for slot in 0..4 {
            powered.push((slot, ignition_power(&first, slot).await));
        }
        assert_eq!(
            powered,
            vec![(0, true), (1, true), (2, false), (3, false)],
            "only cubby 3 was powered off by the task",
        );

        sim.teardown().await.expect("simulated rack was torn down cleanly");
        db.terminate().await;
        logctx.cleanup_successful();
    }

    // TODO-RAINCLAUDE: This shows that when three requests in one rack wait,
    // each one names all three unidentified cubbies. The SPs in those cubbies
    // don't answer while the cubbies stay powered, so neither the attempts at
    // the recorded cubbies nor the rack-wide check can identify them.
    #[tokio::test]
    async fn test_sled_expunge_rack_requests_name_unidentified_cubbies() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_rack_requests_name_unidentified_cubbies",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &logctx.log;
        let sim = TwoSwitchSimRack::start(
            "test_sled_expunge_rack_requests_name_unidentified_cubbies",
            log,
            3,
        )
        .await;
        let both = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];
        let rack_id = RackUuid::new_v4();
        let mut requests = Vec::new();
        for slot in 0..3u16 {
            sim.simrack.gimlets[usize::from(slot)]
                .set_responsiveness(Responsiveness::Unresponsive)
                .await;
            requests.push(
                TestSledExpungeRequest {
                    rack_id,
                    sp_slot: Some(slot),
                    ..TestSledExpungeRequest::new(
                        Epoch(u64::from(slot) + 2),
                        SledExpungeRequestStateKind::PoweringOff,
                    )
                }
                .insert(
                    db.datastore(),
                    &BaseboardId {
                        part_number: "test-part".to_string(),
                        serial_number: format!("not-in-the-rack-{slot}"),
                    },
                )
                .await,
            );
        }
        let unreachable = MgsPowerOffFailure::Unidentified {
            reason: CubbyUnidentified::SpUnreachable {
                error: NORMALIZED_ERROR.to_owned(),
            },
        };
        let cubbies = SledExpungeUnidentifiedCubbies::new(
            IdOrdMap::from_iter_unique((0..3).map(|slot| UnidentifiedCubby {
                slot,
                reason: RackScanCubbyUnidentified::ReadFailed {
                    reason: CubbyUnidentified::SpUnreachable {
                        error: NORMALIZED_ERROR.to_owned(),
                    },
                },
            }))
            .expect("each slot is listed once"),
        )
        .expect("three unidentified cubbies are a non-empty set");
        let mut expected = IdOrdMap::new();
        for request in &requests {
            let slot = request
                .state
                .recorded_cubby()
                .expect("each request has a recorded cubby")
                .slot;
            let wait = SledExpungePowerOffWait::CubbiesUnidentified {
                search: SledExpungeSearch::NotInRecordedCubby {
                    slot,
                    source: SledExpungeSpSlotSource::AtCreation(
                        SledExpungeCreationSpSlotSource::Inventory,
                    ),
                    failed_attempts: id_ord_map! {
                        SledExpungeMgsPowerOffFailure {
                            mgs: both[0].addr,
                            failure: unreachable.clone(),
                        },
                        SledExpungeMgsPowerOffFailure {
                            mgs: both[1].addr,
                            failure: unreachable.clone(),
                        },
                    },
                },
                cubbies: cubbies.clone(),
            };
            expected
                .insert_unique(SledExpungeRequestStatus {
                    power_check: Some(SledExpungePowerCheck::Waiting { wait }),
                    ..SledExpungeRequestStatus::new(
                        request,
                        SledExpungeRequestActivity::PowerOffWaiting,
                    )
                })
                .expect("each request is listed once");
        }

        let mgs = MgsDiscovery::Discovered {
            racks: id_ord_map! {
                RackMgs::new(RackGateways { rack_id, gateways: both }),
            },
            rack_id_unknown: IdOrdMap::new(),
        };
        let mut status = task
            .run_passes(db.opctx(), async |_| mgs, requests, now_db_precision())
            .await;
        normalize_status_errors(&mut status);
        assert_eq!(
            status,
            SledExpungeStatus::Listed {
                requests: expected,
                mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                    rack_id_unknown: IdOrdMap::new(),
                },
            },
        );

        sim.teardown().await.expect("simulated rack was torn down cleanly");
        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test that `power_off` re-reads the request before calling MGS.
    ///
    /// In this test, we simulate another Nexus recording an invariant violation
    /// for the request.
    #[tokio::test]
    async fn test_sled_expunge_power_off_rereads_stale_row() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_power_off_rereads_stale_row",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &db.opctx().log;
        let rack =
            TestRack { target_cubby: Some(3), ..TestRack::new(&db).await };
        let powering_off = rack.insert_powering_off(&db).await;
        let violated = db
            .datastore()
            .sled_expunge_request_record_invariant_violation(
                db.opctx(),
                &powering_off,
                "recorded by another Nexus".to_string(),
            )
            .await
            .expect("recorded an invariant violation as another Nexus");
        let SledExpungeRequestUpdateOutcome::Updated { request: violated_row } =
            violated
        else {
            panic!(
                "another Nexus recorded an invariant violation: {violated:?}"
            );
        };
        let refusing = RetargetableTcpProxy::bind(ProxyTarget::Refuse, log)
            .await
            .expect("bound a refusing TCP proxy");
        let unreachable = GatewayClient::from_addr(log, refusing.local_addr());
        let mut progress =
            RequestProgress::new(SledExpungeTaskOperation::FindingMgs);

        assert_eq!(
            task.power_off(
                db.opctx(),
                log,
                &powering_off,
                &RackMgs::new(RackGateways {
                    rack_id: rack.rack_id,
                    gateways: vec![unreachable],
                }),
                &mut progress,
            )
            .await,
            PoweringOffOutcome::Stopped(SledExpungeRequestActivity::Stale {
                current_state: SledExpungeRequestStateKind::InvariantViolation,
            }),
        );
        assert_eq!(progress.power_check, None);
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), powering_off.id)
                .await
                .expect("read the sled expunge request"),
            violated_row
        );

        refusing.shutdown().await;
        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Powering off at a slot ---

    /// Test the scenarios where:
    ///
    /// * Another baseboard was found in the cubby.
    /// * A sled is already in A2.
    /// * An SP that neither MGS can reach.
    /// * Failing over to a second MGS.
    /// * A sled that's already Ignition powered-off.
    #[tokio::test]
    async fn test_power_off_sled_at_slot() {
        let logctx = dev::test_setup_log("test_power_off_sled_at_slot");
        let log = &logctx.log;
        let sim =
            TwoSwitchSimRack::start("test_power_off_sled_at_slot", log, 2)
                .await;
        let up0 = GatewayClient::from_addr(log, sim.mgs0.address());
        let up1 = GatewayClient::from_addr(log, sim.mgs1.address());
        let refusing = RetargetableTcpProxy::bind(ProxyTarget::Refuse, log)
            .await
            .expect("bound a refusing TCP proxy");
        let down = GatewayClient::from_addr(log, refusing.local_addr());
        let sled0 = sim_gimlet_baseboard_id(0);
        let sled1 = sim_gimlet_baseboard_id(1);

        let rack_id = RackUuid::new_v4();

        // Another baseboard was found in the cubby.
        let both = RackMgs::new(RackGateways {
            rack_id,
            gateways: vec![up0.clone(), up1.clone()],
        });
        assert_eq!(
            both.power_off_sled_at_slot(log, &sled1, 0).await,
            PowerOffAtSlotOutcome::NotPoweredOff {
                failed_attempts: id_ord_map! {
                    SledExpungeMgsPowerOffFailure {
                        mgs: up0.addr,
                        failure: MgsPowerOffFailure::OtherBaseboardPresent {
                            found: sled0.clone(),
                        },
                    },
                },
            },
        );
        assert!(ignition_power(&up0, 0).await, "cubby 0 stays powered");

        // A sled is already in A2.
        let only_up0 =
            RackMgs::new(RackGateways { rack_id, gateways: vec![up0.clone()] });
        up0.client
            .sp_power_state_set(&SpType::Sled, 0, PowerState::A2)
            .await
            .expect("put sim gimlet 0 in A2");
        assert_eq!(
            only_up0.power_off_sled_at_slot(log, &sled0, 0).await,
            PowerOffAtSlotOutcome::PoweredDown(SledPoweredDown::AlreadyOff {
                mgs: up0.addr,
            }),
        );
        assert!(ignition_power(&up0, 0).await, "cubby 0 stays powered");

        // An SP that neither MGS can reach.
        sim.simrack.gimlets[1]
            .set_responsiveness(Responsiveness::Unresponsive)
            .await;
        let all = RackMgs::new(RackGateways {
            rack_id,
            gateways: vec![up0.clone(), up1.clone(), down.clone()],
        });
        let mut outcome = all.power_off_sled_at_slot(log, &sled1, 1).await;
        normalize_errors(&mut outcome);
        assert_eq!(
            outcome,
            PowerOffAtSlotOutcome::NotPoweredOff {
                failed_attempts: id_ord_map! {
                    SledExpungeMgsPowerOffFailure {
                        mgs: down.addr,
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentified::MgsRequestFailed {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                    SledExpungeMgsPowerOffFailure {
                        mgs: up0.addr,
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentified::SpUnreachable {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                    SledExpungeMgsPowerOffFailure {
                        mgs: up1.addr,
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentified::SpUnreachable {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                },
            },
        );
        sim.simrack.gimlets[1]
            .set_responsiveness(Responsiveness::Responsive)
            .await;

        // Failing over to a second MGS.
        //
        // `power_off_sled_at_slot` tries MGSes in the order they're listed, so
        // the first proxy refuses connections and the second one forwards to
        // switch 0's MGS. This way, the first MGS always fails and the second
        // one powers the sled off.
        let down_proxy = RetargetableTcpProxy::bind(ProxyTarget::Refuse, log)
            .await
            .expect("bound a TCP proxy");
        let up_proxy = RetargetableTcpProxy::bind(
            ProxyTarget::Forward(sim.mgs0.address().into()),
            log,
        )
        .await
        .expect("bound a TCP proxy");
        let failover = RackMgs::new(RackGateways {
            rack_id,
            gateways: vec![
                GatewayClient::from_addr(log, down_proxy.local_addr()),
                GatewayClient::from_addr(log, up_proxy.local_addr()),
            ],
        });
        assert_eq!(
            failover.power_off_sled_at_slot(log, &sled1, 1).await,
            PowerOffAtSlotOutcome::PoweredDown(SledPoweredDown::PoweredOff {
                mgs: up_proxy.local_addr(),
            }),
        );
        assert!(!ignition_power(&up0, 1).await, "cubby 1 is unpowered");
        assert!(ignition_power(&up0, 0).await, "cubby 0 stays powered");
        // A sled that's already Ignition powered-off.
        //
        // Once ignition has cut the sled's power, neither MGS can reach its SP,
        // so a second power-off attempt finds it unidentified.
        let mut outcome = only_up0.power_off_sled_at_slot(log, &sled1, 1).await;
        normalize_errors(&mut outcome);
        assert_eq!(
            outcome,
            PowerOffAtSlotOutcome::NotPoweredOff {
                failed_attempts: id_ord_map! {
                    SledExpungeMgsPowerOffFailure {
                        mgs: up0.addr,
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentified::SpUnreachable {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                },
            },
        );
        refusing.shutdown().await;
        down_proxy.shutdown().await;
        up_proxy.shutdown().await;
        sim.teardown().await.expect("simulated rack was torn down cleanly");
        logctx.cleanup_successful();
    }

    // --- Rack-wide scan ---

    // TODO-RAINCLAUDE: Shows that `RackMgs::cubby_scan` falls back to the
    // next MGS when the first one is down, since one MGS's ignition list is
    // enough.
    #[tokio::test]
    async fn test_rack_mgs_cubby_scan() {
        let logctx = dev::test_setup_log("test_rack_mgs_cubby_scan");
        let log = &logctx.log;
        let sim =
            TwoSwitchSimRack::start("test_rack_mgs_cubby_scan", log, 2).await;
        let up1 = GatewayClient::from_addr(log, sim.mgs1.address());
        let refusing = RetargetableTcpProxy::bind(ProxyTarget::Refuse, log)
            .await
            .expect("bound a refusing TCP proxy");
        let down = GatewayClient::from_addr(log, refusing.local_addr());
        let sled0 = sim_gimlet_baseboard_id(0);
        let sled1 = sim_gimlet_baseboard_id(1);
        let rack_id = RackUuid::new_v4();
        let both_known = id_ord_map! {
            SledCubbyIdentityEntry {
                slot: 0,
                identity: SledCubbyIdentity::Known(sled0),
            },
            SledCubbyIdentityEntry {
                slot: 1,
                identity: SledCubbyIdentity::Known(sled1),
            },
        };

        // TODO-RAINCLAUDE: `down` is tried first and refuses connections, so
        // the ignition list comes from `up1`.
        let one_up = RackMgs::new(RackGateways {
            rack_id,
            gateways: vec![down, up1.clone()],
        });
        assert_eq!(
            one_up.cubby_scan(log).await,
            &RackCubbyScan::Scanned { mgs: up1.addr, identities: both_known },
        );

        refusing.shutdown().await;
        sim.teardown().await.expect("simulated rack was torn down cleanly");
        logctx.cleanup_successful();
    }

    // --- Expunging step ---

    // TODO-RAINCLAUDE: This shows what happens when the expunge fails right
    // after the request advances to `expunging`. The activity reports the
    // error, `last_error` isn't written, and `instance_watcher` and
    // `blueprint_planner` are still activated.
    #[tokio::test]
    async fn test_sled_expunge_error_after_advance() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_error_after_advance");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &db.opctx().log;
        let rack =
            TestRack { target_cubby: Some(3), ..TestRack::new(&db).await };
        let listed = rack.insert_powering_off(&db).await;
        // TODO-RAINCLAUDE: Set the sled row's state directly, bypassing the
        // transition checks, so that the expunge in `drive_expunging` fails.
        let conn = db
            .datastore()
            .pool_connection_for_tests()
            .await
            .expect("got a database connection");
        diesel::update(sled_dsl::sled)
            .filter(sled_dsl::id.eq(rack.sled_id.into_untyped_uuid()))
            .set(sled_dsl::sled_state.eq(SledState::Decommissioned))
            .execute_async(&*conn)
            .await
            .expect("set the sled's state");
        let power_off = SledExpungePowerOff::PoweredOff {
            cubby: listed
                .state
                .recorded_cubby()
                .expect("the powering_off request has a recorded cubby"),
        };

        let mut progress =
            RequestProgress::new(SledExpungeTaskOperation::SendingPowerOff);
        let outcome = task
            .advance_to_expunging(
                db.opctx(),
                log,
                &listed,
                power_off,
                &mut progress,
            )
            .await;
        let expunging = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), listed.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            outcome,
            PoweringOffOutcome::AdvancedToExpunging {
                expunging: expunging.clone(),
                power_off,
            },
        );

        let activity = task
            .drive_expunging(
                db.opctx(),
                log,
                &expunging,
                power_off,
                &mut progress,
            )
            .await;
        let complete_error = db
            .datastore()
            .sled_expunge_request_complete(db.opctx(), &expunging)
            .await
            .expect_err("a decommissioned sled refuses the expunge");
        assert_eq!(
            activity,
            SledExpungeRequestActivity::OperationFailed {
                error: format!(
                    "{}: {}",
                    SledExpungeTaskOperation::Completing.description(),
                    InlineErrorChain::new(&complete_error),
                ),
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), listed.id)
                .await
                .expect("read the sled expunge request"),
            expunging,
        );
        task.activators.instance_watcher.assert_activated(
            "a failed expunge may have committed, so it activates \
             instance_watcher",
        );
        task.activators.blueprint_planner.assert_activated(
            "a failed expunge may have committed, so it activates \
             blueprint_planner",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Whole activations ---

    #[tokio::test]
    async fn test_sled_expunge_drives_requests_independently() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_drives_requests_independently",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let mut task = sled_expunge_task_without_mgs(&db);
        let mut expected = IdOrdMap::new();

        let removed = TestRack::new(&db).await;
        removed.propose_removal(&db).await;
        removed.tq(&db).ack_all_prepares(2).await;
        let removed_request = removed
            .insert_request(
                &db,
                2,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        let no_mgs_text =
            NeedsAttention::PowerOff(SledExpungePowerOffWait::NoMgs)
                .to_string();
        expected
            .insert_unique(SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::NoMgs,
                }),
                ..SledExpungeRequestStatus::new(
                    &removed_request,
                    SledExpungeRequestActivity::PowerOffWaiting,
                )
            })
            .expect("request IDs are unique");

        let powering_off = TestRack::new(&db).await;
        powering_off.propose_removal(&db).await;
        powering_off.tq(&db).commit(2).await;
        let powering_off_request = powering_off
            .insert_request(&db, 2, SledExpungeRequestStateKind::PoweringOff)
            .await;
        expected
            .insert_unique(SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::NoMgs,
                }),
                ..SledExpungeRequestStatus::new(
                    &powering_off_request,
                    SledExpungeRequestActivity::PowerOffWaiting,
                )
            })
            .expect("request IDs are unique");

        let missing_config = TestRack::new(&db).await;
        let missing_config_request = missing_config
            .insert_request(
                &db,
                9,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        expected
            .insert_unique(SledExpungeRequestStatus::new(
                &missing_config_request,
                SledExpungeRequestActivity::InvariantViolation {
                    reason: InvariantViolationReason::TqRemovalConfigMissing {
                        tq_epoch: Epoch(9),
                    }
                    .to_string(),
                },
            ))
            .expect("request IDs are unique");

        let expunged_out_of_band = TestRack::new(&db).await;
        expunged_out_of_band.propose_removal(&db).await;
        expunged_out_of_band.tq(&db).commit(2).await;
        let expunged_out_of_band_request = expunged_out_of_band
            .insert_request(&db, 2, SledExpungeRequestStateKind::Expunging)
            .await;
        db.datastore()
            .sled_set_policy_to_expunged(
                db.opctx(),
                &authz::Sled::new(
                    authz::FLEET,
                    expunged_out_of_band.sled_id,
                    LookupType::by_id(expunged_out_of_band.sled_id),
                ),
            )
            .await
            .expect("expunged the sled");
        let out_of_band_power_off = expunged_out_of_band_request
            .state
            .settled_power_off()
            .expect("an expunging request has a power-off");
        let already_expunged_text =
            InvariantViolationReason::SledAlreadyExpunged {
                tq_epoch: expunged_out_of_band_request.tq_epoch,
                power_off: out_of_band_power_off,
            }
            .to_string();
        expected
            .insert_unique(SledExpungeRequestStatus::new(
                &expunged_out_of_band_request,
                SledExpungeRequestActivity::InvariantViolation {
                    reason: already_expunged_text.clone(),
                },
            ))
            .expect("request IDs are unique");

        let expunging = TestRack::new(&db).await;
        expunging.propose_removal(&db).await;
        expunging.tq(&db).commit(2).await;
        let expunging_request = expunging
            .insert_request(&db, 2, SledExpungeRequestStateKind::Expunging)
            .await;
        expected
            .insert_unique(SledExpungeRequestStatus::new(
                &expunging_request,
                SledExpungeRequestActivity::Completed,
            ))
            .expect("request IDs are unique");

        let (_, sled_before) = LookupPath::new(db.opctx(), db.datastore())
            .sled_id(expunging.sled_id)
            .fetch()
            .await
            .expect("fetched the sled before the activation");

        match task.actually_activate(db.opctx(), now_db_precision()).await {
            SledExpungeStatus::Listed {
                requests,
                mgs_discovery: SledExpungeMgsDiscovery::Failed { .. },
            } => {
                assert_eq!(requests, expected);
            }
            other @ (SledExpungeStatus::ListError { .. }
            | SledExpungeStatus::Listed {
                mgs_discovery:
                    SledExpungeMgsDiscovery::NotDone
                    | SledExpungeMgsDiscovery::Discovered { .. },
                ..
            }) => panic!("MGS discovery failed: {other:?}"),
        }
        task.activators.instance_watcher.assert_activated(
            "completing the expunging request activates instance_watcher",
        );
        task.activators.blueprint_planner.assert_activated(
            "completing the expunging request activates blueprint_planner",
        );
        let advanced = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), removed_request.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            advanced,
            SledExpungeRequest {
                state: SledExpungeRequestState::PoweringOff {
                    cubby: removed_request.state.recorded_cubby(),
                    last_error: Some(no_mgs_text.clone()),
                },
                time_modified: advanced.time_modified,
                time_state_updated: advanced.time_state_updated,
                generation: removed_request.generation.next().next(),
                ..removed_request.clone()
            },
        );
        let waiting = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), powering_off_request.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            waiting,
            SledExpungeRequest {
                state: SledExpungeRequestState::PoweringOff {
                    cubby: powering_off_request.state.recorded_cubby(),
                    last_error: Some(no_mgs_text),
                },
                time_modified: waiting.time_modified,
                generation: powering_off_request.generation.next(),
                ..powering_off_request.clone()
            },
        );
        let violated = db
            .datastore()
            .sled_expunge_request_get(
                db.opctx(),
                expunged_out_of_band_request.id,
            )
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            violated,
            SledExpungeRequest {
                state: SledExpungeRequestState::InvariantViolation {
                    power_off: SledExpungePowerOffProgress::Settled(
                        out_of_band_power_off,
                    ),
                    reason: already_expunged_text,
                },
                time_modified: violated.time_modified,
                time_state_updated: violated.time_modified,
                generation: expunged_out_of_band_request.generation.next(),
                ..expunged_out_of_band_request.clone()
            },
        );
        let done = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), expunging_request.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            done,
            SledExpungeRequest {
                state: SledExpungeRequestState::Done {
                    power_off: expunging_request
                        .state
                        .settled_power_off()
                        .expect("an expunging request has a power-off"),
                },
                time_modified: done.time_modified,
                time_state_updated: done.time_modified,
                generation: expunging_request.generation.next(),
                ..expunging_request.clone()
            },
        );
        let (_, sled_after) = LookupPath::new(db.opctx(), db.datastore())
            .sled_id(expunging.sled_id)
            .fetch()
            .await
            .expect("fetched the expunged sled");
        // TODO-RAINCLAUDE: This checks the policy and state rather than the
        // whole sled row, because `Sled`'s `policy` and `state` fields are
        // private to nexus-db-model, so the test can't build the expected row
        // from `sled_before` with struct update syntax.
        assert_eq!(sled_after.policy(), SledPolicy::Expunged);
        assert_eq!(sled_after.state(), sled_before.state());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Timeouts ---

    const STALLED_POWER_CHECK: SledExpungePowerCheck =
        SledExpungePowerCheck::PoweredDown {
            slot: 3,
            located: SledExpungeCubbyLocated::Recorded {
                source: SledExpungeSpSlotSource::AtCreation(
                    SledExpungeCreationSpSlotSource::Inventory,
                ),
            },
            powered_down: SledPoweredDown::PoweredOff {
                mgs: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 12225, 0, 0),
            },
        };

    // TODO-RAINCLAUDE: The power-off result for the requests that the
    // timeout test's driver advances to `expunging`.
    const SETTLED_POWER_OFF: SledExpungePowerOff =
        SledExpungePowerOff::PoweredOff {
            cubby: SledExpungeRecordedCubby {
                slot: 3,
                source: SledExpungeSpSlotSource::AtCreation(
                    SledExpungeCreationSpSlotSource::Inventory,
                ),
            },
        };

    /// A driver for the timeout test.
    ///
    /// For the stalled request, `PowerOffDriver::drive` records
    /// `stall_operation` and `STALLED_POWER_CHECK` in its progress, then never
    /// completes. For every other request, it records when the request finished
    /// and returns `AdvancedToExpunging` immediately.
    struct StallingPowerOffDriver {
        stalled: SledExpungeRequestUuid,
        stall_operation: SledExpungeTaskOperation,
        finished: Mutex<Vec<(SledExpungeRequestUuid, Instant)>>,
    }

    impl StallingPowerOffDriver {
        fn new(
            stalled: &SledExpungeRequest,
            stall_operation: SledExpungeTaskOperation,
        ) -> Self {
            Self {
                stalled: stalled.id,
                stall_operation,
                finished: Mutex::new(Vec::new()),
            }
        }
    }

    impl PowerOffDriver for StallingPowerOffDriver {
        async fn drive(
            &self,
            request: &SledExpungeRequest,
            progress: &mut RequestProgress,
        ) -> PoweringOffOutcome {
            if request.id == self.stalled {
                progress.operation = self.stall_operation;
                progress.power_check = Some(STALLED_POWER_CHECK);
                std::future::pending::<()>().await;
            }
            self.finished
                .lock()
                .expect("the finished list is not poisoned")
                .push((request.id, Instant::now()));
            PoweringOffOutcome::AdvancedToExpunging {
                expunging: SledExpungeRequest {
                    state: SledExpungeRequestState::Expunging {
                        power_off: SETTLED_POWER_OFF,
                        last_error: None,
                    },
                    ..request.clone()
                },
                power_off: SETTLED_POWER_OFF,
            }
        }
    }

    /// Test that a stalling request doesn't hold up any others.
    #[tokio::test(start_paused = true)]
    async fn test_sled_expunge_stalled_request_does_not_block_others() {
        let log = Logger::root(Discard, o!());
        let now = now_db_precision();
        let stalled = SledExpungeRequest {
            id: SledExpungeRequestUuid::new_v4(),
            rack_id: RackUuid::new_v4(),
            sled_id: SledUuid::new_v4(),
            hw_baseboard_id: DbBaseboardUuid::new_v4(),
            baseboard_id: BaseboardId {
                part_number: "913-0000019".to_string(),
                serial_number: "BRM42220001".to_string(),
            },
            tq_epoch: Epoch(2),
            state: SledExpungeRequestState::PoweringOff {
                cubby: Some(SledExpungeRecordedCubby {
                    slot: 3,
                    source: SledExpungeSpSlotSource::AtCreation(
                        SledExpungeCreationSpSlotSource::Inventory,
                    ),
                }),
                last_error: None,
            },
            time_created: now,
            time_modified: now,
            time_state_updated: now,
            generation: SledExpungeRequestGeneration::new(),
        };
        let healthy = SledExpungeRequest {
            id: SledExpungeRequestUuid::new_v4(),
            ..stalled.clone()
        };
        let driver = StallingPowerOffDriver::new(
            &stalled,
            SledExpungeTaskOperation::AdvancingToExpunging,
        );
        let started = Instant::now();

        // The healthy request finishes at `started`. Then Tokio advances the
        // clock to `started + POWER_OFF_PER_REQUEST_TIMEOUT`, and the stalled
        // request times out.
        let (stopped, advanced) = power_off_pass(
            &log,
            vec![
                PowerOffPassRequest {
                    listed: stalled.clone(),
                    current: stalled.clone(),
                    progress: RequestProgress::new(
                        SledExpungeTaskOperation::FindingMgs,
                    ),
                },
                PowerOffPassRequest {
                    listed: healthy.clone(),
                    current: healthy.clone(),
                    progress: RequestProgress::new(
                        SledExpungeTaskOperation::FindingMgs,
                    ),
                },
            ],
            &driver,
        )
        .await;
        assert_eq!(
            driver
                .finished
                .into_inner()
                .expect("the finished list is not poisoned"),
            vec![(healthy.id, started)],
        );
        assert_eq!(Instant::now() - started, POWER_OFF_PER_REQUEST_TIMEOUT);

        assert_eq!(
            stopped,
            vec![SledExpungeRequestStatus {
                power_check: Some(STALLED_POWER_CHECK),
                ..SledExpungeRequestStatus::new(
                    &stalled,
                    SledExpungeRequestActivity::PowerOffTimedOut {
                        operation:
                            SledExpungeTaskOperation::AdvancingToExpunging,
                    },
                )
            }],
        );
        assert_eq!(
            advanced
                .into_iter()
                .map(|request| request.current)
                .collect::<Vec<_>>(),
            vec![SledExpungeRequest {
                state: SledExpungeRequestState::Expunging {
                    power_off: SETTLED_POWER_OFF,
                    last_error: None,
                },
                ..healthy.clone()
            }],
        );
    }
}
