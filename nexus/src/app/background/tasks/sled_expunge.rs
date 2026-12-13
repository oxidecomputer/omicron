// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The background task that drives operator-requested sled expunges.
//!
//! For more information, see RFD 747.

use crate::app::background::Activator;
use crate::app::background::BackgroundTask;
use crate::app::sled_expunge_mgs::RackMgs;
use chrono::DateTime;
use chrono::Utc;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream;
use iddqd::IdOrdMap;
use internal_dns_resolver::Resolver;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::SledExpungeRequestCompleteOutcome;
use nexus_db_queries::db::datastore::SledExpungeRequestUpdateOutcome;
use nexus_db_queries::db::datastore::SledTqRemovalStatusOutcome;
use nexus_networking::GatewaysByRack;
use nexus_networking::UnknownGateway;
use nexus_sled_expunge::InvariantViolationReason;
use nexus_sled_expunge::NeedsAttention;
use nexus_sled_expunge::PowerOffAttemptDecision;
use nexus_sled_expunge::PowerOffRecordedCubbyDecision;
use nexus_sled_expunge::RackCheckDecision;
use nexus_sled_expunge::RackCubbyScan;
use nexus_sled_expunge::SledExpungeScanPresence;
use nexus_sled_expunge::TqDecision;
use nexus_types::internal_api::background::SledExpungeCubbyProvenance;
use nexus_types::internal_api::background::SledExpungeMgsDiscovery;
use nexus_types::internal_api::background::SledExpungeMgsFailure;
use nexus_types::internal_api::background::SledExpungePowerCheck;
use nexus_types::internal_api::background::SledExpungePowerOffWait;
use nexus_types::internal_api::background::SledExpungeRackCheckReason;
use nexus_types::internal_api::background::SledExpungeRequestActivity;
use nexus_types::internal_api::background::SledExpungeRequestStatus;
use nexus_types::internal_api::background::SledExpungeStatus;
use nexus_types::internal_api::background::SledExpungeTaskOperation;
use nexus_types::sled_expunge::SledExpungePowerOff;
use nexus_types::sled_expunge::SledExpungePowerOffOutcome;
use nexus_types::sled_expunge::SledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeRequestState;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use omicron_common::api::external::Error;
use omicron_common::now_db_precision;
use omicron_common::policy::NEXUS_REDUNDANCY;
use omicron_uuid_kinds::RackUuid;
use serde_json::json;
use slog::Logger;
use slog::debug;
use slog::error;
use slog::info;
use slog::o;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::sync::Arc;
use std::time::Duration;

/// Maximum concurrency for requests driven at once.
const MAX_CONCURRENT_REQUESTS: usize = 16;

/// Timeout for the power-off pass of a single request.
///
/// This is set above the worst case of about 120 seconds. (The MGS client
/// timeout is 15s.)
///
/// * If we do a rack-wide check, it can take up to 90 seconds:
///   * 15s x 2 MGSes for the ignition list.
///   * 15s x 2 MGSes for `sp_get`s, which run in parallel across cubbies.
///   * 15s x 2 MGSes for Ignition power off.
/// * If we don't do a rack-wide check, it can take up to 60 seconds:
///   * 15s x 2 MGSes for `sp_get`.
///   * 15s x 2 MGSes for Ignition power off.
/// * If the sled isn't seen in its recorded cubby, it can take up to 120
///   seconds:
///   * 15s x 2 MGSes for `sp_get` in the recorded cubby.
///   * 90s for the rack-wide check, as above.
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
    /// is needed. In production, it is always [`MgsDiscovery::discover`]; in
    /// tests it is used to inject fake addresses.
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
        // too complicated. As part of building the abstraction recommended by
        // RFD 704, we should look at simplifying this down to a single pass per
        // activation.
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
                    power_off: _,
                    last_error: _,
                } => {
                    to_expunge.push(ExpungePassRequest {
                        current: request.clone(),
                        listed: request,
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
                Self::power_off_pass(&opctx.log, to_power_off, &driver).await;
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

    // --- Trust quorum pass ---

    /// Runs the trust quorum pass.
    async fn trust_quorum_pass(
        &self,
        opctx: &OpContext,
        waiting: Vec<SledExpungeRequest>,
        now: DateTime<Utc>,
    ) -> (Vec<SledExpungeRequestStatus>, Vec<PowerOffPassRequest>) {
        let mut driven = stream::iter(waiting)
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
            .buffer_unordered(MAX_CONCURRENT_REQUESTS);

        let mut stopped = Vec::new();
        let mut advanced = Vec::new();
        while let Some((request, progress, outcome)) = driven.next().await {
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

    /// Runs the trust quorum step for a sled expunge request.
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
        let decision =
            TqDecision::for_status(status, now - request.time_created);
        let activity = match decision {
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
                    "sled removed from trust quorum, and will be powered off \
                     in this activation's power-off pass"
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
            TqDecision::AbortKindPrehistoric => {
                error!(
                    log,
                    "the rack membership change to remove this sled was \
                     aborted with the prehistoric abort kind (only aborts \
                     recorded before sled expunge requests existed can have \
                     this kind)"
                );
                self.record_invariant_violation(
                    opctx,
                    log,
                    request,
                    InvariantViolationReason::TqRemovalAbortKindPrehistoric {
                        tq_epoch: request.tq_epoch,
                    },
                    progress,
                )
                .await
            }
            TqDecision::AbortKindCoordinatorNotInService => {
                error!(
                    log,
                    "the rack membership change to remove this sled was \
                     aborted because its coordinator was not in service \
                     (the coordinator is always an in-service sled, and \
                     members of the latest configuration can't be expunged)"
                );
                self.record_invariant_violation(
                    opctx,
                    log,
                    request,
                    InvariantViolationReason::TqRemovalAbortKindCoordinatorNotInService {
                        tq_epoch: request.tq_epoch,
                    },
                    progress,
                )
                .await
            }
        };
        WaitingForTrustQuorumOutcome::Stopped(activity)
    }

    // --- Power-off pass ---

    /// Runs the power-off pass.
    async fn power_off_pass<D: PowerOffDriver>(
        log: &Logger,
        requests: Vec<PowerOffPassRequest>,
        driver: &D,
    ) -> (Vec<SledExpungeRequestStatus>, Vec<ExpungePassRequest>) {
        let mut driven = stream::iter(requests)
            .map(|request| async move {
                let PowerOffPassRequest { listed, current, mut progress } =
                    request;
                let result = tokio::time::timeout(
                    POWER_OFF_PER_REQUEST_TIMEOUT,
                    driver.drive(&current, &mut progress),
                )
                .await;
                let outcome = match result {
                    Ok(outcome) => outcome,
                    Err(_) => {
                        let log = request_log(log, &current);
                        let operation = progress.operation;
                        error!(
                            log,
                            "sled could not be powered off within the \
                             timeout (will attempt to power off again on \
                             the next activation)";
                            "timeout" => ?POWER_OFF_PER_REQUEST_TIMEOUT,
                            "operation" => operation.description(),
                        );
                        PoweringOffOutcome::Stopped(
                            SledExpungeRequestActivity::PowerOffTimedOut {
                                operation,
                            },
                        )
                    }
                };
                (listed, progress, outcome)
            })
            .buffer_unordered(MAX_CONCURRENT_REQUESTS);

        let mut stopped = Vec::new();
        let mut advanced = Vec::new();
        while let Some((listed, progress, outcome)) = driven.next().await {
            match outcome {
                PoweringOffOutcome::Stopped(activity) => {
                    stopped.push(SledExpungeRequestStatus {
                        power_check: progress.power_check,
                        ..SledExpungeRequestStatus::new(&listed, activity)
                    });
                }
                PoweringOffOutcome::AdvancedToExpunging(expunging) => {
                    advanced.push(ExpungePassRequest {
                        listed,
                        current: expunging,
                        progress,
                    });
                }
            }
        }
        (stopped, advanced)
    }

    /// Runs the power-off step for a sled expunge request.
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
                "cannot power off the sled: no MGS found for the sled's rack";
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

    /// Powers off a request's sled through `rack_mgs`.
    ///
    /// This re-reads the request first, and stops if another Nexus has moved
    /// the request out of `powering_off`. If the cubby isn't known, there's a
    /// different baseboard in it, or the cubby's corresponding SP couldn't
    /// be read, this runs a rack-wide check to find the target baseboard.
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
        //
        // If a duelling Nexus advances the request after this re-read, we send
        // a power-off for a sled that is already off, which does nothing. Then,
        // we lose the CAS and report `Stale`.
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
        if current.state.kind() != SledExpungeRequestStateKind::PoweringOff {
            return PoweringOffOutcome::Stopped(stale_activity(
                log,
                progress.operation,
                &current,
            ));
        }
        let target = &current.baseboard_id;

        // Without a recorded cubby, we don't know which slot to send the
        // power-off to, so we have to do a rack-wide check to find the
        // baseboard.
        //
        // If `power_off_via_rack_check` finds the sled during the rack-wide
        // check, it powers the sled off itself, using the identity and power
        // state that the scan just read. This avoids having to read the SP a
        // second time.
        let Some(cubby) = current.state.recorded_cubby() else {
            return self
                .power_off_via_rack_check(
                    opctx,
                    log,
                    &current,
                    rack_mgs,
                    SledExpungeRackCheckReason::AbsentAtCreation,
                    progress,
                )
                .await;
        };
        progress.operation = SledExpungeTaskOperation::SendingPowerOff;
        let outcome =
            rack_mgs.power_off_sled_at_slot(log, target, cubby.slot).await;
        match PowerOffRecordedCubbyDecision::for_outcome(cubby, outcome) {
            PowerOffRecordedCubbyDecision::AdvanceOrWait(decision) => {
                // We found the sled in the same cubby that was recorded
                // previously. Either advance the expunge request to expunging
                // if the sled is now powered off, or wait if powering it off
                // failed.
                self.apply_power_off_attempt(
                    opctx, log, &current, decision, progress,
                )
                .await
            }
            PowerOffRecordedCubbyDecision::CheckRack(check_reason) => {
                // We don't know where the baseboard is, so we have to do a
                // rack-wide scan.
                info!(
                    log,
                    "the sled was not found while attempting to power it off \
                     in its previously-recorded cubby, checking the whole rack";
                    "slot" => cubby.slot,
                );
                self.power_off_via_rack_check(
                    opctx,
                    log,
                    &current,
                    rack_mgs,
                    check_reason,
                    progress,
                )
                .await
            }
        }
    }

    /// Runs the rack-wide check to locate a baseboard, then powers off the
    /// baseboard if necessary.
    ///
    /// This is called if the cubby isn't currently known, there's a different
    /// baseboard in it, or the cubby's corresponding SP couldn't be read.
    async fn power_off_via_rack_check(
        &self,
        opctx: &OpContext,
        log: &Logger,
        current: &SledExpungeRequest,
        rack_mgs: &RackMgs,
        check_reason: SledExpungeRackCheckReason,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        let target = &current.baseboard_id;
        progress.operation = SledExpungeTaskOperation::CheckingRack;
        let presence = match rack_mgs.get_or_scan_cubbies(&opctx.log).await {
            RackCubbyScan::Completed { mgs, prior_failures, identities } => {
                // We successfully obtained an Ignition list. Use it to
                // determine where the sled is located.
                SledExpungeScanPresence::for_scan(
                    target,
                    *mgs,
                    prior_failures,
                    identities,
                )
            }
            RackCubbyScan::IgnitionUnavailable { failed_attempts } => {
                // We were unable to obtain an Ignition list. We've got to wait
                // until we have one.
                return self
                    .record_power_off_wait(
                        opctx,
                        log,
                        current,
                        SledExpungePowerOffWait::IgnitionUnavailable {
                            check_reason,
                            failed_attempts: failed_attempts.clone(),
                        },
                        progress,
                    )
                    .await;
            }
        };
        let decision = RackCheckDecision::for_check(check_reason, presence);
        match decision {
            RackCheckDecision::Advance { check_reason, absence } => {
                // We've determined that the sled isn't running. The request can
                // move on to `expunging`.
                info!(
                    log,
                    "sled not found powered on in any sled cubby, advancing \
                     the request to expunging";
                    "mgs_addr" => %absence.mgs,
                );
                progress.power_check = Some(SledExpungePowerCheck::Absent {
                    check_reason,
                    absence,
                });
                // `NotFound` can also mean that a Nexus requested that the sled
                // be powered off via Ignition, but lost the CAS race for the
                // advance to `expunging`, so the sled is still in its cubby. We
                // accept this because the sled is powered off either way.
                let power_off = SledExpungePowerOff::NotFound {
                    last_known_cubby: current.state.recorded_cubby(),
                };
                return self
                    .advance_to_expunging(
                        opctx, log, current, power_off, progress,
                    )
                    .await;
            }
            RackCheckDecision::Wait(wait) => {
                // At least one cubby couldn't be identified, so the sled may
                // still be running there. We've got to wait until we have
                // positive identification.
                return self
                    .record_power_off_wait(opctx, log, current, wait, progress)
                    .await;
            }
            RackCheckDecision::RecordCubbyAndPowerOff {
                cubby,
                provenance,
                power,
            } => {
                // We found the sled in another cubby, so record it and power
                // the sled off (if it isn't in A2).
                info!(
                    log,
                    "rack-wide check found the sled in a sled cubby, \
                     recording that cubby";
                    "slot" => cubby.slot,
                    "provenance" => ?provenance,
                );
                progress.operation = SledExpungeTaskOperation::RecordingSpSlot;
                let result = self
                    .datastore
                    .sled_expunge_request_record_sp_slot(opctx, current, cubby)
                    .await;
                let recorded = match WriteOutcome::new(log, progress, result) {
                    WriteOutcome::Updated(recorded) => recorded,
                    WriteOutcome::Stopped(activity) => {
                        return PoweringOffOutcome::Stopped(activity);
                    }
                };

                progress.operation = SledExpungeTaskOperation::SendingPowerOff;
                let outcome =
                    rack_mgs.power_off_found_sled(log, cubby.slot, power).await;
                let decision = PowerOffAttemptDecision::for_outcome(
                    cubby, provenance, outcome,
                );
                self.apply_power_off_attempt(
                    opctx, log, &recorded, decision, progress,
                )
                .await
            }
            RackCheckDecision::PowerOffInRecordedCubby { cubby, power } => {
                // During the rack-wide scan, the sled was found in its recorded
                // cubby after all, so power it off there.
                info!(
                    log,
                    "rack-wide check found the sled in its recorded cubby, \
                     powering it off there";
                    "slot" => cubby.slot,
                );
                progress.operation = SledExpungeTaskOperation::SendingPowerOff;
                let outcome =
                    rack_mgs.power_off_found_sled(log, cubby.slot, power).await;
                let decision = PowerOffAttemptDecision::for_outcome(
                    cubby,
                    SledExpungeCubbyProvenance::Recorded {
                        source: cubby.source,
                    },
                    outcome,
                );
                self.apply_power_off_attempt(
                    opctx, log, current, decision, progress,
                )
                .await
            }
        }
    }

    /// Applies `decision`, made after a power-off attempt.
    async fn apply_power_off_attempt(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        decision: PowerOffAttemptDecision,
        progress: &mut RequestProgress,
    ) -> PoweringOffOutcome {
        match decision {
            PowerOffAttemptDecision::Advance { cubby, provenance, success } => {
                // The sled is powered down, so the request moves on to
                // `expunging`.
                let power_off =
                    SledExpungePowerOff::for_success(success.kind, cubby);
                progress.power_check =
                    Some(SledExpungePowerCheck::PoweredDown {
                        slot: cubby.slot,
                        provenance,
                        success,
                    });
                self.advance_to_expunging(
                    opctx, log, request, power_off, progress,
                )
                .await
            }
            PowerOffAttemptDecision::Wait(wait) => {
                // We were unable to power the sled down. We've got to wait
                // until the next activation.
                self.record_power_off_wait(opctx, log, request, wait, progress)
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
        /// The number of times an advance to `expunging` is retried after
        /// another Nexus only updates `last_error`.
        ///
        /// Each other Nexus writes `last_error` at most once per activation, so
        /// one retry per other Nexus is sufficient.
        const MAX_ADVANCE_RETRIES: usize = NEXUS_REDUNDANCY - 1;

        progress.operation = SledExpungeTaskOperation::AdvancingToExpunging;
        let outcome = SledExpungePowerOffOutcome::from(power_off);

        // Retry the advance in the following race:
        //
        // 1. This Nexus reads the request at generation N and powers off the
        //    sled.
        // 2. Meanwhile, another Nexus fails to make progress on the same
        //    request and writes `last_error`, which moves the row to
        //    generation N+1.
        // 3. This Nexus's advance to `expunging`, a compare-and-swap on
        //    generation N, comes back stale.
        //
        // If the row is exactly one generation ahead and still `powering_off`
        // with the same recorded cubby, only `last_error` changed, retry the
        // advance against the current row. Any other change continues to be
        // treated as stale.
        //
        // Without the retry, the request would stay in `powering_off` with the
        // sled already off. In the next activation, this task would fall back
        // to the rack-wide check, which can fail due to unidentified cubbies
        // elsewhere in the rack, causing the expunge state machine to be stuck
        // indefinitely.
        //
        // (There are still cases where we could get stuck indefinitely, e.g.,
        // if this Nexus powers off the sled but writing to crdb fails due to a
        // network issue. We acknowledge this risk; fixing it is quite difficult
        // given the nature of Ignition.)
        let mut current = request.clone();
        let mut retries = 0;
        let result = loop {
            let result = self
                .datastore
                .sled_expunge_request_to_expunging(opctx, &current, outcome)
                .await;
            match result {
                Ok(SledExpungeRequestUpdateOutcome::Stale {
                    current: newer,
                }) if retries < MAX_ADVANCE_RETRIES
                    && is_still_powering_off_in_same_cubby(
                        &current, &newer,
                    ) =>
                {
                    retries += 1;
                    info!(
                        log,
                        "another Nexus wrote last_error after this power-off, \
                         retrying the advance to expunging";
                        "retry" => retries,
                        "retries_remaining" => MAX_ADVANCE_RETRIES - retries,
                    );
                    current = newer;
                }
                Ok(
                    update @ (SledExpungeRequestUpdateOutcome::Updated {
                        ..
                    }
                    | SledExpungeRequestUpdateOutcome::Stale { .. }),
                ) => break Ok(update),
                Err(error) => break Err(error),
            }
        };
        let expunging = match WriteOutcome::new(log, progress, result) {
            WriteOutcome::Updated(expunging) => expunging,
            WriteOutcome::Stopped(activity) => {
                return PoweringOffOutcome::Stopped(activity);
            }
        };
        info!(
            log,
            "power-off step finished, expunging the sled in this \
             activation's expunge pass";
            "power_off_outcome" => power_off.label(),
        );
        PoweringOffOutcome::AdvancedToExpunging(expunging)
    }

    // --- Expunge pass ---

    /// Runs the expunge pass.
    async fn expunge_pass(
        &self,
        opctx: &OpContext,
        requests: Vec<ExpungePassRequest>,
    ) -> Vec<SledExpungeRequestStatus> {
        stream::iter(requests)
            .map(|request| async move {
                let ExpungePassRequest { listed, current, mut progress } =
                    request;
                let log = request_log(&opctx.log, &current);
                let activity = self
                    .drive_expunging(opctx, &log, &current, &mut progress)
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

    /// Runs the expunge step for a sled expunge request.
    async fn drive_expunging(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        progress: &mut RequestProgress,
    ) -> SledExpungeRequestActivity {
        progress.operation = SledExpungeTaskOperation::Completing;
        let outcome =
            self.datastore.sled_expunge_request_complete(opctx, request).await;
        match outcome {
            Ok(SledExpungeRequestCompleteOutcome::Completed) => {
                info!(log, "sled expunged, request completed");
                self.activators.activate_after_expunge();
                SledExpungeRequestActivity::Completed
            }
            Ok(SledExpungeRequestCompleteOutcome::Stale { current }) => {
                stale_activity(log, progress.operation, &current)
            }
            Ok(SledExpungeRequestCompleteOutcome::SledAlreadyExpunged) => {
                // This cannot happen other than through a backdoor expunge or
                // other system modification.
                error!(
                    log,
                    "sled was expunged outside this request, recording an \
                     invariant violation"
                );
                self.record_invariant_violation(
                    opctx,
                    log,
                    request,
                    InvariantViolationReason::SledAlreadyExpunged {
                        tq_epoch: request.tq_epoch,
                        power_off: request.state.settled_power_off().expect(
                            "the expunge pass only drives requests in \
                             `expunging`",
                        ),
                    },
                    progress,
                )
                .await
            }
            Err(error) => {
                // The expunge may have committed even though we received an
                // error (e.g., error 40003 statement_completion_unknown), so
                // activate the post-expunge tasks here as well.
                self.activators.activate_after_expunge();
                operation_failed_activity(log, progress, &error)
            }
        }
    }

    // --- Helpers ---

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

/// The background tasks that perform actions after the sled expunge background
/// task changes the system.
pub struct SledExpungeActivators {
    /// An activator for the instance watcher task.
    ///
    /// Once a sled is marked expunged (the last step in this background task),
    /// this task is woken up to mark any VMMs on this sled as failed.
    pub instance_watcher: Activator,

    /// An activator for the blueprint planner.
    ///
    /// Once a sled is marked expunged (the last step in this background task),
    /// a new blueprint must be planned to relocate Omicron zones, clean up
    /// resources, etc.
    pub blueprint_planner: Activator,
}

impl SledExpungeActivators {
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

    fn activate_after_expunge(&self) {
        self.instance_watcher.activate();
        self.blueprint_planner.activate();
    }
}

/// The result of [`SledExpunge::drive_waiting_for_trust_quorum`].
enum WaitingForTrustQuorumOutcome {
    /// The state machine stopped here for now.
    Stopped(SledExpungeRequestActivity),
    /// The request advanced to the power-off step.
    AdvancedToPoweringOff(SledExpungeRequest),
}

/// The result of [`SledExpunge::drive_powering_off`].
#[derive(Debug, PartialEq)]
enum PoweringOffOutcome {
    /// The state machine stopped here for now.
    Stopped(SledExpungeRequestActivity),
    /// The request advanced to the expunging step.
    AdvancedToExpunging(SledExpungeRequest),
}

/// Progress tracking for requests.
#[derive(Debug, PartialEq, Eq)]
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

#[derive(Debug, PartialEq, Eq)]
struct ExpungePassRequest {
    listed: SledExpungeRequest,
    current: SledExpungeRequest,
    progress: RequestProgress,
}

/// Drives one request through the power-off pass.
///
/// The only production impl is [`ActivationDriver`]; tests pass in a driver
/// that stalls, for timeout testing.
///
/// This is a trait rather than an async closure (`AsyncFn`) because rustc
/// can't establish a `Send` bound for it.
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

/// Returns `true` if all of the following are true:
///
/// * Both `current` and `ours` are in the `powering_off` state.
/// * Both `current` and `ours` have the same recorded cubby.
/// * `current` is exactly one generation ahead of `ours`.
/// * `last_error` might (or might not) be different in `current` vs `ours`.
///
/// The goal of this function is to be able to positively record the fact that
/// this Nexus powered off a sled, even if another Nexus errored out and bumped
/// the request's generation up in between.
///
/// TODO: This is a bit too strict: if a sled is moved twice, that is positive
/// evidence that it was turned off after removal from TQ. But none of the sled
/// expunge state machine uses this as evidence right now.
fn is_still_powering_off_in_same_cubby(
    ours: &SledExpungeRequest,
    current: &SledExpungeRequest,
) -> bool {
    if current.generation != ours.generation.next() {
        return false;
    }
    let SledExpungeRequestState::PoweringOff {
        cubby: ours_cubby,
        last_error: _,
    } = &ours.state
    else {
        return false;
    };
    let SledExpungeRequestState::PoweringOff {
        cubby: current_cubby,
        last_error: _,
    } = &current.state
    else {
        return false;
    };
    ours_cubby == current_cubby
}

fn request_log(log: &Logger, request: &SledExpungeRequest) -> Logger {
    log.new(o!(
        "sled_expunge_request_id" => request.id.to_string(),
        "sled_id" => request.sled_id.to_string(),
        "tq_epoch" => request.tq_epoch.0,
        "state" => request.state.kind().to_string(),
    ))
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

fn stale_activity(
    log: &Logger,
    operation: SledExpungeTaskOperation,
    current: &SledExpungeRequest,
) -> SledExpungeRequestActivity {
    info!(
        log,
        "sled expunge request changed concurrently, leaving it to the next \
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
    use gateway_types::component::SpIdentifier;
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
    use nexus_networking::GatewayClient;
    use nexus_networking::RackGateways;
    use nexus_sled_expunge::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
    use nexus_sled_expunge::SledCubbyIdentity;
    use nexus_sled_expunge::SledCubbyIdentityEntry;
    use nexus_sled_expunge::SledPowerReading;
    use nexus_types::external_api::sled::SledPolicy;
    use nexus_types::internal_api::background::MgsPowerOffSuccess;
    use nexus_types::internal_api::background::MgsPowerOffSuccessKind;
    use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
    use nexus_types::internal_api::background::SledExpungeRackAbsence;
    use nexus_types::sled_expunge::CubbyUnidentifiedReason;
    use nexus_types::sled_expunge::IgnitionCommandFailure;
    use nexus_types::sled_expunge::MgsPowerOffFailure;
    use nexus_types::sled_expunge::PowerOffAtSlotOutcome;
    use nexus_types::sled_expunge::RackScanCubbyUnidentifiedReason;
    use nexus_types::sled_expunge::SledCubbyBaseboard;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeMgsReadFailure;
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
    use sled_hardware_types::BaseboardId;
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
        let ignition =
            mgs.ignition_list().await.expect("listed ignition state");
        let info = ignition
            .get(&SpIdentifier { typ: SpType::Sled, slot })
            .expect("ignition reports the sled cubby");
        match info.details {
            SpIgnition::Present { power, .. } => power,
            SpIgnition::Absent => {
                panic!("ignition reports cubby {slot} present")
            }
        }
    }

    const NORMALIZED_ERROR: &str = "<normalized>";

    fn normalize_status_errors(status: &mut SledExpungeStatus) {
        match status {
            SledExpungeStatus::ListError { error: _ } => {}
            SledExpungeStatus::Listed { requests, mgs_discovery: _ } => {
                for mut request in requests.iter_mut() {
                    match &mut request.power_check {
                        None => {}
                        Some(SledExpungePowerCheck::Absent {
                            check_reason,
                            absence,
                        }) => {
                            normalize_check_reason_errors(check_reason);
                            normalize_mgs_errors(&mut absence.prior_failures);
                            for mut baseboard in
                                absence.other_baseboards.iter_mut()
                            {
                                normalize_read_errors(
                                    &mut baseboard.prior_failures,
                                );
                            }
                        }
                        Some(SledExpungePowerCheck::PoweredDown {
                            slot: _,
                            provenance,
                            success,
                        }) => {
                            normalize_provenance_errors(provenance);
                            normalize_attempt_errors(
                                &mut success.prior_failures,
                            );
                        }
                        Some(SledExpungePowerCheck::Waiting { wait }) => {
                            normalize_wait_errors(wait)
                        }
                    }
                }
            }
        }
    }

    fn normalize_wait_errors(wait: &mut SledExpungePowerOffWait) {
        match wait {
            SledExpungePowerOffWait::NoMgs => {}
            SledExpungePowerOffWait::NotPoweredOff {
                slot: _,
                provenance,
                failed_attempts,
            } => {
                normalize_provenance_errors(provenance);
                normalize_attempt_errors(failed_attempts);
            }
            SledExpungePowerOffWait::IgnitionUnavailable {
                check_reason,
                failed_attempts,
            } => {
                normalize_check_reason_errors(check_reason);
                normalize_mgs_errors(failed_attempts);
            }
            SledExpungePowerOffWait::CubbiesUnidentified {
                check_reason,
                cubbies,
            } => {
                normalize_check_reason_errors(check_reason);
                let mut normalized = IdOrdMap::from(cubbies.clone());
                for mut cubby in normalized.iter_mut() {
                    match &mut cubby.reason {
                        RackScanCubbyUnidentifiedReason::ReadFailed {
                            failed_attempts,
                        } => normalize_read_errors(failed_attempts),
                        RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                            ..
                        } => {}
                    }
                }
                *cubbies = SledExpungeUnidentifiedCubbies::new(normalized)
                    .expect("normalizing error texts keeps every cubby");
            }
        }
    }

    fn normalize_check_reason_errors(
        check_reason: &mut SledExpungeRackCheckReason,
    ) {
        match check_reason {
            SledExpungeRackCheckReason::AbsentAtCreation => {}
            SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                slot: _,
                source: _,
                failed_attempts,
            } => normalize_attempt_errors(failed_attempts),
        }
    }

    fn normalize_mgs_errors(failures: &mut IdOrdMap<SledExpungeMgsFailure>) {
        for mut failure in failures.iter_mut() {
            failure.error = NORMALIZED_ERROR.to_owned();
        }
    }

    fn normalize_provenance_errors(
        provenance: &mut SledExpungeCubbyProvenance,
    ) {
        match provenance {
            SledExpungeCubbyProvenance::Recorded { source: _ } => {}
            SledExpungeCubbyProvenance::FoundAfterAbsent {
                scan_read_failures,
            }
            | SledExpungeCubbyProvenance::Relocated {
                recorded_slot: _,
                scan_read_failures,
            } => normalize_read_errors(scan_read_failures),
        }
    }

    fn normalize_read_errors(
        failures: &mut IdOrdMap<SledExpungeMgsReadFailure>,
    ) {
        for mut failure in failures.iter_mut() {
            match &mut failure.reason {
                CubbyUnidentifiedReason::MgsRequestFailed { error }
                | CubbyUnidentifiedReason::SpUnreachable { error } => {
                    *error = NORMALIZED_ERROR.to_owned()
                }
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
                        CubbyUnidentifiedReason::MgsRequestFailed { error }
                        | CubbyUnidentifiedReason::SpUnreachable { error },
                } => *error = NORMALIZED_ERROR.to_owned(),
                MgsPowerOffFailure::IgnitionPowerOffFailed { reason } => {
                    match reason {
                        IgnitionCommandFailure::MgsRequestFailed { error }
                        | IgnitionCommandFailure::SwitchSpRequestFailed {
                            error,
                        } => *error = NORMALIZED_ERROR.to_owned(),
                    }
                }
                MgsPowerOffFailure::OtherBaseboardPresent { .. } => {}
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
        let both_mgs = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];

        // For setting state it doesn't matter which MGS we reach the SP via,
        // since there's a unified sp-sim view across both MGSes. But for the
        // assertions in the test it does, since the sled expunge task tries
        // the MGSes in the order they're listed.
        let first_mgs = both_mgs[0].clone();
        first_mgs
            .client
            .sp_power_state_set()
            .type_(SpType::Sled)
            .slot(0)
            .body(PowerState::A2)
            .send()
            .await
            .expect("put sim gimlet 0 in A2");

        let already_off = TestRack::at_sim_gimlet(&db, 0).await;
        let already_off_request = already_off.insert_powering_off(&db).await;
        let mgs = already_off.mgs_discovery(both_mgs.clone());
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
                            provenance: SledExpungeCubbyProvenance::Recorded {
                                source: SledExpungeSpSlotSource::AtCreation(
                                    SledExpungeCreationSpSlotSource::Inventory,
                                ),
                            },
                            success: MgsPowerOffSuccess {
                                mgs: first_mgs.addr,
                                kind: MgsPowerOffSuccessKind::AlreadyOff,
                                prior_failures: IdOrdMap::new(),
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
        let mgs = powered_off.mgs_discovery(both_mgs);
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
                            provenance: SledExpungeCubbyProvenance::Recorded {
                                source: SledExpungeSpSlotSource::AtCreation(
                                    SledExpungeCreationSpSlotSource::Inventory,
                                ),
                            },
                            success: MgsPowerOffSuccess {
                                mgs: first_mgs.addr,
                                kind: MgsPowerOffSuccessKind::PoweredOff,
                                prior_failures: IdOrdMap::new(),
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
            ignition_power(&first_mgs, 0).await,
            "the task leaves the sled in cubby 0 powered on",
        );
        assert!(
            !ignition_power(&first_mgs, 1).await,
            "the task powers off the sled in cubby 1 through ignition",
        );

        sim.teardown().await.expect("simulated rack was torn down cleanly");
        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test that for a request with no recorded cubby, the sled expunge
    /// background task performs a rack-wide power check.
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

        // This represents both MGSes in discovery (and therefore search) order.
        let both_mgs = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];
        // The ignition list and a successful power-off both come from the first
        // MGS.
        let first_mgs = both_mgs[0].clone();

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
        let mgs = reappeared.mgs_discovery(both_mgs.clone());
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
                            provenance:
                                SledExpungeCubbyProvenance::FoundAfterAbsent {
                                    scan_read_failures: IdOrdMap::new(),
                                },
                            success: MgsPowerOffSuccess {
                                mgs: first_mgs.addr,
                                kind: MgsPowerOffSuccessKind::PoweredOff,
                                prior_failures: IdOrdMap::new(),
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

        // The sled in cubby 1 was powered off above, so only cubbies 0 and 2
        // are identified from here on. We make it so that gimlet 2 doesn't
        // answer, so the rack-wide check can't confirm the sled we're
        // concerned about isn't in cubby 2.
        sim.simrack.gimlets[2]
            .set_responsiveness(Responsiveness::Unresponsive)
            .await;
        let absent = TestRack::new(&db).await;
        let absent_request = absent.insert_powering_off(&db).await;
        let no_ignition = TestRack::new(&db).await;
        let no_ignition_request = no_ignition.insert_powering_off(&db).await;
        let unidentified = SledExpungePowerOffWait::CubbiesUnidentified {
            check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
            cubbies: SledExpungeUnidentifiedCubbies::new(id_ord_map! {
                UnidentifiedCubby {
                    slot: 2,
                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsReadFailure {
                                mgs: first_mgs.addr,
                                reason: CubbyUnidentifiedReason::SpUnreachable {
                                    error: NORMALIZED_ERROR.to_owned(),
                                },
                            },
                            SledExpungeMgsReadFailure {
                                mgs: both_mgs[1].addr,
                                reason: CubbyUnidentifiedReason::SpUnreachable {
                                    error: NORMALIZED_ERROR.to_owned(),
                                },
                            },
                        },
                    },
                },
            })
            .expect("passed in a non-empty set"),
        };
        let ignition_unavailable =
            SledExpungePowerOffWait::IgnitionUnavailable {
                check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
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
                    gateways: both_mgs.clone(),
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

        // Restore gimlet 2 back to response.
        sim.simrack.gimlets[2]
            .set_responsiveness(Responsiveness::Responsive)
            .await;
        let mgs = absent.mgs_discovery(both_mgs);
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
                            check_reason:
                                SledExpungeRackCheckReason::AbsentAtCreation,
                            absence: SledExpungeRackAbsence {
                                mgs: first_mgs.addr,
                                prior_failures: IdOrdMap::new(),
                                other_baseboards: id_ord_map! {
                                    SledCubbyBaseboard {
                                        slot: 0,
                                        baseboard_id: gimlet0,
                                        prior_failures: IdOrdMap::new(),
                                    },
                                    SledCubbyBaseboard {
                                        slot: 2,
                                        baseboard_id: gimlet2,
                                        prior_failures: IdOrdMap::new(),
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

    /// Tests both ways the rack-wide check can resolve the power-off step for a
    /// request whose sled isn't seen in its recorded cubby: the sled isn't
    /// powered on in any cubby, or it's in another cubby.
    #[tokio::test]
    async fn test_sled_expunge_not_seen_in_recorded_cubby() {
        let logctx =
            dev::test_setup_log("test_sled_expunge_not_seen_in_recorded_cubby");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &logctx.log;
        let sim = TwoSwitchSimRack::start(
            "test_sled_expunge_not_seen_in_recorded_cubby",
            log,
            4,
        )
        .await;
        let both_mgs = vec![
            GatewayClient::from_addr(log, sim.mgs0.address()),
            GatewayClient::from_addr(log, sim.mgs1.address()),
        ];
        let first_mgs = both_mgs[0].clone();
        let gimlet0 = sim_gimlet_baseboard_id(0);
        let gimlet1 = sim_gimlet_baseboard_id(1);
        let gimlet3 = sim_gimlet_baseboard_id(3);
        first_mgs
            .client
            .ignition_command()
            .type_(SpType::Sled)
            .slot(2)
            .command(IgnitionCommand::PowerOff)
            .send()
            .await
            .expect("powered off the sled in cubby 2");
        let inventory = SledExpungeSpSlotSource::AtCreation(
            SledExpungeCreationSpSlotSource::Inventory,
        );
        let unreachable = MgsPowerOffFailure::Unidentified {
            reason: CubbyUnidentifiedReason::SpUnreachable {
                error: NORMALIZED_ERROR.to_owned(),
            },
        };
        let absence = SledExpungeRackAbsence {
            mgs: first_mgs.addr,
            prior_failures: IdOrdMap::new(),
            other_baseboards: id_ord_map! {
                SledCubbyBaseboard {
                    slot: 0,
                    baseboard_id: gimlet0,
                    prior_failures: IdOrdMap::new(),
                },
                SledCubbyBaseboard {
                    slot: 1,
                    baseboard_id: gimlet1,
                    prior_failures: IdOrdMap::new(),
                },
                SledCubbyBaseboard {
                    slot: 3,
                    baseboard_id: gimlet3,
                    prior_failures: IdOrdMap::new(),
                },
            },
        };

        // `powered_down`'s sled is gimlet 2, which Ignition has powered off, so
        // MGS will fail to read it.
        let powered_down = TestRack::at_sim_gimlet(&db, 2).await;
        let powered_down_request = powered_down.insert_powering_off(&db).await;
        let mgs = powered_down.mgs_discovery(both_mgs.clone());
        let mut status = task
            .run_passes(
                db.opctx(),
                async |_| mgs,
                vec![powered_down_request.clone()],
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
                            check_reason:
                                SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                                    slot: 2,
                                    source: inventory,
                                    failed_attempts: id_ord_map! {
                                        SledExpungeMgsPowerOffFailure {
                                            mgs: first_mgs.addr,
                                            failure: unreachable.clone(),
                                        },
                                        SledExpungeMgsPowerOffFailure {
                                            mgs: both_mgs[1].addr,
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
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), powered_down_request.id)
                .await
                .expect("read the sled expunge request")
                .state,
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::NotFound {
                    last_known_cubby: Some(SledExpungeRecordedCubby {
                        slot: 2,
                        source: inventory,
                    }),
                },
            },
        );

        // `relocated`'s sled is gimlet 3, but its recorded cubby 0 has gimlet 0
        // in it. In the rack-wide check, gimlet 3 is found in cubby 3, which is
        // then recorded and powered off.
        let relocated = TestRack {
            target_cubby: Some(0),
            ..TestRack::at_sim_gimlet(&db, 3).await
        };
        let relocated_request = relocated.insert_powering_off(&db).await;
        let mgs = relocated.mgs_discovery(both_mgs);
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
                            provenance: SledExpungeCubbyProvenance::Relocated {
                                recorded_slot: 0,
                                scan_read_failures: IdOrdMap::new(),
                            },
                            success: MgsPowerOffSuccess {
                                mgs: first_mgs.addr,
                                kind: MgsPowerOffSuccessKind::PoweredOff,
                                prior_failures: IdOrdMap::new(),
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
            powered.push((slot, ignition_power(&first_mgs, slot).await));
        }
        assert_eq!(
            powered,
            vec![(0, true), (1, true), (2, false), (3, false)],
            "the task powers off only the sled in cubby 3",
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

    /// Tests that advancing to `expunging` after a power-off still succeeds
    /// when another Nexus has only written `last_error` in the meantime, and
    /// stays stale when another Nexus has recorded a different cubby.
    #[tokio::test]
    async fn test_sled_expunge_advance_retries_after_last_error() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_advance_retries_after_last_error",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &db.opctx().log;

        // Another Nexus writes `last_error` after we read the request, so our
        // copy is one generation behind. The advance still goes through,
        // because the power-off it records still stands.
        let rack =
            TestRack { target_cubby: Some(3), ..TestRack::new(&db).await };
        let ours = rack.insert_powering_off(&db).await;
        let cubby = ours
            .state
            .recorded_cubby()
            .expect("the powering_off request has a recorded cubby");
        let written = db
            .datastore()
            .sled_expunge_request_set_last_error(
                db.opctx(),
                &ours,
                "written by another Nexus".to_string(),
            )
            .await
            .expect("wrote last_error as another Nexus");
        let SledExpungeRequestUpdateOutcome::Updated { request: _ } = written
        else {
            panic!("another Nexus wrote last_error: {written:?}");
        };
        let mut progress =
            RequestProgress::new(SledExpungeTaskOperation::SendingPowerOff);
        let outcome = task
            .advance_to_expunging(
                db.opctx(),
                log,
                &ours,
                SledExpungePowerOff::PoweredOff { cubby },
                &mut progress,
            )
            .await;
        let expunging = db
            .datastore()
            .sled_expunge_request_get(db.opctx(), ours.id)
            .await
            .expect("read the sled expunge request");
        assert_eq!(
            expunging.state.kind(),
            SledExpungeRequestStateKind::Expunging,
        );
        assert_eq!(outcome, PoweringOffOutcome::AdvancedToExpunging(expunging));

        // Simulate the situation where two writes occur before our advance.
        // This is an ABA race which the generation number protects against.
        // (But see the doc comment for
        // `is_still_powering_off_in_same_cubby` -- a sled moving twice is
        // positive evidence that it was turned off after TQ removal. It's not
        // evidence we act on at the moment, though.)
        let rack =
            TestRack { target_cubby: Some(3), ..TestRack::new(&db).await };
        let ours = rack.insert_powering_off(&db).await;
        let cubby = ours
            .state
            .recorded_cubby()
            .expect("the powering_off request has a recorded cubby");
        let mut latest = ours.clone();
        for n in 0..2 {
            let written = db
                .datastore()
                .sled_expunge_request_set_last_error(
                    db.opctx(),
                    &latest,
                    format!("written by another Nexus ({n})"),
                )
                .await
                .expect("wrote last_error as another Nexus");
            let SledExpungeRequestUpdateOutcome::Updated { request } = written
            else {
                panic!("another Nexus wrote last_error: {written:?}");
            };
            latest = request;
        }
        let mut progress =
            RequestProgress::new(SledExpungeTaskOperation::SendingPowerOff);
        let outcome = task
            .advance_to_expunging(
                db.opctx(),
                log,
                &ours,
                SledExpungePowerOff::PoweredOff { cubby },
                &mut progress,
            )
            .await;
        assert_eq!(
            outcome,
            PoweringOffOutcome::Stopped(SledExpungeRequestActivity::Stale {
                current_state: SledExpungeRequestStateKind::PoweringOff,
            }),
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), ours.id)
                .await
                .expect("read the sled expunge request"),
            latest,
        );

        // Another Nexus records a different cubby instead. Our power-off was
        // for the old cubby, so our data is stale.
        let rack =
            TestRack { target_cubby: Some(3), ..TestRack::new(&db).await };
        let ours = rack.insert_powering_off(&db).await;
        let cubby = ours
            .state
            .recorded_cubby()
            .expect("the powering_off request has a recorded cubby");
        let relocated = db
            .datastore()
            .sled_expunge_request_record_sp_slot(
                db.opctx(),
                &ours,
                SledExpungeRecordedCubby {
                    slot: 5,
                    source: SledExpungeSpSlotSource::Relocated,
                },
            )
            .await
            .expect("recorded a new cubby as another Nexus");
        let SledExpungeRequestUpdateOutcome::Updated { request: relocated } =
            relocated
        else {
            panic!("another Nexus recorded a new cubby: {relocated:?}");
        };
        let mut progress =
            RequestProgress::new(SledExpungeTaskOperation::SendingPowerOff);
        let outcome = task
            .advance_to_expunging(
                db.opctx(),
                log,
                &ours,
                SledExpungePowerOff::PoweredOff { cubby },
                &mut progress,
            )
            .await;
        assert_eq!(
            outcome,
            PoweringOffOutcome::Stopped(SledExpungeRequestActivity::Stale {
                current_state: SledExpungeRequestStateKind::PoweringOff,
            }),
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), ours.id)
                .await
                .expect("read the sled expunge request"),
            relocated,
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Powering off at a slot ---

    /// Replaces the error text in each failed attempt with
    /// `NORMALIZED_ERROR`.
    ///
    /// Avoids having to try and compare error texts. We can't compare them
    /// directly for equality because they contain ephemeral details like MGS
    /// addresses. Besides, we're mostly interested in the failure
    /// kinds/baseboards etc.
    fn normalize_errors(outcome: &mut PowerOffAtSlotOutcome) {
        let attempts = match outcome {
            PowerOffAtSlotOutcome::PoweredDown(success) => {
                &mut success.prior_failures
            }
            PowerOffAtSlotOutcome::NotPoweredOff { failed_attempts } => {
                failed_attempts
            }
        };
        normalize_attempt_errors(attempts);
    }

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
        assert!(
            ignition_power(&up0, 0).await,
            "the sled in cubby 0 stays powered on"
        );

        // A sled is already in A2.
        let only_up0 =
            RackMgs::new(RackGateways { rack_id, gateways: vec![up0.clone()] });
        up0.client
            .sp_power_state_set()
            .type_(SpType::Sled)
            .slot(0)
            .body(PowerState::A2)
            .send()
            .await
            .expect("put sim gimlet 0 in A2");
        assert_eq!(
            only_up0.power_off_sled_at_slot(log, &sled0, 0).await,
            PowerOffAtSlotOutcome::PoweredDown(MgsPowerOffSuccess {
                mgs: up0.addr,
                kind: MgsPowerOffSuccessKind::AlreadyOff,
                prior_failures: IdOrdMap::new()
            }),
        );
        assert!(
            ignition_power(&up0, 0).await,
            "the sled in cubby 0 stays powered on"
        );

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
                            reason: CubbyUnidentifiedReason::MgsRequestFailed {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                    SledExpungeMgsPowerOffFailure {
                        mgs: up0.addr,
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentifiedReason::SpUnreachable {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                    SledExpungeMgsPowerOffFailure {
                        mgs: up1.addr,
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentifiedReason::SpUnreachable {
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
        let mut outcome = failover.power_off_sled_at_slot(log, &sled1, 1).await;
        normalize_errors(&mut outcome);
        assert_eq!(
            outcome,
            PowerOffAtSlotOutcome::PoweredDown(MgsPowerOffSuccess {
                mgs: up_proxy.local_addr(),
                kind: MgsPowerOffSuccessKind::PoweredOff,
                prior_failures: id_ord_map! {
                    SledExpungeMgsPowerOffFailure {
                        mgs: down_proxy.local_addr(),
                        failure: MgsPowerOffFailure::Unidentified {
                            reason: CubbyUnidentifiedReason::MgsRequestFailed {
                                error: NORMALIZED_ERROR.to_owned(),
                            },
                        },
                    },
                },
            }),
        );
        assert!(
            !ignition_power(&up0, 1).await,
            "the sled in cubby 1 is powered off"
        );
        assert!(
            ignition_power(&up0, 0).await,
            "the sled in cubby 0 stays powered on"
        );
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
                            reason: CubbyUnidentifiedReason::SpUnreachable {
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

    /// Tests that `RackMgs::get_or_scan_cubbies` falls back to the next MGS
    /// when the first one is down.
    ///
    /// TODO: This should probably live in `sled_expunge_mgs.rs`. It's here for
    /// now because of its reliance on several helpers defined in this module.
    /// We should move those helpers to a common location.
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
                identity: SledCubbyIdentity::Known {
                    baseboard_id: sled0,
                    power: SledPowerReading {
                        mgs: up1.addr,
                        power_state: gateway_types::component::PowerState::A0,
                    },
                    prior_failures: IdOrdMap::new(),
                },
            },
            SledCubbyIdentityEntry {
                slot: 1,
                identity: SledCubbyIdentity::Known {
                    baseboard_id: sled1,
                    power: SledPowerReading {
                        mgs: up1.addr,
                        power_state: gateway_types::component::PowerState::A0,
                    },
                    prior_failures: IdOrdMap::new(),
                },
            },
        };

        // `down` is tried first and refuses connections, so the ignition list
        // comes from `up1`.
        let down_addr = down.addr;
        let one_up = RackMgs::new(RackGateways {
            rack_id,
            gateways: vec![down, up1.clone()],
        });
        let RackCubbyScan::Completed { mgs, prior_failures, identities } =
            one_up.get_or_scan_cubbies(log).await
        else {
            panic!("the scan read up1's ignition list");
        };
        assert_eq!(*mgs, up1.addr);
        assert_eq!(identities, &both_known);
        assert_eq!(
            prior_failures
                .iter()
                .map(|failure| failure.mgs)
                .collect::<Vec<_>>(),
            vec![down_addr],
            "the scan keeps down's ignition list failure",
        );

        refusing.shutdown().await;
        sim.teardown().await.expect("simulated rack was torn down cleanly");
        logctx.cleanup_successful();
    }

    // --- Expunge step ---

    /// Test that if expunge completion fails with an error, the tasks that
    /// depend on it are still activated.
    ///
    /// See the comment under `Err(error)` in [`SledExpunge::drive_expunging`].
    #[tokio::test]
    async fn test_sled_expunge_complete_error_activates_tasks() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_complete_error_activates_tasks",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let task = sled_expunge_task_without_mgs(&db);
        let log = &db.opctx().log;
        let rack =
            TestRack { target_cubby: Some(3), ..TestRack::new(&db).await };
        let listed = rack.insert_powering_off(&db).await;

        // Put the sled in a state it can't otherwise reach (decommissioned
        // while still in service), so that the expunge in `drive_expunging`
        // fails with an internal error. This is a not-very-realistic standin
        // for errors such as a connection lost during `COMMIT`, which is harder
        // to produce in a test.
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
            PoweringOffOutcome::AdvancedToExpunging(expunging.clone()),
        );

        let activity = task
            .drive_expunging(db.opctx(), log, &expunging, &mut progress)
            .await;
        let complete_error = db
            .datastore()
            .sled_expunge_request_complete(db.opctx(), &expunging)
            .await
            .expect_err("a decommissioned sled can't be expunged");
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
        assert_eq!(sled_after.policy(), SledPolicy::Expunged);
        assert_eq!(sled_after.state(), sled_before.state());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Timeouts ---

    const STALLED_POWER_CHECK: SledExpungePowerCheck =
        SledExpungePowerCheck::PoweredDown {
            slot: 3,
            provenance: SledExpungeCubbyProvenance::Recorded {
                source: SledExpungeSpSlotSource::AtCreation(
                    SledExpungeCreationSpSlotSource::Inventory,
                ),
            },
            success: MgsPowerOffSuccess {
                mgs: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 12225, 0, 0),
                kind: MgsPowerOffSuccessKind::PoweredOff,
                prior_failures: IdOrdMap::new(),
            },
        };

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
            PoweringOffOutcome::AdvancedToExpunging(SledExpungeRequest {
                state: SledExpungeRequestState::Expunging {
                    power_off: SETTLED_POWER_OFF,
                    last_error: None,
                },
                ..request.clone()
            })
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
        let (stopped, advanced) = SledExpunge::power_off_pass(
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
            advanced,
            vec![ExpungePassRequest {
                listed: healthy.clone(),
                current: SledExpungeRequest {
                    state: SledExpungeRequestState::Expunging {
                        power_off: SETTLED_POWER_OFF,
                        last_error: None,
                    },
                    ..healthy.clone()
                },
                progress: RequestProgress {
                    operation: SledExpungeTaskOperation::FindingMgs,
                    power_check: None,
                },
            }],
        );
    }
}
