// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The background task that drives operator-requested sled expunges.
//!
//! For more information, see RFD 747.

use crate::app::background::BackgroundTask;
use chrono::DateTime;
use chrono::Utc;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream;
use iddqd::IdOrdMap;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::SledExpungeRequestUpdateOutcome;
use nexus_db_queries::db::datastore::SledTqRemovalStatusOutcome;
use nexus_sled_expunge::InvariantViolationReason;
use nexus_sled_expunge::NeedsAttention;
use nexus_sled_expunge::TqDecision;
use nexus_sled_expunge::decide_tq;
use nexus_types::internal_api::background::SledExpungeRequestActivity;
use nexus_types::internal_api::background::SledExpungeRequestStatus;
use nexus_types::internal_api::background::SledExpungeStatus;
use nexus_types::sled_expunge::SledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use omicron_common::api::external::Error;
use omicron_common::now_db_precision;
use serde_json::json;
use slog::Logger;
use slog::debug;
use slog::error;
use slog::info;
use slog::o;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::sync::Arc;

/// Maximum concurrency for requests driven at once.
///
/// Requests are driven concurrently up to this limit.
const MAX_CONCURRENT_REQUESTS: usize = 16;

pub struct SledExpunge {
    datastore: Arc<DataStore>,
}

impl SledExpunge {
    pub fn new(datastore: Arc<DataStore>) -> Self {
        Self { datastore }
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

        let requests = self.run_passes(opctx, requests, now).await;
        SledExpungeStatus::Listed { requests }
    }

    /// Runs one activation's trust quorum pass.
    async fn run_passes(
        &self,
        opctx: &OpContext,
        // These are unique, but are sorted by (time_created, sled UUID) rather
        // than by the request UUID.
        requests: Vec<SledExpungeRequest>,
        now: DateTime<Utc>,
    ) -> IdOrdMap<SledExpungeRequestStatus> {
        let mut statuses = IdOrdMap::new();
        let mut waiting = Vec::new();
        for request in requests {
            let kind = request.state.kind();
            match kind {
                SledExpungeRequestStateKind::WaitingForTrustQuorum => {
                    waiting.push(request);
                }
                // TODO: Drive the state machine through the other states.
                SledExpungeRequestStateKind::PoweringOff
                | SledExpungeRequestStateKind::Expunging => {
                    statuses
                        .insert_unique(request_status(
                            &request,
                            SledExpungeRequestActivity::NotDrivenYet,
                        ))
                        .expect("requests have unique request IDs");
                }
                SledExpungeRequestStateKind::Done
                | SledExpungeRequestStateKind::Aborted
                | SledExpungeRequestStateKind::InvariantViolation => {
                    // These states should not occur because we expect to only
                    // receive unfinished expunge requests.
                    statuses
                        .insert_unique(internal_error_status(
                            &request_log(&opctx.log, &request),
                            &request,
                            "sorting the listed requests by state",
                            format!(
                                "listed as unfinished, but in state {kind}"
                            ),
                        ))
                        .expect("requests have unique request IDs");
                }
            }
        }

        for status in self.trust_quorum_pass(opctx, waiting, now).await {
            statuses
                .insert_unique(status)
                .expect("requests have unique request IDs");
        }
        statuses
    }

    /// Runs the trust quorum pass.
    ///
    /// Returns the statuses of each request.
    async fn trust_quorum_pass(
        &self,
        opctx: &OpContext,
        waiting: Vec<SledExpungeRequest>,
        now: DateTime<Utc>,
    ) -> IdOrdMap<SledExpungeRequestStatus> {
        let statuses = stream::iter(waiting)
            .map(|request| self.check_tq_removal_status(opctx, request, now))
            .buffer_unordered(MAX_CONCURRENT_REQUESTS)
            .collect::<Vec<_>>()
            .await;
        IdOrdMap::from_iter_unique(statuses)
            .expect("requests have unique request IDs")
    }

    /// Checks a single expunge request's TQ removal status.
    async fn check_tq_removal_status(
        &self,
        opctx: &OpContext,
        request: SledExpungeRequest,
        now: DateTime<Utc>,
    ) -> SledExpungeRequestStatus {
        let log = &request_log(&opctx.log, &request);
        match self
            .drive_waiting_for_trust_quorum(opctx, log, &request, now)
            .await
        {
            WaitingRequestOutcome::AdvancedToPoweringOff(powering_off) => {
                match powering_off.state.kind() {
                    SledExpungeRequestStateKind::PoweringOff => request_status(
                        &request,
                        SledExpungeRequestActivity::AdvancedToPoweringOff,
                    ),
                    // The advance's compare-and-swap can only return a
                    // `powering_off` row, so any other state means there is a
                    // bug in it.
                    state @ (SledExpungeRequestStateKind::WaitingForTrustQuorum
                    | SledExpungeRequestStateKind::Expunging
                    | SledExpungeRequestStateKind::Done
                    | SledExpungeRequestStateKind::Aborted
                    | SledExpungeRequestStateKind::InvariantViolation) => {
                        internal_error_status(
                            log,
                            &request,
                            "advancing to powering_off",
                            format!(
                                "the advance to powering_off returned the \
                                 request in state {state}",
                            ),
                        )
                    }
                }
            }
            WaitingRequestOutcome::Stopped(activity) => {
                request_status(&request, activity)
            }
        }
    }

    async fn drive_waiting_for_trust_quorum(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        now: DateTime<Utc>,
    ) -> WaitingRequestOutcome {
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
                return WaitingRequestOutcome::Stopped(
                    self.record_invariant_violation(
                        opctx,
                        log,
                        request,
                        InvariantViolationReason::TqRemovalConfigMissing {
                            tq_epoch: request.tq_epoch,
                        },
                    )
                    .await,
                );
            }
            Err(error) => {
                return WaitingRequestOutcome::Stopped(step_failed_activity(
                    log,
                    "checking the trust quorum removal status",
                    &error,
                ));
            }
        };
        let activity = match decide_tq(status, now - request.time_created) {
            TqDecision::AdvanceToPoweringOff => {
                let result = self
                    .datastore
                    .sled_expunge_request_to_powering_off(opctx, request)
                    .await;
                match require_updated(log, "advancing to powering_off", result)
                {
                    Ok(powering_off) => {
                        info!(
                            log,
                            "trust quorum removed the sled; advanced the \
                             request to powering_off"
                        );
                        return WaitingRequestOutcome::AdvancedToPoweringOff(
                            powering_off,
                        );
                    }
                    Err(activity) => activity,
                }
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
                )
                .await
            }
            TqDecision::Abort { reason } => {
                self.abort(opctx, log, request, reason).await
            }
        };
        WaitingRequestOutcome::Stopped(activity)
    }

    async fn set_last_error(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        attention: NeedsAttention,
    ) -> SledExpungeRequestActivity {
        let last_error = attention.render();
        // Skip the write when the message hasn't changed, so that
        // `time_modified` indicates when the request last changed.
        if request.state.last_error() == Some(last_error.as_str()) {
            warn!(
                log,
                "sled expunge request still needs attention";
                "last_error" => &last_error,
            );
            return SledExpungeRequestActivity::RemovalStuck { last_error };
        }
        let result = self
            .datastore
            .sled_expunge_request_set_last_error(
                opctx,
                request,
                last_error.clone(),
            )
            .await;
        match require_updated(log, "setting last_error", result) {
            Ok(_) => {
                warn!(
                    log,
                    "sled expunge request needs attention";
                    "last_error" => &last_error,
                );
                SledExpungeRequestActivity::RemovalStuck { last_error }
            }
            Err(activity) => activity,
        }
    }

    async fn abort(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        reason: String,
    ) -> SledExpungeRequestActivity {
        let result = self
            .datastore
            .sled_expunge_request_abort(opctx, request, reason.clone())
            .await;
        match require_updated(log, "aborting the request", result) {
            Ok(_) => {
                info!(
                    log,
                    "the rack membership change that removes the sled was \
                     aborted; aborted the sled expunge request";
                    "reason" => &reason,
                );
                SledExpungeRequestActivity::Aborted { reason }
            }
            Err(activity) => activity,
        }
    }

    async fn record_invariant_violation(
        &self,
        opctx: &OpContext,
        log: &Logger,
        request: &SledExpungeRequest,
        reason: InvariantViolationReason,
    ) -> SledExpungeRequestActivity {
        let reason = reason.render();
        let result = self
            .datastore
            .sled_expunge_request_record_invariant_violation(
                opctx,
                request,
                reason.clone(),
            )
            .await;
        match require_updated(log, "recording an invariant violation", result) {
            Ok(_) => {
                error!(
                    log,
                    "recorded an invariant violation for the sled expunge \
                     request";
                    "reason" => &reason,
                );
                SledExpungeRequestActivity::InvariantViolation { reason }
            }
            Err(activity) => activity,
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

enum WaitingRequestOutcome {
    AdvancedToPoweringOff(SledExpungeRequest),
    Stopped(SledExpungeRequestActivity),
}

fn request_log(log: &Logger, request: &SledExpungeRequest) -> Logger {
    log.new(o!(
        "sled_expunge_request_id" => request.id.to_string(),
        "sled_id" => request.sled_id.to_string(),
        "tq_epoch" => request.tq_epoch.0,
        "state" => request.state.kind().to_string(),
    ))
}

fn internal_error_status(
    log: &Logger,
    request: &SledExpungeRequest,
    step: &str,
    message: String,
) -> SledExpungeRequestStatus {
    let activity =
        step_failed_activity(log, step, &Error::internal_error(message));
    request_status(request, activity)
}

fn request_status(
    request: &SledExpungeRequest,
    activity: SledExpungeRequestActivity,
) -> SledExpungeRequestStatus {
    SledExpungeRequestStatus {
        request_id: request.id,
        sled_id: request.sled_id,
        baseboard_id: request.baseboard_id.clone(),
        state: request.state.kind(),
        activity,
    }
}

fn require_updated(
    log: &Logger,
    step: &str,
    result: Result<SledExpungeRequestUpdateOutcome, Error>,
) -> Result<SledExpungeRequest, SledExpungeRequestActivity> {
    match result {
        Ok(SledExpungeRequestUpdateOutcome::Updated { request }) => Ok(request),
        Ok(SledExpungeRequestUpdateOutcome::Stale { current }) => {
            Err(stale_activity(log, step, &current))
        }
        Err(error) => Err(step_failed_activity(log, step, &error)),
    }
}

fn stale_activity(
    log: &Logger,
    step: &str,
    current: &SledExpungeRequest,
) -> SledExpungeRequestActivity {
    info!(
        log,
        "sled expunge request changed concurrently; leaving it to the next \
         activation";
        "step" => step,
        "current_state" => current.state.kind().to_string(),
    );
    SledExpungeRequestActivity::Stale { current_state: current.state.kind() }
}

/// Logs a step that failed due to a temporary error and reports it in the
/// task's status.
///
/// This is unrelated to the operator-facing `last_error`.
fn step_failed_activity(
    log: &Logger,
    step: &str,
    error: &Error,
) -> SledExpungeRequestActivity {
    if error.retryable() {
        warn!(log, "sled expunge request step failed"; "step" => step, error);
    } else {
        error!(log, "sled expunge request step failed"; "step" => step, error);
    }
    SledExpungeRequestActivity::StepFailed {
        error: format!("{step}: {}", InlineErrorChain::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;
    use iddqd::id_ord_map;
    use itertools::Itertools;
    use nexus_auth::authz;
    use nexus_db_queries::db::pub_test_utils::TestDatabase;
    use nexus_db_queries::db::pub_test_utils::helpers::create_hw_baseboard_ids;
    use nexus_db_queries::db::pub_test_utils::helpers::insert_sled_for_baseboard;
    use nexus_db_queries::db::pub_test_utils::sled_expunge_request::TestSledExpungeRequest;
    use nexus_db_queries::db::pub_test_utils::sled_expunge_request::backdate_sled_expunge_request;
    use nexus_db_queries::db::pub_test_utils::trust_quorum::TEST_TQ_ABORT_REASON;
    use nexus_db_queries::db::pub_test_utils::trust_quorum::TrustQuorumConfigDriver;
    use nexus_sled_expunge::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
    use nexus_types::sled_expunge::SledExpungeRequestState;
    use nexus_types::trust_quorum::SledTqRemovalStatus;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::RackUuid;
    use omicron_uuid_kinds::SledUuid;
    use sled_hardware_types::BaseboardId;
    use std::collections::BTreeSet;
    use trust_quorum_types::membership::TrustQuorumMembers;
    use trust_quorum_types::types::Epoch;

    // --- Shared helpers ---

    /// Simulation of a rack whose committed epoch 1 trust quorum has five
    /// members.
    struct TestRack {
        rack_id: RackUuid,
        members: BTreeSet<BaseboardId>,
        target: BaseboardId,
        sled_id: SledUuid,
    }

    impl TestRack {
        async fn new(db: &TestDatabase) -> Self {
            let (opctx, datastore) = (db.opctx(), db.datastore());
            let hw_ids = create_hw_baseboard_ids(db, 5).await;
            let rack_id = RackUuid::new_v4();
            let target_hw = hw_ids.last().expect("at least one baseboard");
            let sled_id =
                insert_sled_for_baseboard(datastore, rack_id, target_hw).await;
            insert_sled_for_baseboard(datastore, rack_id, &hw_ids[0]).await;

            let members: BTreeSet<BaseboardId> =
                hw_ids.iter().cloned().map(BaseboardId::from).collect();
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
                BaseboardId::from(hw_ids[0].clone()),
            )
            .await
            .expect("inserted the epoch 1 trust quorum config");

            Self {
                rack_id,
                members,
                target: BaseboardId::from(target_hw.clone()),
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

    // --- Trust quorum step ---

    #[tokio::test]
    async fn test_sled_expunge_stuck_preparing_sets_last_error() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_stuck_preparing_sets_last_error",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let mut task = SledExpunge::new(db.datastore().clone());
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
                    request_status(
                        &request,
                        SledExpungeRequestActivity::RemovalPreparing,
                    ),
                },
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
            NeedsAttention::TqRemovalStuckPreparing(preparing).render();
        assert_eq!(
            task.actually_activate(db.opctx(), threshold_at).await,
            SledExpungeStatus::Listed {
                requests: id_ord_map! {
                    request_status(
                        &request,
                        SledExpungeRequestActivity::RemovalStuck {
                            last_error: stuck_text.clone(),
                        },
                    ),
                },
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
                    request_status(
                        &stuck,
                        SledExpungeRequestActivity::RemovalStuck {
                            last_error: stuck_text,
                        },
                    ),
                },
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
                    request_status(
                        &stuck,
                        SledExpungeRequestActivity::Aborted {
                            reason: TEST_TQ_ABORT_REASON.to_string(),
                        },
                    ),
                },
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
        let task = SledExpunge::new(db.datastore().clone());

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
                vec![stale.clone()],
                now_db_precision()
            )
            .await
            .into_iter()
            .exactly_one()
            .expect("one listed request yields one status"),
            request_status(
                &stale,
                SledExpungeRequestActivity::Stale {
                    current_state: SledExpungeRequestStateKind::PoweringOff,
                },
            ),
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

    // --- Whole activations ---

    #[tokio::test]
    async fn test_sled_expunge_drives_requests_independently() {
        let logctx = dev::test_setup_log(
            "test_sled_expunge_drives_requests_independently",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let mut task = SledExpunge::new(db.datastore().clone());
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
        expected
            .insert_unique(request_status(
                &removed_request,
                SledExpungeRequestActivity::AdvancedToPoweringOff,
            ))
            .expect("request IDs are unique");

        let not_driven = TestRack::new(&db).await;
        let not_driven_request = not_driven
            .insert_request(&db, 2, SledExpungeRequestStateKind::PoweringOff)
            .await;
        expected
            .insert_unique(request_status(
                &not_driven_request,
                SledExpungeRequestActivity::NotDrivenYet,
            ))
            .expect("request IDs are unique");

        let aborted = TestRack::new(&db).await;
        aborted.propose_removal(&db).await;
        aborted.tq(&db).abort(2).await;
        let aborted_request = aborted
            .insert_request(
                &db,
                2,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        expected
            .insert_unique(request_status(
                &aborted_request,
                SledExpungeRequestActivity::Aborted {
                    reason: TEST_TQ_ABORT_REASON.to_string(),
                },
            ))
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
            .insert_unique(request_status(
                &missing_config_request,
                SledExpungeRequestActivity::InvariantViolation {
                    reason: InvariantViolationReason::TqRemovalConfigMissing {
                        tq_epoch: Epoch(9),
                    }
                    .render(),
                },
            ))
            .expect("request IDs are unique");

        let preparing = TestRack::new(&db).await;
        preparing.propose_removal(&db).await;
        let preparing_request = preparing
            .insert_request(
                &db,
                2,
                SledExpungeRequestStateKind::WaitingForTrustQuorum,
            )
            .await;
        expected
            .insert_unique(request_status(
                &preparing_request,
                SledExpungeRequestActivity::RemovalPreparing,
            ))
            .expect("request IDs are unique");

        assert_eq!(
            task.actually_activate(db.opctx(), now_db_precision()).await,
            SledExpungeStatus::Listed { requests: expected },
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
                    last_error: None,
                },
                time_modified: advanced.time_modified,
                time_state_updated: advanced.time_modified,
                generation: removed_request.generation.next(),
                ..removed_request.clone()
            },
        );
        assert_eq!(
            db.datastore()
                .sled_expunge_request_get(db.opctx(), preparing_request.id)
                .await
                .expect("read the sled expunge request"),
            preparing_request
        );
        assert_aborted(&db, &aborted_request).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
