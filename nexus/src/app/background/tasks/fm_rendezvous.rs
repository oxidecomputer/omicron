// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Background task for executing requested state changes in the fault
//! management blueprint.
//!
//! # Problem Rendezvous
//!
//! Fault management rendezvous is responsible for creating and updating
//! externally-visible database records for active problems (see [RFD 699]).
//! This operation can be somewhat complex, so it may be useful to describe, at
//! a high level, the theory behind its operation.
//!
//! **Note**: This documentation assumes the reader is broadly familiar with the
//! concepts discussed in the ["Problem Lifecycle" documentation][1] in
//! `nexus_db_queries`. You may want to refer to that documentation prior to
//! reading this.
//!
//! In order to reconcile the externally-visible database records for an active
//! problem with the requested state in the sitrep, we must do the following:
//!
//! 1. Create the problem record itself, if it does not already exist and has
//!    not been deleted. This, alone, does not make the problem visible in the
//!    external API, since problems are visible only if they have a current
//!    revision.
//!
//! 2. For each revision requested by the sitrep that has not already been
//!    created, we must:
//!
//!     a. Create the revision record itself.
//!     b. Create other records that are part of the revision, such as
//!        association table records that attach alerts and support bundles to
//!        a problem, impact list entries, and so on.
//!     c. Make the newly-created revision the problem's current revision,
//!        provided that the current revision number is less than the revision
//!        number of the revision we just created.
//!
//! A revision may only be made current once every record of that revision, *and
//! of every earlier revision*, has been created. Otherwise, readers will see an
//! inconsistent view of the problem's history where data from earlier revisions
//! blinks into existence surprisingly while the problem is already at a later
//! revision.
//!
//! All of these operations are conditional on the problem not having been
//! deleted. Fortunately, the rules described in the [problem lifecycle][1] make
//! this relatively straightforward: since a problem may only be deleted once it
//! has been resolved, we can assume that if a problem that has *not* been
//! resolved does not exist, that means it has yet to be created. The operations
//! that create revision records and make a revision current are all conditional
//! on the continued existence of the problem record. Thus, we can rely on the
//! [`SitrepGuardedInsert`] in [`DataStore::problem_create`] to avoid re-creating
//! records for deleted problems. It may have one of the following outcomes:
//!
//! - There is no creation marker for the problem, so it has never been
//!   created. In this case, we create the problem record and continue on to
//!   create revisions.
//!
//! - There is a creation marker, so the problem was created by another
//!   rendezvous activation (either an earlier one or concurrently by another
//!   Nexus), and may since have been deleted. In this case, we fetch the
//!   problem record to determine whether the problem exists and load its
//!   current revision. If it still exists, we continue on to create any
//!   requested revisions that have not already been created. If it has been
//!   deleted, we do not create any other records for this problem.
//!
//! - The sitrep we are executing is _stale_, because its problem generation is
//!   behind that of the current sitrep in the database. In this case, nothing
//!   is created, and problem rendezvous is aborted until a newer sitrep is
//!   loaded.
//!
//! Where things become more complex is when we consider potential
//! *dependencies* on a problem and how they interact with error handling. Other
//! externally-visible API objects also created by rendezvous may reference a
//! problem by ID, and we wish to ensure that those references are not made
//! visible until the problem itself is visible. For instance, a diagnosis
//! engine may link alerts to a problem, and those alerts' payloads may include
//! the problem's UUID. We do not want to create any such alerts until we are
//! sure that a caller who then attempts to look up the problem by the UUID
//! received in the alert payload will not get a surprising 404 error. At the
//! same time, we do not want to abort the whole rendezvous process due to a
//! single error encountered while creating one problem, so that one invalid
//! request does not prevent the state of other valid requests from proceeding.
//!
//! To reason about this, we introduce the term _published_ to refer to a
//! problem that is visible in the external API. A problem is published if it
//! has a non-zero current revision number and the revision record for that
//! revision exists. A given revision of a problem is considered published once
//! the revision's records have been created and the problem's current revision
//! number is equal to or greater than that revision. Thus, making a revision
//! current publishes it, along with all earlier revisions. Finally, if a
//! problem has been deleted by an operator, this implies that it has been
//! published, since problems cannot be deleted until they have been resolved,
//! which requires creating a revision that resolves the problem. Note that if
//! the problem has been deleted, any references to the problem's ID will also
//! 404, but in this case, that behavior is expected since, well, the problem
//! has been deleted.
//!
//! Thus, we shall describe the rendezvous operation for problems as *ensuring*
//! that their requested revisions have been published, either by creating those
//! revisions and making them current, by loading the problem from the database
//! to determine which revisions are already published, or by confirming that
//! the problem was created and has since been deleted, as described above. If
//! we have ensured that a particular revision has been published, we may then
//! publish any alerts that are linked to the problem at or before that
//! revision. Otherwise, if a particular rendezvous activation cannot ensure
//! that a given revision of problem has been published, it cannot publish any
//! alerts that depend on that revision of the problem, but unrelated alerts may
//! still be published (provided that any problems *they* depend on have been
//! ensured).
//!
//! Relatedly, on the subject of error handling, we also choose to create each
//! requested revision of a problem sequentially by revision number. This way,
//! even if a later revision is invalid, or we fail to create something due to a
//! transient database error, we may still be able to at least publish a
//! *newer* revision, even if it is not the *newest* one.
//!
//! [1]: nexus_db_queries::db::datastore::problem#problem-lifecycle
//! [RFD 699]: https://rfd.shared.oxide.computer/rfd/0699
//! [`SitrepGuardedInsert`]: nexus_db_queries::db::sitrep_guard::SitrepGuardedInsert

use crate::app::background::BackgroundTask;

use futures::future::BoxFuture;
use nexus_background_task_interface::Activator;
use nexus_db_lookup::LookupPath;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::MarkerGcResult;
use nexus_db_queries::db::datastore::SupportBundleCreateParams;
use nexus_db_queries::db::datastore::problem::SetCurrentRevisionOutcome;
use nexus_db_queries::db::model::ProblemIdentity;
use nexus_db_queries::db::model::ProblemRevision;
use nexus_db_queries::db::sitrep_guard::SitrepGuardedInsertOutcome;
use nexus_types::fm;
use nexus_types::fm::CurrentSitrep;
use nexus_types::fm::case::AlertRequest;
use nexus_types::fm::problem::SitrepProblem;
use nexus_types::internal_api::background::FmRendezvousStatus as Status;
use nexus_types::internal_api::background::fm_rendezvous::*;
use omicron_common::api::external::Error;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::ResourceType;
use omicron_generation_kinds::ProblemRevNum;
use omicron_generation_kinds::SitrepProblemGeneration;
use omicron_uuid_kinds::AlertUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use serde_json::json;
use slog_error_chain::InlineErrorChain;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone)]
pub struct FmRendezvous {
    datastore: Arc<DataStore>,
    sitrep_watcher: watch::Receiver<Option<CurrentSitrep>>,
    alert_dispatcher: Activator,
    support_bundle_collector: Activator,
    sitrep_loader: Activator,
    nexus_id: OmicronZoneUuid,
}

impl BackgroundTask for FmRendezvous {
    fn activate<'a>(
        &'a mut self,
        opctx: &'a OpContext,
    ) -> BoxFuture<'a, serde_json::Value> {
        Box::pin(async {
            let status = self.actually_activate(opctx).await;
            match serde_json::to_value(status) {
                Ok(val) => val,
                Err(err) => {
                    let err = format!(
                        "could not serialize task status: {}",
                        InlineErrorChain::new(&err)
                    );
                    json!({ "error": err })
                }
            }
        })
    }
}

impl FmRendezvous {
    pub fn new(
        datastore: Arc<DataStore>,
        rx: watch::Receiver<Option<CurrentSitrep>>,
        alert_dispatcher: Activator,
        support_bundle_collector: Activator,
        sitrep_loader: Activator,
        nexus_id: OmicronZoneUuid,
    ) -> Self {
        Self {
            datastore,
            sitrep_watcher: rx,
            alert_dispatcher,
            support_bundle_collector,
            sitrep_loader,
            nexus_id,
        }
    }

    async fn actually_activate(&mut self, opctx: &OpContext) -> Status {
        let Some(sitrep) = self.sitrep_watcher.borrow_and_update().clone()
        else {
            return Status::default();
        };

        const TASKS_SHOULDNT_FAIL: &str = "\
            rendezvous op tasks should never return a `JoinError`. Nexus is \
            compiled with `panic = \"abort\"`, so if the spawned task has \
            panicked the whole process should already have panicked. and, \
            we never abort the tasks here, so we will never see a `JoinError` \
            indicating that they were aborted.
        ";

        let problems = self.spawn_op(
            &sitrep,
            opctx,
            "ensuring requested problems",
            Self::ensure_problems,
        );
        let support_bundles = self.spawn_op(
            &sitrep,
            opctx,
            "creating requested support bundles",
            Self::create_requested_support_bundles,
        );
        let marking = self.spawn_op(
            &sitrep,
            opctx,
            "marking ereports as seen",
            Self::mark_ereports_seen,
        );
        // GC of `rendezvous_*_created` marker rows runs as peer ops, not as a
        // tail of creation: the sweep's safety does not depend on any creation
        // loop completing (see the `fm_rendezvous_gc` module docs), and running
        // it as its own op lets the operator see GC timing and outcomes
        // separately from creation.
        let alert_marker_gc = self.spawn_op(
            &sitrep,
            opctx,
            "sweeping alert creation markers",
            Self::gc_alert_markers,
        );
        let support_bundle_marker_gc = self.spawn_op(
            &sitrep,
            opctx,
            "sweeping support bundle creation markers",
            Self::gc_support_bundle_markers,
        );
        let problem_marker_gc = self.spawn_op(
            &sitrep,
            opctx,
            "sweeping active problem creation markers",
            Self::gc_problem_markers,
        );

        // We want to avoid sending alerts that reference a problem before the
        // revision the alert is linked to has been published. Therefore, we
        // must wait to create alerts until the `ensure_problems` op has run,
        // as it is what determines what revisions have been published.
        let problems = problems.await.expect(TASKS_SHOULDNT_FAIL);
        let ensured_problems = problems.details.clone();

        let alerts = self.spawn_op(
            &sitrep,
            opctx,
            "creating requested alerts",
            move |this, sitrep, opctx| {
                this.create_requested_alerts(sitrep, opctx, ensured_problems)
            },
        );

        let status = Status {
            sitrep_id: Some(sitrep.1.id()),
            problems: problems.into(),
            alerts: alerts.await.expect(TASKS_SHOULDNT_FAIL).into(),
            support_bundles: support_bundles
                .await
                .expect(TASKS_SHOULDNT_FAIL)
                .into(),
            ereport_marking: marking.await.expect(TASKS_SHOULDNT_FAIL).into(),
            alert_marker_gc: alert_marker_gc
                .await
                .expect(TASKS_SHOULDNT_FAIL)
                .into(),
            support_bundle_marker_gc: support_bundle_marker_gc
                .await
                .expect(TASKS_SHOULDNT_FAIL)
                .into(),
            problem_marker_gc: problem_marker_gc
                .await
                .expect(TASKS_SHOULDNT_FAIL)
                .into(),
        };

        // If a guarded-create op observed that our sitrep is stale, the db
        // already has a newer current sitrep than the one we have loaded. Poke
        // the sitrep loader so that it picks up the new sitrep promptly, rather
        // than on its next periodic activation; the loader in turn re-activates
        // this task with the fresh sitrep.
        if status.stale_sitrep_detected() {
            self.sitrep_loader.activate();
        }

        status
    }

    /// Spawns a rendezvous op in its own task, and records its timing and
    /// outcome in an [`ExecutedOpStatus`].
    fn spawn_op<T, F>(
        &self,
        sitrep: &CurrentSitrep,
        opctx: &OpContext,
        opname: impl ToString,
        op: impl FnOnce(Self, CurrentSitrep, OpContext) -> F,
    ) -> tokio::task::JoinHandle<ExecutedOpStatus<T>>
    where
        F: Future<Output = OpOutput<T>> + Send + 'static,
        T: Send + 'static,
    {
        let this = self.clone();
        let sitrep = sitrep.clone();
        let opctx = opctx.child(
            [
                ("sitrep_id".to_string(), sitrep.1.id().to_string()),
                ("rendezvous_op".to_string(), opname.to_string()),
            ]
            .into_iter()
            .collect(),
        );
        let op = op(this, sitrep, opctx);
        tokio::task::spawn(async move {
            let start = chrono::Utc::now();
            let OpOutput { details, errors, result } = op.await;
            let end = chrono::Utc::now();
            ExecutedOpStatus { start, end, result, details, errors }
        })
    }

    /// Creates alerts requested by the sitrep.
    ///
    /// This step runs after `ensure_problems`, and takes the
    /// [`ProblemRendezvousStatus`] as an input. If an alert is linked to any
    /// problem at a revision which problem rendezvous could not ensure has been
    /// published, it will not be created in this activation. This is necessary
    /// because the alert's payload may reference the problem by UUID, and
    /// clients may then attempt to look up that problem by ID. We want to
    /// ensure the referenced problem is visible in the API, and that its state
    /// reflects whatever state the alert wishes to report, before sending the
    /// alert itself.
    ///
    /// Depending on whether the revision at whcih an alert is linked to a
    /// problem is *definitely* known to not yet be published (i.e. due to an
    /// error publishing it), or if its status is unknown (i.e. because of an
    /// error determining if it exists, or if problem rendezvous was aborted
    /// before getting to that problem), the alert is counted either in
    /// [`AlertCreationStatus::waiting_for_unpublished_revisions`], or
    /// [`AlertCreationStatus::waiting_for_unknown_problems`] respectively.
    /// Either way, the alert will be retried in subsequent activations.
    async fn create_requested_alerts(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
        ensured_problems: Arc<ProblemRendezvousStatus>,
    ) -> OpOutput<AlertCreationStatus> {
        let (_, ref sitrep) = *sitrep;
        let mut status = AlertCreationStatus::default();
        let mut errors = Vec::new();
        let expected_alert_generation = sitrep.metadata.alert_generation;

        // Count the request set up front, so the totals describe the sitrep
        // itself even if the loop below aborts partway through on a stale
        // sitrep.
        status.total_alerts_requested = sitrep.alerts_requested().count();
        status.current_sitrep_alerts_requested = sitrep
            .alerts_requested()
            .filter(|(_, req)| req.requested_sitrep_id == sitrep.id())
            .count();

        // Build an index of the problems linked to each alert by alert ID,
        // storing the problem ID and the revision at which that alert was
        // linked to it. We'll use this to determine whether or not an alert
        // needs to wait for any problems to reach the revision that the alert
        // might reference.
        let mut alert_problems: HashMap<AlertUuid, Vec<_>> = HashMap::new();
        for problem in sitrep.problems.by_id() {
            let latest_requested_revision = problem.current_revision().number;
            for link in &problem.alerts {
                // Alert links should never reference a revision number for a
                // revision that doesn't exist yet, and the sitrep builder
                // should prevent this from happening. However, it is
                // technically representable, and if we encounter such a link,
                // it would prevent the alert from ever being published, so we
                // will clamp the required revision to the latest one requested
                // by the sitrep. We don't need to log a warning here since the
                // ensure_problems operation already does.
                let want_revision =
                    link.revision.min(latest_requested_revision);
                alert_problems
                    .entry(link.alert_id)
                    .or_default()
                    .push((problem.id, want_revision));
            }
        }

        let ensured_problems = &ensured_problems.problems;

        let mut result = OpResult::Completed;
        // XXX(eliza): is it better to allocate all of these into a big array
        // and do a single `INSERT INTO` query, or iterate over them one by one
        // (not allocating) but insert one at a time? Note that a batched insert
        // would require changes to `SitrepGuardedInsert`.
        for (case_id, req) in sitrep.alerts_requested() {
            let &AlertRequest { id, class, .. } = req;

            // If any problems are linked to this alert, ensure that they
            // have been published and have reached the revision at which
            // the alert is linked, prior to creating the alert.
            if let Some(problems) = alert_problems.get(&id) {
                let mut any_revisions_unpublished = false;
                let mut any_problems_unknown = false;
                for (problem_id, want_revision) in problems {
                    let problem_record =
                        ensured_problems.get(problem_id).map(|p| p.record);
                    match problem_record {
                        // If the problem record has been deleted, that implies
                        // it has already reached any desired revision and
                        // therefore is fine.
                        Some(ProblemRecord::Deleted) => {}
                        // We couldn't determine the problem's current revision,
                        // either because the problem rendezvous operation
                        // couldn't create or fetch it, or because it stopped
                        // early on a stale sitrep before getting to this
                        // problem.
                        Some(ProblemRecord::Unknown) | None => {
                            any_problems_unknown = true;
                            slog::debug!(
                                opctx.log,
                                "alert {id} is linked to problem {problem_id} \
                                 at revision {want_revision}, but we could not \
                                 determine if that revision is published";
                                "case_id" => %case_id,
                                "alert_id" => %id,
                                "alert_class" => %class,
                                "problem_id" => %problem_id,
                                "problem_record" => ?problem_record
                            );
                        }
                        // The problem record exists, and the current published
                        // revision is at least the one this alert is linked to.
                        // We can now create the alert!
                        Some(
                            ProblemRecord::Created { current_revision }
                            | ProblemRecord::AlreadyCreated { current_revision },
                        ) if &current_revision >= want_revision => {}
                        // The problem exists, but the problem rendezvous
                        // operation couldn't publish the linked revision. If
                        // its current revision is zero, the problem hasn't been
                        // published at all.
                        Some(
                            ProblemRecord::Created { current_revision }
                            | ProblemRecord::AlreadyCreated { current_revision },
                        ) => {
                            any_revisions_unpublished = true;
                            slog::debug!(
                                opctx.log,
                                "alert {id} is linked to problem {problem_id} \
                                 at revision {want_revision}, but its current \
                                 revision is only {current_revision}";
                                "case_id" => %case_id,
                                "alert_id" => %id,
                                "alert_class" => %class,
                                "problem_id" => %problem_id,
                                "problem_record" => ?problem_record
                            );
                        }
                    }
                }

                if any_revisions_unpublished {
                    status.waiting_for_unpublished_revisions += 1;
                    continue;
                }
                if any_problems_unknown {
                    status.waiting_for_unknown_problems += 1;
                    continue;
                }
            }
            match self
                .datastore
                .fm_rendezvous_alert_create(
                    &opctx,
                    req,
                    case_id,
                    expected_alert_generation,
                )
                .await
            {
                Ok(SitrepGuardedInsertOutcome::Created(_)) => {
                    status.alerts_created += 1;
                }
                Ok(SitrepGuardedInsertOutcome::AlreadyCreated) => {
                    status.alerts_already_existed += 1;
                }
                Ok(SitrepGuardedInsertOutcome::StaleSitrep) => {
                    // The current sitrep in the database has moved past ours.
                    // Abort the rest of this activation; a fresher one will
                    // pick up where we left off.
                    slog::info!(
                        opctx.log,
                        "aborting alert rendezvous: sitrep is stale";
                        "case_id" => %case_id,
                        "alert_id" => %id,
                        "alert_class" => %class,
                        "expected_alert_generation" => expected_alert_generation,
                    );
                    result = OpResult::StaleSitrep;
                    break;
                }
                Err(e) => {
                    slog::warn!(
                        opctx.log,
                        "failed to create requested alert";
                        "case_id" => %case_id,
                        "alert_id" => %id,
                        "alert_class" => %class,
                        "error" => %e,
                    );
                    errors.push(format!("alert {id} (class: {class}): {e}"));
                }
            }
        }

        let n_errors = errors.len();
        let waiting_for_problems = status.waiting_for_unpublished_revisions
            + status.waiting_for_unknown_problems;
        if result == OpResult::StaleSitrep {
            slog::info!(
                opctx.log,
                "alert rendezvous aborted: sitrep stale relative to current";
                "sitrep_id" => %sitrep.id(),
                "expected_alert_generation" => expected_alert_generation,
                "alerts_created" => status.alerts_created,
                "alerts_already_existed" => status.alerts_already_existed,
                "waiting_for_unpublished_revisions" =>
                    status.waiting_for_unpublished_revisions,
                "waiting_for_unknown_problems" =>
                    status.waiting_for_unknown_problems,
                "errors" => n_errors,
            );
        } else if n_errors > 0 {
            slog::warn!(
                opctx.log,
                "created {} alerts requested by the current sitrep, but \
                 {n_errors} alerts could not be created!",
                status.alerts_created;
                "sitrep_id" => %sitrep.id(),
                "total_alerts_requested" => status.total_alerts_requested,
                "alerts_created" => status.alerts_created,
                "alerts_already_existed" => status.alerts_already_existed,
                "waiting_for_unpublished_revisions" =>
                    status.waiting_for_unpublished_revisions,
                "waiting_for_unknown_problems" =>
                    status.waiting_for_unknown_problems,
                "errors" => n_errors,
            );
        } else if waiting_for_problems > 0 {
            slog::info!(
                opctx.log,
                "created {} alerts requested by the current sitrep. \
                {waiting_for_problems} alerts were not created, as they are \
                linked to problem revisions that have not been published, or \
                whose state is unknown.",
                status.alerts_created;
                "sitrep_id" => %sitrep.id(),
                "total_alerts_requested" => status.total_alerts_requested,
                "alerts_created" => status.alerts_created,
                "alerts_already_existed" => status.alerts_already_existed,
                "waiting_for_unpublished_revisions" =>
                    status.waiting_for_unpublished_revisions,
                "waiting_for_unknown_problems" =>
                    status.waiting_for_unknown_problems,
            );
        } else if status.alerts_created > 0 {
            slog::info!(
                opctx.log,
                "created {} alerts requested by the current sitrep",
                status.alerts_created;
                "sitrep_id" => %sitrep.id(),
                "total_alerts_requested" => status.total_alerts_requested,
                "alerts_created" => status.alerts_created,
                "alerts_already_existed" => status.alerts_already_existed,
            );
        } else if status.total_alerts_requested > 0 {
            slog::debug!(
                opctx.log,
                "all alerts requested by the current sitrep already exist";
                "sitrep_id" => %sitrep.id(),
                "total_alerts_requested" => status.total_alerts_requested,
                "alerts_created" => status.alerts_created,
                "alerts_already_existed" => status.alerts_already_existed,
            );
        } else {
            slog::debug!(
                opctx.log,
                "current sitrep requests no alerts";
                "sitrep_id" => %sitrep.id(),
                "total_alerts_requested" => status.total_alerts_requested,
                "alerts_created" => status.alerts_created,
            );
        }

        // We created some alerts, so let the alert dispatcher know.
        if status.alerts_created > 0 {
            self.alert_dispatcher.activate();
        }

        OpOutput { details: status, errors, result }
    }

    async fn mark_ereports_seen(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
    ) -> OpOutput<EreportMarkingStatus> {
        const BATCH_SIZE: usize = 1000;

        let (_, ref sitrep) = *sitrep;
        let mut status = EreportMarkingStatus {
            batch_size: BATCH_SIZE,
            total_ereports_in_sitrep: sitrep.ereports_by_id.len(),
            ..EreportMarkingStatus::default()
        };
        let mut errors = Vec::new();

        let mut ereport_ids = sitrep
            .ereports_by_id
            .iter()
            // it is unfortunately necessary to clone the arc here, for if we do
            // not, the async block in `activate` is not valid for the requisite
            // lifetime, as the iterator crosses an await point in the loop
            // below, and this is sadly all too much for the compiler's little
            // brain to handle.
            //
            // this is just a reference-count bump, so it doesn't really matter,
            // especially as the alternative would be to `collect()` all the
            // ereports into a giant `Vec`, which would make me much sadder.
            .cloned()
            .filter_map(|ereport| {
                if ereport.marked_seen_in.is_none() {
                    Some(ereport.id)
                } else {
                    None
                }
            })
            .peekable();

        while ereport_ids.peek().is_some() {
            let mut n_unmarked = 0;
            status.batches += 1;
            match self
                .datastore
                .ereports_mark_seen(
                    &opctx,
                    sitrep.id(),
                    ereport_ids
                        .by_ref()
                        .take(BATCH_SIZE)
                        .inspect(|_| n_unmarked += 1),
                )
                .await
            {
                Ok(n_marked) => {
                    status.ereports_marked_seen += n_marked;
                    if n_marked != 0 {
                        slog::debug!(
                            opctx.log,
                            "marked {n_marked} of {n_unmarked} ereports as seen"
                        );
                    }
                }
                Err(err) => {
                    slog::error!(
                        opctx.log,
                        "failed to mark {n_unmarked} ereports as seen";
                        &err
                    );
                    errors.push(InlineErrorChain::new(&err).to_string());
                }
            }
            status.ereports_not_marked_in_sitrep += n_unmarked;
        }

        OpOutput { details: status, errors, result: OpResult::Completed }
    }

    async fn create_requested_support_bundles(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
    ) -> OpOutput<SupportBundleCreationStatus> {
        let (_, ref sitrep) = *sitrep;
        let mut status = SupportBundleCreationStatus::default();
        let mut errors = Vec::new();

        let expected_support_bundle_generation =
            sitrep.metadata.support_bundle_generation;

        // Count the request set up front, so the totals describe the sitrep
        // itself even if the loop below aborts partway through on a stale
        // sitrep.
        status.total_bundles_requested =
            sitrep.support_bundles_requested().count();
        status.current_sitrep_bundles_requested = sitrep
            .support_bundles_requested()
            .filter(|(_, req)| req.requested_sitrep_id == sitrep.id())
            .count();

        let mut result = OpResult::Completed;
        // Like alert creation (see `create_requested_alerts`), we iterate all
        // bundle requests in the sitrep, not just new ones.
        // `SitrepGuardedInsert` makes each insert idempotent and short-circuits
        // on the `rendezvous_support_bundle_created` marker.
        for (case, req) in sitrep.support_bundles_requested() {
            let case_id = case.id;
            let de = case.metadata.de;
            let fm::case::SupportBundleRequest {
                id: bundle_id,
                requested_sitrep_id: _,
                data_selection,
                comment,
            } = req;
            let bundle_id = *bundle_id;

            // Fall back to a generic reason for now if the diagnosis engine
            // left the comment empty.
            //
            // TODO(#9672): We should generally expect that the DE will provide
            // a comment, and just use it without a fallback. The DE name and
            // case ID should be recorded in bundle metadata via a separate
            // path, reading directly from the existing
            // `support_bundle.fm_case_id` column and maybe a new
            // `support_bundle.fm_diagnosis_engine_name` column.
            let reason = if comment.is_empty() {
                format!(
                    "Requested by {de:?} diagnosis engine for case {case_id}"
                )
            } else {
                comment.clone()
            };
            match self
                .datastore
                .fm_rendezvous_support_bundle_create(
                    &opctx,
                    bundle_id,
                    case_id,
                    expected_support_bundle_generation,
                    SupportBundleCreateParams {
                        reason: &reason,
                        nexus_id: self.nexus_id,
                        user_comment: None,
                        data_selection: data_selection.clone(),
                    },
                )
                .await
            {
                Ok(SitrepGuardedInsertOutcome::Created(_)) => {
                    status.bundles_created += 1;
                }
                Ok(SitrepGuardedInsertOutcome::AlreadyCreated) => {
                    // A prior activation already created this support bundle.
                    // The marker row in `rendezvous_support_bundle_created`
                    // prevents resurrection.
                    status.bundles_already_existed += 1;
                }
                Ok(SitrepGuardedInsertOutcome::StaleSitrep) => {
                    // The current sitrep in the database has moved past ours.
                    // Abort the rest of this activation; a fresher one will
                    // pick up where we left off.
                    slog::warn!(
                        opctx.log,
                        "aborting support bundle rendezvous: sitrep is stale";
                        "case_id" => %case_id,
                        "bundle_id" => %bundle_id,
                        "expected_support_bundle_generation" =>
                            expected_support_bundle_generation,
                    );
                    result = OpResult::StaleSitrep;
                    break;
                }
                Err(e) => {
                    slog::warn!(
                        opctx.log,
                        "failed to create requested support bundle";
                        "case_id" => %case_id,
                        "bundle_id" => %bundle_id,
                        "error" => %e,
                    );
                    errors.push(format!(
                        "support bundle {bundle_id} for case {case_id}: {e}",
                    ));
                }
            }
        }

        let n_errors = errors.len();
        if result == OpResult::StaleSitrep {
            slog::warn!(
                opctx.log,
                "support bundle rendezvous aborted: sitrep stale relative to \
                 current";
                "sitrep_id" => %sitrep.id(),
                "expected_support_bundle_generation" =>
                    expected_support_bundle_generation,
                "bundles_created" => status.bundles_created,
                "bundles_already_existed" => status.bundles_already_existed,
                "errors" => n_errors,
            );
        } else if n_errors > 0 {
            slog::warn!(
                opctx.log,
                "created {} support bundles requested by the current sitrep, \
                 but {n_errors} support bundles could not be created!",
                status.bundles_created;
                "sitrep_id" => %sitrep.id(),
                "total_bundles_requested" => status.total_bundles_requested,
                "bundles_created" => status.bundles_created,
                "bundles_already_existed" => status.bundles_already_existed,
                "errors" => n_errors,
            );
        } else if status.bundles_created > 0 {
            slog::info!(
                opctx.log,
                "created {} support bundles requested by the current sitrep",
                status.bundles_created;
                "sitrep_id" => %sitrep.id(),
                "total_bundles_requested" => status.total_bundles_requested,
                "bundles_created" => status.bundles_created,
                "bundles_already_existed" => status.bundles_already_existed,
            );
        } else if status.total_bundles_requested > 0 {
            slog::debug!(
                opctx.log,
                "all support bundles requested by the current sitrep \
                 already exist";
                "sitrep_id" => %sitrep.id(),
                "total_bundles_requested" => status.total_bundles_requested,
                "bundles_created" => status.bundles_created,
                "bundles_already_existed" => status.bundles_already_existed,
            );
        } else {
            slog::debug!(
                opctx.log,
                "current sitrep requests no support bundles";
                "sitrep_id" => %sitrep.id(),
                "total_bundles_requested" => status.total_bundles_requested,
                "bundles_created" => status.bundles_created,
            );
        }

        // We created some bundles, so let the collector know.
        if status.bundles_created > 0 {
            self.support_bundle_collector.activate();
        }

        OpOutput { details: status, errors, result }
    }

    async fn ensure_problems(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
    ) -> OpOutput<Arc<ProblemRendezvousStatus>> {
        let (_, ref sitrep) = *sitrep;
        let mut status = ProblemRendezvousStatus::default();
        let expected_problem_generation = sitrep.metadata.problem_generation;

        // Count the request set up front, so the totals describe the sitrep
        // itself even if the loop below aborts partway through on a stale
        // sitrep.
        let problems = sitrep.problems.by_id();
        status.total_problems_requested = problems.len();
        status.current_sitrep_problems_requested = problems
            .iter()
            .filter(|problem| problem.requested_sitrep_id == sitrep.id())
            .count();

        let mut result = OpResult::Completed;
        let mut n_created = 0;
        let mut n_published = 0;
        let mut n_revs_made_current = 0;
        let mut n_errors = 0;

        for problem in problems {
            let problem_id = problem.id;
            let mut problem_status = ProblemStatus::new(problem_id);

            // Attempt to create or fetch the problem in order to ensure it
            // exists. If any requested revisions have not yet been created or
            // made current, this function will attempt to create them. The
            // state of the problem is recorded in the `problem_status` and can
            // be used by other rendezvous ops to determine whether the problem
            // is published enough for resources depending on it to also be
            // rendezvoused.
            let ensured = self
                .ensure_problem(
                    &opctx,
                    problem,
                    expected_problem_generation,
                    &mut problem_status,
                )
                .await;
            match ensured {
                Ok(()) => {}

                // The current sitrep in the database has moved past ours. Abort
                // the rest of this activation! An activation with a newer
                // sitrep will pick up where we left off.
                Err(EnsureProblemError::StaleSitrep) => {
                    slog::info!(
                        opctx.log,
                        "aborting problem rendezvous: sitrep is stale";
                        "problem_id" => %problem_id,
                        "expected_problem_generation" =>
                            %expected_problem_generation,
                    );
                    result = OpResult::StaleSitrep;
                    // If the sitrep is stale, bail out early. We will have no
                    // status to report for this problem, because we didn't do
                    // anything related to it in this activation.
                    break;
                }

                // Other errors do not indicate that nothing was created ---
                // and, indeed, we may have created several revisions
                // successfully! --- so we will still record the problem's
                // status.
                Err(EnsureProblemError::Other(e)) => {
                    let error = InlineErrorChain::new(&e);
                    slog::warn!(
                        opctx.log,
                        "failed to ensure requested problem";
                        "problem_id" => %problem_id,
                        "published" =>
                            problem_status.record.has_been_published(),
                        &error,
                    );
                    problem_status.ensure_error = Some(error.to_string());
                }
            }

            Self::report_records_for_missing_revisions(
                &opctx,
                problem,
                &mut problem_status,
            );

            n_created += usize::from(matches!(
                problem_status.record,
                ProblemRecord::Created { .. }
            ));
            n_published +=
                usize::from(problem_status.record.has_been_published());
            n_revs_made_current += problem_status.revisions_made_current;
            n_errors += usize::from(problem_status.ensure_error.is_some());
            status
                .problems
                .insert_unique(problem_status)
                .expect("problem IDs in the sitrep are unique");
        }

        if result == OpResult::StaleSitrep {
            slog::info!(
                opctx.log,
                "problem rendezvous aborted: sitrep stale relative to \
                 current";
                "sitrep_id" => %sitrep.id(),
                "total_problems_requested" => status.total_problems_requested,
                "expected_problem_generation" => %expected_problem_generation,
                "problems_published" => n_published,
                "revisions_made_current" => n_revs_made_current,
                "errors" => n_errors,
            );
        } else if n_errors > 0 {
            slog::warn!(
                opctx.log,
                "{n_published} problems requested by the current sitrep have \
                 been published, but {n_errors} errors occurred";
                "sitrep_id" => %sitrep.id(),
                "total_problems_requested" => status.total_problems_requested,
                "problems_published" => n_published,
                "revisions_made_current" => n_revs_made_current,
                "errors" => n_errors,
            );
        } else {
            slog::debug!(
                opctx.log,
                "published {n_published} problems requested by the current \
                 sitrep";
                "sitrep_id" => %sitrep.id(),
                "total_problems_requested" => status.total_problems_requested,
                "problems_created" => n_created,
                "revisions_made_current" => n_revs_made_current,
            );
        }

        OpOutput {
            details: Arc::new(status),
            // Any errors encountered while ensuring problems are reported in
            // the `ProblemStatus` for that problem, so we don't really use the
            // operation-level error list here.
            errors: Vec::new(),
            result,
        }
    }

    /// Ensures that a problem requested by the current sitrep exists, and
    /// attempts to create and make current any requested revisions that don't
    /// already exist.
    ///
    /// The problem is created if it doesn't exist, as long as the sitrep is not
    /// stale (i.e., we are sure that the reason it doesn't exist is *not* that
    /// it was created and then deleted later). If an earlier activation already
    /// created the problem, this function fetches the problem record to ensure
    /// it has not been deleted, and determine its current revision (which is
    /// used to decide what additional revisions must be created). Any requested
    /// revisions are then created by [`Self::ensure_problem_revisions`].
    ///
    /// Whether this succeeds or fails, `status` describes any records that were
    /// created, including whether the problem has been published. If the
    /// problem turns out to have been deleted at any point, the status is
    /// marked as deleted, and this function returns `Ok`, since this is not a
    /// failure, but does indicate that no more work needs to be done for this
    /// problem. Deleted problems are still considered to have been published
    /// when deciding whether objects that depend on them can be created.
    ///
    /// # Errors
    ///
    /// - [`EnsureProblemError::StaleSitrep`] if the sitrep is out of date. In
    ///   that case, nothing was done for this problem.
    /// - [`EnsureProblemError::Other`] if any other error occurred. Some of
    ///   the problem's revisions may still have been made current before the
    ///   error, and this is indicated by `status`.
    async fn ensure_problem(
        &self,
        opctx: &OpContext,
        problem: &SitrepProblem,
        expected_problem_generation: SitrepProblemGeneration,
        status: &mut ProblemStatus,
    ) -> Result<(), EnsureProblemError> {
        let problem_id = problem.id;
        status.latest_revision = problem.current_revision().number;

        let outcome = self
            .datastore
            .problem_create(
                opctx,
                ProblemIdentity::new(problem_id),
                expected_problem_generation,
            )
            .await
            .map_err(|e| e.internal_context("failed to create problem"))?;
        let created = match outcome {
            SitrepGuardedInsertOutcome::Created(created) => Some(created),
            SitrepGuardedInsertOutcome::AlreadyCreated => None,
            SitrepGuardedInsertOutcome::StaleSitrep => {
                return Err(EnsureProblemError::StaleSitrep);
            }
        };
        let was_created = created.is_some();

        // Okay, the problem itself is either newly-created or already existed.
        // Now, create its revisions and make them current.
        //
        // Every operation in here fails with `ObjectNotFound` if the problem
        // has been soft-deleted or does not exist, so that's handled in one
        // place below.
        //
        // `current_revision` is the problem's current revision. If we just
        // created the problem, this should be revision zero, otherwise, it's
        // determined by fetching the problem record. This is passed in to
        // `ensure_problem_revisions`, which sets the value each time it creates
        // a new revision.
        let mut current_revision = None;
        let result = async {
            let (authz_problem, db_problem) = match created {
                Some(created) => {
                    let authz_problem = authz::Problem::new(
                        authz::FLEET,
                        problem_id,
                        LookupType::ById(problem_id.into_untyped_uuid()),
                    );
                    (authz_problem, created)
                }
                None => LookupPath::new(opctx, &*self.datastore)
                    .problem_id(problem_id)
                    .fetch()
                    .await
                    .map_err(|e| {
                        e.internal_context("fetching problem record")
                    })?,
            };
            let current =
                current_revision.insert(db_problem.current_revision());
            self.ensure_problem_revisions(
                opctx,
                &authz_problem,
                problem,
                current,
                status,
            )
            .await
        }
        .await;

        // Determine whether the problem record is considered "published" enough
        // for other objects that depend on it to be created. If the
        // `ensure_problem_revisions` method returned an error, the problem may
        // still have been published, either because ensuring its revisions
        // created *some* revisions of it successfully, or because a previous
        // activation created it.
        status.record = match current_revision {
            Some(current_revision) if was_created => {
                ProblemRecord::Created { current_revision }
            }
            Some(current_revision) => {
                ProblemRecord::AlreadyCreated { current_revision }
            }
            // We failed to fetch the problem, so we don't know its current
            // revision. (If it was deleted, we'll find out below.)
            None => ProblemRecord::Unknown,
        };
        match result {
            Ok(()) => Ok(()),
            // We can treat a deleted problem as published. A problem can't be
            // deleted until it has been resolved, and we only resolve a
            // problem by publishing its final revision. Thus, if it's been
            // deleted, any records we would have needed to create for it have,
            // by construction, already been created.
            Err(Error::ObjectNotFound {
                type_name: ResourceType::Problem,
                ..
            }) => {
                slog::debug!(
                    opctx.log,
                    "problem has been deleted";
                    "problem_id" => %problem_id,
                );
                status.record = ProblemRecord::Deleted;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Attempts to ensure that all revisions requested for this problem in the
    /// current sitrep exist.
    ///
    /// This function is idempotent: if any requested revisions have already
    /// been created, they are not created again (even if the problem has been
    /// resolved and then deleted).
    ///
    /// Revisions are created one-by-one, in order by revision number. This
    /// means that if this function encounters an error while creating
    /// revisions, any successfully-created revisions are made visible, allowing
    /// the problem's state to advance partially even if we cannot update it to
    /// its most recent requested revision. This way, operators see a
    /// more-recent state, and a subsequent rendezvous activation will continue
    /// attempting to create later revisions.
    ///
    /// `current_revision` must initially be the problem's current revision. It
    /// is advanced as each revision is made current, including by another
    /// Nexus, so that if this function fails partway through, it still
    /// reflects the problem's current revision.
    async fn ensure_problem_revisions(
        &self,
        opctx: &OpContext,
        authz_problem: &authz::Problem,
        problem: &SitrepProblem,
        current_revision: &mut ProblemRevNum,
        status: &mut ProblemStatus,
    ) -> Result<(), Error> {
        // Zero is not a real revision number, and the database will not accept
        // it. If we didn't check here, we'd silently skip it below, since every
        // problem's current revision is at least zero.
        if problem.revisions.contains_key(&ProblemRevNum::ZERO) {
            return Err(Error::internal_error(
                "the sitrep contains revision 0, which is not a valid \
                 revision number",
            ));
        }

        // TODO(eliza): according to Rain, `IdOrdMap` will eventually gain a way
        // to iterate starting at a given key and returning all elements greater
        // than that key. It would be nice to use that here instead of starting
        // at the first revision and advancing past it one at a time...
        let initial_revision = *current_revision;
        let revisions_to_create = problem
            .revisions
            .iter()
            .skip_while(|r| r.number <= initial_revision);

        let problem_id = problem.id;
        for revision in revisions_to_create {
            let number = revision.number;

            // Although we have already advanced the iterator to the current
            // revision we saw when we first loaded the problem, we may have
            // seen later on that another nexus has created newer revisions, so
            // advance past any revisions that we believe already exist.
            if number <= *current_revision {
                continue;
            }

            let record = ProblemRevision::from_sitrep(
                problem_id,
                revision,
                omicron_common::now_db_precision(),
            );
            let inserted = self
                .datastore
                .problem_revision_insert(opctx, record)
                .await
                .map_err(|e| {
                    e.internal_context(format!("inserting revision {number}"))
                })?;
            status.revisions_created += usize::from(inserted);

            // Create the alert links associated with this revision.
            let alerts_to_attach =
                problem.alerts.iter().filter(|link| link.revision == number);
            status.alert_links_created += self
                .datastore
                .problem_attach_alerts(opctx, authz_problem, alerts_to_attach)
                .await
                .map_err(|e| {
                    e.internal_context(format!(
                        "attaching alerts at revision {number}"
                    ))
                })?;

            // Create the support bundle links associated with this revision.
            let support_bundles_to_attach = problem
                .support_bundles
                .iter()
                .filter(|link| link.revision == number);
            status.support_bundle_links_created += self
                .datastore
                .problem_attach_support_bundles(
                    opctx,
                    authz_problem,
                    support_bundles_to_attach,
                )
                .await
                .map_err(|e| {
                    e.internal_context(format!(
                        "attaching support bundles at revision {number}"
                    ))
                })?;

            let outcome = self
                .datastore
                .problem_set_current_revision(opctx, authz_problem, number)
                .await
                .map_err(|e| {
                    e.internal_context(format!(
                        "making revision {number} current"
                    ))
                })?;

            *current_revision = match outcome {
                SetCurrentRevisionOutcome::Updated => {
                    status.revisions_made_current += 1;
                    number
                }
                SetCurrentRevisionOutcome::AlreadyCurrent => number,
                // Another Nexus has made a later revision current since we
                // fetched the problem. Every record of every revision up to
                // that one exists, so we can skip them.
                SetCurrentRevisionOutcome::Superseded { current_revision } => {
                    current_revision
                }
            };
        }
        Ok(())
    }

    /// Reports any alert or support bundle links in `problem` that are
    /// associated with revisions not requested in the current sitrep. Any such
    /// links will not be created.
    fn report_records_for_missing_revisions(
        opctx: &OpContext,
        problem: &SitrepProblem,
        status: &mut ProblemStatus,
    ) {
        let problem_id = problem.id;
        let alerts = problem.alerts.iter().map(|link| {
            ("alert", link.alert_id.into_untyped_uuid(), link.revision)
        });
        let support_bundles = problem.support_bundles.iter().map(|link| {
            (
                "support bundle",
                link.support_bundle_id.into_untyped_uuid(),
                link.revision,
            )
        });
        for (kind, id, revision) in alerts.chain(support_bundles) {
            if problem.revisions.get(&revision).is_some() {
                continue;
            }
            slog::warn!(
                opctx.log,
                "this problem has a {kind} link associated with a revision \
                that is not in the sitrep; the link will not be created";
                "problem_id" => %problem_id,
                "linked_id" => %id,
                "revision" => %revision,
            );
            status.records_for_missing_revisions.push(format!(
                "{kind} {id} is attached to this problem at revision \
                 {revision}, but no such revision is requested in the sitrep"
            ));
        }
    }

    /// Sweep the `rendezvous_alert_created` marker table, using this
    /// activation's sitrep to decide which rows are still needed.
    async fn gc_alert_markers(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
    ) -> OpOutput<MarkerGcStatus> {
        let (_, ref sitrep) = *sitrep;
        let result = self
            .datastore
            .fm_rendezvous_alert_marker_gc(
                &opctx,
                sitrep.id(),
                sitrep.metadata.alert_generation,
            )
            .await;
        Self::marker_gc_output(&opctx.log, result)
    }

    /// Sweep the `rendezvous_support_bundle_created` marker table, using this
    /// activation's sitrep to decide which rows are still needed.
    async fn gc_support_bundle_markers(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
    ) -> OpOutput<MarkerGcStatus> {
        let (_, ref sitrep) = *sitrep;
        let result = self
            .datastore
            .fm_rendezvous_support_bundle_marker_gc(
                &opctx,
                sitrep.id(),
                sitrep.metadata.support_bundle_generation,
            )
            .await;
        Self::marker_gc_output(&opctx.log, result)
    }

    /// Sweep the `rendezvous_problem_created` marker table, using this
    /// activation's sitrep to decide which rows are still needed.
    async fn gc_problem_markers(
        self,
        sitrep: CurrentSitrep,
        opctx: OpContext,
    ) -> OpOutput<MarkerGcStatus> {
        let (_, ref sitrep) = *sitrep;
        let result = self
            .datastore
            .fm_rendezvous_problem_marker_gc(
                &opctx,
                sitrep.id(),
                sitrep.metadata.problem_generation,
            )
            .await;
        Self::marker_gc_output(&opctx.log, result)
    }

    /// Map the outcome of a `rendezvous_*_created` GC sweep into an
    /// [`OpOutput`].
    fn marker_gc_output(
        log: &slog::Logger,
        result: Result<MarkerGcResult, Error>,
    ) -> OpOutput<MarkerGcStatus> {
        match result {
            Ok(MarkerGcResult { rows_deleted, batches }) => {
                if rows_deleted > 0 {
                    slog::debug!(log, "GC swept {rows_deleted} marker row(s)",);
                }
                OpOutput {
                    details: MarkerGcStatus { rows_deleted, batches },
                    errors: Vec::new(),
                    result: OpResult::Completed,
                }
            }
            Err(e) => {
                slog::warn!(
                    log,
                    "marker GC failed";
                    "error" => InlineErrorChain::new(&e),
                );
                OpOutput {
                    details: MarkerGcStatus::default(),
                    errors: vec![InlineErrorChain::new(&e).to_string()],
                    result: OpResult::Completed,
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum EnsureProblemError {
    #[error("no problem was created, as the sitrep is out of date")]
    StaleSitrep,
    #[error(transparent)]
    Other(#[from] Error),
}

/// What a rendezvous op returns to [`FmRendezvous::spawn_op`].
struct OpOutput<T> {
    /// What the op did, reported as [`ExecutedOpStatus::details`].
    details: T,
    /// Failures of individual items, reported as [`ExecutedOpStatus::errors`].
    /// These do not stop the op.
    errors: Vec<String>,
    /// Whether the op ran to completion, or stopped early because a
    /// `SitrepGuardedInsert` found its sitrep to be stale. If it stopped,
    /// `details` and `errors` still describe the work it did before stopping.
    result: OpResult,
}

#[cfg(test)]
mod tests {
    use super::*;
    use assert_matches::assert_matches;
    use async_bb8_diesel::AsyncRunQueryDsl;
    use chrono::Utc;
    use diesel::prelude::*;
    use nexus_db_queries::db;
    use nexus_db_queries::db::pub_test_utils::TestDatabase;
    use nexus_db_queries::db::pub_test_utils::helpers::sled_upsert_expect_written;
    use nexus_db_queries::db::pub_test_utils::problem as helpers;
    use nexus_db_schema::schema::alert::dsl as alert_dsl;
    use nexus_types::alert::AlertClass;
    use nexus_types::fm;
    use nexus_types::fm::ereport::EreportData;
    use nexus_types::fm::ereport::Reporter;
    use nexus_types::support_bundle::BundleDataSelection;
    use omicron_generation_kinds::ProblemRevNum;
    use omicron_generation_kinds::SitrepAlertGeneration;
    use omicron_generation_kinds::SitrepProblemGeneration;
    use omicron_generation_kinds::SitrepSupportBundleGeneration;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::AlertUuid;
    use omicron_uuid_kinds::CaseEreportUuid;
    use omicron_uuid_kinds::CaseUuid;
    use omicron_uuid_kinds::CollectionUuid;
    use omicron_uuid_kinds::EreporterRestartUuid;
    use omicron_uuid_kinds::GenericUuid;
    use omicron_uuid_kinds::OmicronZoneUuid;
    use omicron_uuid_kinds::ProblemUuid;
    use omicron_uuid_kinds::RackUuid;
    use omicron_uuid_kinds::SitrepUuid;
    use omicron_uuid_kinds::SupportBundleUuid;

    /// Activators needed by `FmRendezvous`, pre-wired for testing.
    struct TestActivators {
        alert_dispatcher_activator: Activator,
        support_bundle_collector_activator: Activator,
        sitrep_loader_activator: Activator,
    }

    fn make_activators() -> TestActivators {
        let activators = TestActivators {
            alert_dispatcher_activator: Activator::new(),
            support_bundle_collector_activator: Activator::new(),
            sitrep_loader_activator: Activator::new(),
        };
        activators.alert_dispatcher_activator.mark_wired_up().unwrap();
        activators.support_bundle_collector_activator.mark_wired_up().unwrap();
        activators.sitrep_loader_activator.mark_wired_up().unwrap();
        activators
    }

    /// Returns the status of a rendezvous op, panicking if it was skipped.
    #[track_caller]
    fn executed<T>(op: &OpStatus<T>) -> &ExecutedOpStatus<T> {
        match op {
            OpStatus::Executed(status) => status,
            OpStatus::Skipped => {
                panic!("expected the op to have executed, but it was skipped")
            }
        }
    }

    async fn fetch_alert(
        datastore: &DataStore,
        alert: AlertUuid,
    ) -> Result<db::model::Alert, diesel::result::Error> {
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let result = alert_dsl::alert
            .filter(alert_dsl::id.eq(alert.into_untyped_uuid()))
            .select(db::model::Alert::as_select())
            .first_async(&*conn)
            .await;
        dbg!(result)
    }

    #[tokio::test]
    async fn test_alert_requests() {
        let logctx = dev::test_setup_log("test_alert_requests");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);

        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        // Initial activation should do nothing.
        let status = dbg!(task.actually_activate(opctx).await);
        assert_eq!(status.sitrep_id, None);

        // Now, create a new sitrep with alert requests.
        let sitrep1_id = SitrepUuid::new_v4();
        let alert1_id = AlertUuid::new_v4();
        let case1_id = CaseUuid::new_v4();
        let mut case1 = fm::Case {
            id: case1_id,
            metadata: fm::case::Metadata {
                created_sitrep_id: sitrep1_id,
                closed_sitrep_id: None,
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: "my great case".to_string(),
            },
            alerts_requested: iddqd::IdOrdMap::new(),
            ereports: iddqd::IdOrdMap::new(),
            support_bundles_requested: iddqd::IdOrdMap::new(),
            facts: iddqd::IdOrdMap::new(),
            problems: iddqd::IdOrdMap::new(),
        };
        case1
            .alerts_requested
            .insert_unique(fm::case::AlertRequest {
                id: alert1_id,
                class: AlertClass::TestFoo,
                version: 0,
                requested_sitrep_id: sitrep1_id,
                payload: serde_json::json!({}),
                comment: String::new(),
            })
            .unwrap();
        let sitrep1 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case1.clone()).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep1_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "test sitrep 1".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };

        // The sitrep-guard combinator in `fm_rendezvous_alert_create` consults
        // `fm_sitrep_history` to check that the rendezvous task's expected
        // generation matches the current one. Insert the sitrep so it shows up
        // in the DB before activating.
        datastore
            .fm_sitrep_insert(opctx, sitrep1.clone(), None)
            .await
            .expect("inserted sitrep1");

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep1_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                sitrep1,
            ))))
            .unwrap();

        let Status { sitrep_id, alerts, alert_marker_gc, .. } =
            dbg!(task.actually_activate(opctx).await);
        let alerts = executed(&alerts);
        let alert_marker_gc = executed(&alert_marker_gc);
        assert_eq!(sitrep_id, Some(sitrep1_id));
        assert_eq!(
            alerts.details,
            AlertCreationStatus {
                total_alerts_requested: 1,
                current_sitrep_alerts_requested: 1,
                alerts_created: 1,
                alerts_already_existed: 0,
                waiting_for_unpublished_revisions: 0,
                waiting_for_unknown_problems: 0,
            }
        );
        assert_matches!(alerts.result, OpResult::Completed);
        assert!(alerts.errors.is_empty());
        // The single `rendezvous_alert_created` marker row we just
        // inserted for `alert1` was stamped with the current sitrep's
        // `alert_generation`, so its `created_at_generation` *equals* the
        // current sitrep's `alert_generation`. The strict-inequality predicate
        // (`created_at_generation < sitrep_alert_generation`) excludes it.
        assert_eq!(alert_marker_gc.details.rows_deleted, 0);
        // The marker table holds far fewer rows than `SQL_BATCH_SIZE`, so the
        // sweep is always a single partial page.
        assert_eq!(alert_marker_gc.details.batches, 1);
        assert!(alert_marker_gc.errors.is_empty());
        let db_alert1 = fetch_alert(&datastore, alert1_id)
            .await
            .expect("alert1 must have been created");
        assert_eq!(db_alert1.class, db::model::AlertClass::TestFoo);
        assert_eq!(
            db_alert1.case_id.map(|id| id.into()),
            Some(case1_id),
            "alert1 should have case_id set to case1"
        );

        // Now, create a second sitrep sitrep with more alert requests.
        let sitrep2_id = SitrepUuid::new_v4();
        let alert2_id = AlertUuid::new_v4();
        let alert3_id = AlertUuid::new_v4();
        // Make a new case with its own alert request.
        let case2_id = CaseUuid::new_v4();
        let mut case2 = fm::Case {
            id: case2_id,
            metadata: fm::case::Metadata {
                created_sitrep_id: sitrep1_id,
                closed_sitrep_id: None,
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: "my other great case".to_string(),
            },
            alerts_requested: iddqd::IdOrdMap::new(),
            ereports: iddqd::IdOrdMap::new(),
            support_bundles_requested: iddqd::IdOrdMap::new(),
            facts: iddqd::IdOrdMap::new(),
            problems: iddqd::IdOrdMap::new(),
        };
        case2
            .alerts_requested
            .insert_unique(fm::case::AlertRequest {
                id: alert2_id,
                class: AlertClass::TestFooBar,
                version: 0,
                requested_sitrep_id: sitrep2_id,
                payload: serde_json::json!({}),
                comment: String::new(),
            })
            .unwrap();
        // Also, add a second alert request to the existing case.
        case1
            .alerts_requested
            .insert_unique(fm::case::AlertRequest {
                id: alert3_id,
                class: AlertClass::TestFooBaz,
                version: 0,
                requested_sitrep_id: sitrep2_id,
                payload: serde_json::json!({}),
                comment: String::new(),
            })
            .unwrap();
        let sitrep2 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case1.clone()).unwrap();
            cases.insert_unique(case2.clone()).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep2_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: Some(sitrep1_id),
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "test sitrep 2".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };

        datastore
            .fm_sitrep_insert(opctx, sitrep2.clone(), None)
            .await
            .expect("inserted sitrep2");

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep2_id,
                    version: 2,
                    time_made_current: Utc::now(),
                },
                sitrep2,
            ))))
            .unwrap();

        let status = dbg!(task.actually_activate(opctx).await);
        let Status { sitrep_id, alerts, alert_marker_gc, .. } = status;
        let alerts = executed(&alerts);
        let alert_marker_gc = executed(&alert_marker_gc);
        assert_eq!(sitrep_id, Some(sitrep2_id));
        assert_eq!(
            alerts.details,
            AlertCreationStatus {
                total_alerts_requested: 3,
                current_sitrep_alerts_requested: 2,
                alerts_created: 2,
                alerts_already_existed: 1,
                waiting_for_unpublished_revisions: 0,
                waiting_for_unknown_problems: 0,
            }
        );
        assert_matches!(alerts.result, OpResult::Completed);
        assert!(alerts.errors.is_empty());
        // As above: sitrep1 and sitrep2 carry the same alert_generation, so
        // every marker's `created_at_generation` equals it and nothing is
        // swept, in a single partial page.
        assert_eq!(alert_marker_gc.details.rows_deleted, 0);
        assert_eq!(alert_marker_gc.details.batches, 1);
        assert!(alert_marker_gc.errors.is_empty());

        let db_alert1 = fetch_alert(&datastore, alert1_id)
            .await
            .expect("alert1 must have been created");
        assert_eq!(db_alert1.class, db::model::AlertClass::TestFoo);
        assert_eq!(
            db_alert1.case_id.map(|id| id.into()),
            Some(case1_id),
            "alert1 should have case_id set to case1"
        );
        let db_alert2 = fetch_alert(&datastore, alert2_id)
            .await
            .expect("alert2 must have been created");
        assert_eq!(db_alert2.class, db::model::AlertClass::TestFooBar);
        assert_eq!(
            db_alert2.case_id.map(|id| id.into()),
            Some(case2_id),
            "alert2 should have case_id set to case2"
        );
        let db_alert3 = fetch_alert(&datastore, alert3_id)
            .await
            .expect("alert3 must have been created");
        assert_eq!(db_alert3.class, db::model::AlertClass::TestFooBaz);
        assert_eq!(
            db_alert3.case_id.map(|id| id.into()),
            Some(case1_id),
            "alert3 should have case_id set to case1"
        );

        // Neither activation saw a stale sitrep, so the sitrep loader should
        // not have been poked.
        sitrep_loader_activator.assert_not_activated(
            "sitrep loader should not be activated without a stale sitrep",
        );

        // Cleanup
        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// A stale activation (one whose sitrep's `alert_generation` is behind the
    /// latest sitrep in `fm_sitrep_history`) should be rejected in
    /// `fm_rendezvous_alert_create`. The rendezvous task is responsible for
    /// reporting that as `OpResult::StaleSitrep`, breaking out of the alert
    /// loop without interrupting anything else.
    #[tokio::test]
    async fn test_alert_requests_aborted_when_sitrep_is_stale() {
        let logctx = dev::test_setup_log(
            "test_alert_requests_aborted_when_sitrep_is_stale",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        // The stale activation's sitrep carries two alert requests and stamps
        // `alert_generation = 1`. Using two requests (rather than one) lets the
        // test confirm that the reported totals count every request in the
        // sitrep, not just how far the loop got before it aborted on the first
        // insert.
        let stale_sitrep_id = SitrepUuid::new_v4();
        let stale_alert_id = AlertUuid::new_v4();
        let stale_alert2_id = AlertUuid::new_v4();
        let stale_case_id = CaseUuid::new_v4();
        let stale_case = {
            let mut c = fm::Case {
                id: stale_case_id,
                metadata: fm::case::Metadata {
                    created_sitrep_id: stale_sitrep_id,
                    closed_sitrep_id: None,
                    de: fm::DiagnosisEngineKind::PowerShelf,
                    comment: "stale case".to_string(),
                },
                alerts_requested: iddqd::IdOrdMap::new(),
                ereports: iddqd::IdOrdMap::new(),
                support_bundles_requested: iddqd::IdOrdMap::new(),
                facts: iddqd::IdOrdMap::new(),
                problems: iddqd::IdOrdMap::new(),
            };
            for id in [stale_alert_id, stale_alert2_id] {
                c.alerts_requested
                    .insert_unique(fm::case::AlertRequest {
                        id,
                        class: AlertClass::TestFoo,
                        version: 0,
                        requested_sitrep_id: stale_sitrep_id,
                        payload: serde_json::json!({}),
                        comment: String::new(),
                    })
                    .unwrap();
            }
            c
        };
        let stale_sitrep = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(stale_case).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: stale_sitrep_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "stale sitrep".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::from_u32(1),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };
        datastore
            .fm_sitrep_insert(opctx, stale_sitrep.clone(), None)
            .await
            .expect("inserted stale sitrep");

        // A newer sitrep whose alert generation is ahead. Once it lands in
        // `fm_sitrep_history`, the database considers the stale activation's
        // sitrep out of date.
        let current_sitrep_id = SitrepUuid::new_v4();
        let current_sitrep = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: current_sitrep_id,
                inv_collection_id: CollectionUuid::new_v4(),
                parent_sitrep_id: Some(stale_sitrep_id),
                creator_id: OmicronZoneUuid::new_v4(),
                comment: "current sitrep".to_string(),
                time_created: Utc::now(),
                next_inv_min_time_started: Utc::now(),
                alert_generation: SitrepAlertGeneration::from_u32(2),
                support_bundle_generation: SitrepSupportBundleGeneration::new(),
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: iddqd::IdOrdMap::new(),
            ereports_by_id: Default::default(),
            problems: Default::default(),
        };
        datastore
            .fm_sitrep_insert(opctx, current_sitrep, None)
            .await
            .expect("inserted current sitrep");

        // Hand the stale sitrep to the rendezvous task. Attempting to insert
        // the first alert should result in an error because the sitrep is out
        // of date, and rendezvous execution should be aborted before
        // attempting to insert the other alert.
        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: stale_sitrep_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                stale_sitrep,
            ))))
            .unwrap();

        let status = dbg!(task.actually_activate(opctx).await);
        assert_eq!(status.sitrep_id, Some(stale_sitrep_id));
        let alerts = executed(&status.alerts);
        assert_eq!(
            alerts.details,
            AlertCreationStatus {
                // The totals count the sitrep's request set, not loop
                // progress: both requests are reported even though the loop
                // aborted on the first.
                total_alerts_requested: 2,
                current_sitrep_alerts_requested: 2,
                alerts_created: 0,
                alerts_already_existed: 0,
                waiting_for_unpublished_revisions: 0,
                waiting_for_unknown_problems: 0,
            }
        );
        assert_matches!(alerts.result, OpResult::StaleSitrep);
        assert!(alerts.errors.is_empty());
        // Neither alert row may have been inserted: the sitrep-guard fired
        // before the first request's inner INSERT could run, and the abort
        // skipped the second request entirely.
        for id in [stale_alert_id, stale_alert2_id] {
            assert_matches!(
                fetch_alert(&datastore, id).await,
                Err(diesel::result::Error::NotFound)
            );
        }
        // Support bundle processing should still have run: the stale-sitrep
        // outcome aborts only the alert loop, not the whole activation.
        assert_matches!(
            executed(&status.support_bundles).result,
            OpResult::Completed
        );
        // Detecting a stale sitrep should poke the sitrep loader so the
        // newer sitrep is picked up promptly.
        sitrep_loader_activator.assert_activated(
            "sitrep loader should be activated when a stale sitrep is detected",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// A stale activation whose sitrep's `support_bundle_generation`
    /// is behind the latest sitrep should be rejected by the sitrep-guard
    /// combinator inside `fm_rendezvous_support_bundle_create`. The rendezvous
    /// task reports that `StaleSitrep` error as `OpResult::StaleSitrep`,
    /// breaks out of the bundle loop without inserting any rows, and still
    /// runs the alert op.
    #[tokio::test]
    async fn test_bundle_requests_aborted_when_sitrep_is_stale() {
        let logctx = dev::test_setup_log(
            "test_bundle_requests_aborted_when_sitrep_is_stale",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        // Provision a free dataset so `fm_rendezvous_support_bundle_create`
        // reaches the sitrep-guard (the free-dataset lookup precedes the
        // guarded insert; without one we'd hit a capacity error before the
        // staleness check).
        create_sled_with_zpools(&datastore, &opctx, 1).await;

        // The stale activation's sitrep: carries two support bundle requests
        // and stamps the initial `support_bundle_generation`. Two requests
        // (rather than one) pin the totals' semantics: they count the
        // sitrep's full request set, not how far the loop got before
        // aborting on the first insert.
        let stale_sitrep_id = SitrepUuid::new_v4();
        let stale_bundle_id = SupportBundleUuid::new_v4();
        let stale_bundle2_id = SupportBundleUuid::new_v4();
        let stale_case_id = CaseUuid::new_v4();
        let stale_case = {
            let mut c = fm::Case {
                id: stale_case_id,
                metadata: fm::case::Metadata {
                    created_sitrep_id: stale_sitrep_id,
                    closed_sitrep_id: None,
                    de: fm::DiagnosisEngineKind::PowerShelf,
                    comment: "stale case".to_string(),
                },
                alerts_requested: iddqd::IdOrdMap::new(),
                ereports: iddqd::IdOrdMap::new(),
                support_bundles_requested: iddqd::IdOrdMap::new(),
                facts: iddqd::IdOrdMap::new(),
                problems: iddqd::IdOrdMap::new(),
            };
            for id in [stale_bundle_id, stale_bundle2_id] {
                c.support_bundles_requested
                    .insert_unique(fm::case::SupportBundleRequest {
                        id,
                        requested_sitrep_id: stale_sitrep_id,
                        data_selection: BundleDataSelection::all(),
                        comment: String::new(),
                    })
                    .unwrap();
            }
            c
        };
        let stale_sitrep = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(stale_case).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: stale_sitrep_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "stale sitrep".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };
        datastore
            .fm_sitrep_insert(opctx, stale_sitrep.clone(), None)
            .await
            .expect("inserted stale sitrep");

        // A newer sitrep whose support bundle generation is ahead. Once it
        // lands in `fm_sitrep_history`, the database considers the stale
        // activation's sitrep out of date.
        let current_sitrep_id = SitrepUuid::new_v4();
        let current_sitrep = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: current_sitrep_id,
                inv_collection_id: CollectionUuid::new_v4(),
                parent_sitrep_id: Some(stale_sitrep_id),
                creator_id: OmicronZoneUuid::new_v4(),
                comment: "current sitrep".to_string(),
                time_created: Utc::now(),
                next_inv_min_time_started: Utc::now(),
                alert_generation: SitrepAlertGeneration::new(),
                support_bundle_generation: SitrepSupportBundleGeneration::new()
                    .next(),
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: iddqd::IdOrdMap::new(),
            ereports_by_id: Default::default(),
            problems: Default::default(),
        };
        datastore
            .fm_sitrep_insert(opctx, current_sitrep, None)
            .await
            .expect("inserted current sitrep");

        // Hand the stale sitrep to the rendezvous task. Its first support
        // bundle request should trip the sitrep-guard combinator and surface
        // as a `StaleSitrep` error, which the task reports as
        // `OpResult::StaleSitrep`, breaking out of the bundle loop before the
        // second request is attempted.
        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: stale_sitrep_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                stale_sitrep,
            ))))
            .unwrap();

        let status = dbg!(task.actually_activate(opctx).await);
        assert_eq!(status.sitrep_id, Some(stale_sitrep_id));
        let support_bundles = executed(&status.support_bundles);
        assert_eq!(
            support_bundles.details,
            SupportBundleCreationStatus {
                // The totals count the sitrep's request set, not loop
                // progress: both requests are reported even though the loop
                // aborted on the first.
                total_bundles_requested: 2,
                current_sitrep_bundles_requested: 2,
                bundles_created: 0,
                bundles_already_existed: 0,
            }
        );
        assert_matches!(support_bundles.result, OpResult::StaleSitrep);
        assert!(support_bundles.errors.is_empty());
        // Neither bundle row may have been inserted: the sitrep-guard fired
        // before the first request's inner INSERT could run, and the abort
        // skipped the second request entirely.
        for id in [stale_bundle_id, stale_bundle2_id] {
            assert_matches!(
                fetch_support_bundle(&datastore, id).await,
                Err(diesel::result::Error::NotFound)
            );
        }
        // Alert processing should still have run: the stale-sitrep outcome
        // aborts only the bundle loop, not the whole activation.
        assert_matches!(executed(&status.alerts).result, OpResult::Completed);
        // Detecting a stale sitrep should poke the sitrep loader so the
        // newer sitrep is picked up promptly.
        sitrep_loader_activator.assert_activated(
            "sitrep loader should be activated when a stale sitrep is detected",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }
    /// Paginate through all unseen ereports, collecting every row.
    ///
    /// This bypasses the production `ereports_list_unmarked` (which filters
    /// by `known_ereport_classes`) because the test wants to verify that
    /// rendezvous marked *every* ereport in a sitrep, regardless of class.
    async fn list_all_unseen_ereports(
        datastore: &DataStore,
    ) -> Vec<db::model::Ereport> {
        use nexus_db_schema::schema::ereport::dsl;
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        dsl::ereport
            .filter(dsl::marked_seen_in.is_null())
            .filter(dsl::time_deleted.is_null())
            .order_by((dsl::restart_id, dsl::ena))
            .select(db::model::Ereport::as_select())
            .load_async(&*conn)
            .await
            .expect("failed to list unseen ereports")
    }

    /// Asserts that each of the provided ereport IDs has been marked as
    /// seen in the provided sitrep in the database, and that none of them
    /// appear in the `ereports_list_unseen` query results.
    async fn assert_ereports_seen_in(
        datastore: &DataStore,
        opctx: &OpContext,
        ids: &[ereport_types::EreportId],
        sitrep_id: SitrepUuid,
    ) {
        let unseen = list_all_unseen_ereports(datastore).await;
        for &id in ids {
            let ereport =
                datastore.ereport_fetch(opctx, id).await.unwrap_or_else(|e| {
                    panic!("ereport {id} must exist in db: {e}")
                });
            assert_eq!(
                ereport.marked_seen_in.map(SitrepUuid::from),
                Some(sitrep_id),
                "ereport {id} should be marked seen in {sitrep_id}"
            );
            assert!(
                !unseen.iter().any(|e| e.id() == id),
                "ereport {id} is marked seen but still appears in \
                 the unseen list"
            );

            eprintln!("- ereport {id} is seen in {sitrep_id}");
        }
    }

    /// Asserts that each of the provided ereport IDs has NOT been marked
    /// as seen in the database (i.e. `marked_seen_in` is `None`), and
    /// that all of them appear in the `ereports_list_unseen` query
    /// results.
    async fn assert_ereports_unseen(
        datastore: &DataStore,
        opctx: &OpContext,
        ids: &[ereport_types::EreportId],
    ) {
        let unseen = list_all_unseen_ereports(datastore).await;
        for &id in ids {
            let ereport =
                datastore.ereport_fetch(opctx, id).await.unwrap_or_else(|e| {
                    panic!("ereport {id} must exist in db: {e}")
                });
            assert!(
                ereport.marked_seen_in.is_none(),
                "ereport {id} should not be marked seen, but has \
                 marked_seen_in = {:?}",
                ereport.marked_seen_in,
            );
            assert!(
                unseen.iter().any(|e| e.id() == id),
                "ereport {id} is not marked seen but is missing from \
                 the unseen list"
            );
            eprintln!("- ereport {id} is unseen");
        }
    }

    #[tokio::test]
    async fn test_mark_ereports_seen() {
        let logctx = dev::test_setup_log("test_mark_ereports_seen");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);

        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        let restart_id = EreporterRestartUuid::new_v4();
        let collector_id = OmicronZoneUuid::new_v4();
        let rack_id = RackUuid::new_v4();
        let time_collected = Utc::now();
        let reporter = Reporter::Sp {
            sp_type: nexus_types::inventory::SpType::Sled,
            slot: 0,
        };

        let ereport1_id =
            ereport_types::EreportId { restart_id, ena: ereport_types::Ena(2) };
        let ereport1_data = EreportData {
            part_number: Some("9130000019".to_string()),
            serial_number: Some("BRM420069".to_string()),
            class: Some("ereport.test.one".to_string()),
            report: serde_json::json!({"info": "first ereport"}),
        };
        let ereport2_id =
            ereport_types::EreportId { restart_id, ena: ereport_types::Ena(3) };
        let ereport2_data = EreportData {
            part_number: Some("9130000019".to_string()),
            serial_number: Some("BRM420069".to_string()),
            class: Some("ereport.test.two".to_string()),
            report: serde_json::json!({"info": "second ereport"}),
        };
        let ereport3_id =
            ereport_types::EreportId { restart_id, ena: ereport_types::Ena(4) };
        let ereport3_data = EreportData {
            part_number: Some("9130000019".to_string()),
            serial_number: Some("BRM420069".to_string()),
            class: Some("ereport.test.three".to_string()),
            report: serde_json::json!({"info": "third ereport"}),
        };
        datastore
            .ereports_insert(
                &opctx,
                restart_id,
                time_collected,
                collector_id,
                rack_id,
                reporter,
                vec![
                    (ereport1_id.ena, ereport1_data.clone()),
                    (ereport2_id.ena, ereport2_data.clone()),
                    (ereport3_id.ena, ereport3_data.clone()),
                ],
            )
            .await
            .expect("failed to insert ereports");

        // Verify all three ereports are currently unseen.
        assert_ereports_unseen(
            &datastore,
            opctx,
            &[ereport1_id, ereport2_id, ereport3_id],
        )
        .await;

        // Build a sitrep that references ereport1 and ereport2 (but NOT
        // ereport3)
        let sitrep1_id = SitrepUuid::new_v4();
        let case1_id = CaseUuid::new_v4();
        let case1 = {
            let mut ereports = iddqd::IdOrdMap::new();
            ereports
                .insert_unique(fm::case::CaseEreport {
                    id: CaseEreportUuid::new_v4(),
                    ereport: Arc::new(fm::ereport::Ereport::new(
                        ereport1_id,
                        time_collected,
                        collector_id,
                        ereport1_data.clone(),
                        reporter,
                    )),
                    assigned_sitrep_id: sitrep1_id,
                    comment: "ereport 1 for case 1".to_string(),
                })
                .unwrap();
            ereports
                .insert_unique(fm::case::CaseEreport {
                    id: CaseEreportUuid::new_v4(),
                    ereport: Arc::new(fm::ereport::Ereport::new(
                        ereport2_id,
                        time_collected,
                        collector_id,
                        ereport2_data.clone(),
                        reporter,
                    )),
                    assigned_sitrep_id: sitrep1_id,
                    comment: "ereport 2 for case 1".to_string(),
                })
                .unwrap();
            fm::Case {
                id: case1_id,
                metadata: fm::case::Metadata {
                    created_sitrep_id: sitrep1_id,
                    closed_sitrep_id: None,
                    de: fm::DiagnosisEngineKind::PowerShelf,
                    comment: "case with two ereports".to_string(),
                },
                ereports,
                alerts_requested: iddqd::IdOrdMap::new(),
                support_bundles_requested: iddqd::IdOrdMap::new(),
                facts: iddqd::IdOrdMap::new(),
                problems: iddqd::IdOrdMap::new(),
            }
        };

        let sitrep1 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case1.clone()).unwrap();
            let mut ereports_by_id = iddqd::IdOrdMap::new();
            for case in cases.iter() {
                ereports_by_id
                    .extend(case.ereports.iter().map(|ce| ce.ereport.clone()));
            }
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep1_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "sitrep with ereports 1 and 2".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id,
                problems: Default::default(),
            }
        };

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep1_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                sitrep1,
            ))))
            .unwrap();

        // First activation should mark ereport1 and ereport2 as seen
        let Status { sitrep_id, ereport_marking, .. } =
            dbg!(task.actually_activate(opctx).await);
        let ereport_marking = executed(&ereport_marking);
        assert_eq!(sitrep_id, Some(sitrep1_id));
        assert_eq!(
            ereport_marking.details.total_ereports_in_sitrep, 2,
            "sitrep should contain 2 ereports"
        );
        assert_eq!(
            ereport_marking.details.ereports_marked_seen, 2,
            "both ereports should have been newly marked as seen"
        );
        assert!(
            ereport_marking.errors.is_empty(),
            "there should be no errors: {:?}",
            ereport_marking.errors
        );

        // Verify the database records: ereport1 and ereport2 should have
        // `marked_seen_in` set to sitrep1_id, and ereport3 should still
        // be unseen.
        assert_ereports_seen_in(
            &datastore,
            opctx,
            &[ereport1_id, ereport2_id],
            sitrep1_id,
        )
        .await;
        assert_ereports_unseen(&datastore, opctx, &[ereport3_id]).await;

        // Second activation: ereport1 and ereport2 are already marked
        // seen in the sitrep, so they should NOT be marked again
        let Status { sitrep_id, ereport_marking, .. } =
            dbg!(task.actually_activate(opctx).await);
        let ereport_marking = executed(&ereport_marking);
        assert_eq!(sitrep_id, Some(sitrep1_id));

        assert_eq!(
            ereport_marking.details.total_ereports_in_sitrep, 2,
            "sitrep still contains 2 ereports"
        );
        assert_eq!(
            ereport_marking.details.ereports_marked_seen, 0,
            "no ereports should be newly marked as seen on re-activation, \
             because both were already marked seen"
        );
        assert!(
            ereport_marking.errors.is_empty(),
            "there should be no errors on re-activation: {:?}",
            ereport_marking.errors
        );

        // Verify the database records haven't changed: ereport1 and ereport2
        // should still reference sitrep1_id, and ereport3 should still be
        // unseen.
        assert_ereports_seen_in(
            &datastore,
            opctx,
            &[ereport1_id, ereport2_id],
            sitrep1_id,
        )
        .await;
        assert_ereports_unseen(&datastore, opctx, &[ereport3_id]).await;

        // Cleanup
        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test that when a new sitrep adds ereport3 (previously unseen), only
    /// ereport3 gets marked, while ereport1 and ereport2 (already marked by
    /// the previous sitrep) are not re-marked.
    #[tokio::test]
    async fn test_mark_ereports_seen_across_sitreps() {
        let logctx =
            dev::test_setup_log("test_mark_ereports_seen_across_sitreps");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);

        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        let restart_id = EreporterRestartUuid::new_v4();
        let collector_id = OmicronZoneUuid::new_v4();
        let rack_id = RackUuid::new_v4();
        let reporter = Reporter::Sp {
            sp_type: nexus_types::inventory::SpType::Sled,
            slot: 1,
        };
        let time_collected = Utc::now();
        let ereport1_id =
            ereport_types::EreportId { restart_id, ena: ereport_types::Ena(2) };
        let ereport1_data = EreportData {
            part_number: Some("9130000019".to_string()),
            serial_number: Some("BRM420069".to_string()),
            class: Some("ereport.test.one".to_string()),
            report: serde_json::json!({"info": "first ereport"}),
        };
        let ereport2_id =
            ereport_types::EreportId { restart_id, ena: ereport_types::Ena(3) };
        let ereport2_data = EreportData {
            part_number: Some("9130000019".to_string()),
            serial_number: Some("BRM420069".to_string()),
            class: Some("ereport.test.two".to_string()),
            report: serde_json::json!({"info": "second ereport"}),
        };
        let ereport3_id =
            ereport_types::EreportId { restart_id, ena: ereport_types::Ena(4) };
        let ereport3_data = EreportData {
            part_number: Some("9130000019".to_string()),
            serial_number: Some("BRM420069".to_string()),
            class: Some("ereport.test.three".to_string()),
            report: serde_json::json!({"info": "third ereport"}),
        };
        datastore
            .ereports_insert(
                opctx,
                restart_id,
                time_collected,
                collector_id,
                rack_id,
                reporter,
                vec![
                    (ereport1_id.ena, ereport1_data.clone()),
                    (ereport2_id.ena, ereport2_data.clone()),
                    (ereport3_id.ena, ereport3_data.clone()),
                ],
            )
            .await
            .expect("failed to insert ereports");

        //  Sitrep 1: references only ereport1
        let sitrep1_id = SitrepUuid::new_v4();
        let case1 = {
            let mut ereports = iddqd::IdOrdMap::new();
            ereports
                .insert_unique(fm::case::CaseEreport {
                    id: CaseEreportUuid::new_v4(),
                    ereport: Arc::new(fm::ereport::Ereport::new(
                        ereport1_id,
                        time_collected,
                        collector_id,
                        ereport1_data.clone(),
                        reporter,
                    )),
                    assigned_sitrep_id: sitrep1_id,
                    comment: "ereport 1".to_string(),
                })
                .unwrap();
            fm::Case {
                id: CaseUuid::new_v4(),
                metadata: fm::case::Metadata {
                    created_sitrep_id: sitrep1_id,
                    closed_sitrep_id: None,
                    de: fm::DiagnosisEngineKind::PowerShelf,
                    comment: "case with ereport 1".to_string(),
                },
                ereports,
                alerts_requested: iddqd::IdOrdMap::new(),
                support_bundles_requested: iddqd::IdOrdMap::new(),
                facts: iddqd::IdOrdMap::new(),
                problems: iddqd::IdOrdMap::new(),
            }
        };

        let sitrep1 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case1.clone()).unwrap();
            let mut ereports_by_id = iddqd::IdOrdMap::new();
            for case in cases.iter() {
                ereports_by_id
                    .extend(case.ereports.iter().map(|ce| ce.ereport.clone()));
            }
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep1_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "sitrep 1: only ereport 1".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id,
                problems: Default::default(),
            }
        };

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep1_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                sitrep1,
            ))))
            .unwrap();

        // Activate with sitrep 1 --- should mark only ereport1.
        let Status { ereport_marking, .. } =
            dbg!(task.actually_activate(opctx).await);
        let ereport_marking = executed(&ereport_marking);
        assert_eq!(ereport_marking.details.ereports_marked_seen, 1);

        // Verify DB state after sitrep 1.
        assert_ereports_seen_in(&datastore, opctx, &[ereport1_id], sitrep1_id)
            .await;
        assert_ereports_unseen(&datastore, opctx, &[ereport2_id, ereport3_id])
            .await;

        // Sitrep 2: carries forward ereport1 AND adds ereport2 and
        // ereport3
        let sitrep2_id = SitrepUuid::new_v4();
        let ereport1_seen = fm::ereport::Ereport {
            id: ereport1_id,
            time_collected,
            collector_id,
            data: ereport1_data.clone(),
            reporter,
            marked_seen_in: Some(sitrep1_id),
        };

        let case2 = {
            let mut ereports = iddqd::IdOrdMap::new();
            ereports
                .insert_unique(fm::case::CaseEreport {
                    id: CaseEreportUuid::new_v4(),
                    ereport: Arc::new(ereport1_seen),
                    assigned_sitrep_id: sitrep1_id,
                    comment: "ereport 1 (carried forward)".to_string(),
                })
                .unwrap();
            ereports
                .insert_unique(fm::case::CaseEreport {
                    id: CaseEreportUuid::new_v4(),
                    ereport: Arc::new(fm::ereport::Ereport::new(
                        ereport2_id,
                        time_collected,
                        collector_id,
                        ereport2_data.clone(),
                        reporter,
                    )),
                    assigned_sitrep_id: sitrep2_id,
                    comment: "ereport 2 newly added".to_string(),
                })
                .unwrap();
            ereports
                .insert_unique(fm::case::CaseEreport {
                    id: CaseEreportUuid::new_v4(),
                    ereport: Arc::new(fm::ereport::Ereport::new(
                        ereport3_id,
                        time_collected,
                        collector_id,
                        ereport3_data.clone(),
                        reporter,
                    )),
                    assigned_sitrep_id: sitrep2_id,
                    comment: "ereport 3 newly added".to_string(),
                })
                .unwrap();
            fm::Case {
                id: CaseUuid::new_v4(),
                metadata: fm::case::Metadata {
                    created_sitrep_id: sitrep1_id,
                    closed_sitrep_id: None,
                    de: fm::DiagnosisEngineKind::PowerShelf,
                    comment: "case with all three ereports".to_string(),
                },
                ereports,
                alerts_requested: iddqd::IdOrdMap::new(),
                support_bundles_requested: iddqd::IdOrdMap::new(),
                facts: iddqd::IdOrdMap::new(),
                problems: iddqd::IdOrdMap::new(),
            }
        };

        let sitrep2 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case2.clone()).unwrap();
            let mut ereports_by_id = iddqd::IdOrdMap::new();
            for case in cases.iter() {
                ereports_by_id
                    .extend(case.ereports.iter().map(|ce| ce.ereport.clone()));
            }
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep2_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: Some(sitrep1_id),
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "sitrep 2: all three ereports".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id,
                problems: Default::default(),
            }
        };

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep2_id,
                    version: 2,
                    time_made_current: Utc::now(),
                },
                sitrep2,
            ))))
            .unwrap();

        // Activate with sitrep 2 --- should mark ereport2 and ereport3, but
        // NOT re-mark ereport1 (it is already seen and filtered out before
        // the query).
        let Status { ereport_marking, .. } =
            dbg!(task.actually_activate(opctx).await);
        let ereport_marking = executed(&ereport_marking);
        assert_eq!(
            ereport_marking.details.total_ereports_in_sitrep, 3,
            "sitrep2 contains all 3 ereports"
        );
        assert_eq!(
            ereport_marking.details.ereports_marked_seen, 2,
            "only ereport2 and ereport3 should be newly marked"
        );
        assert!(ereport_marking.errors.is_empty());
        assert_ereports_seen_in(&datastore, opctx, &[ereport1_id], sitrep1_id)
            .await;
        assert_ereports_seen_in(
            &datastore,
            opctx,
            &[ereport2_id, ereport3_id],
            sitrep2_id,
        )
        .await;

        // Cleanup
        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Create a sled with zpools and debug datasets so support bundle
    /// allocation can succeed.
    ///
    /// Note, this helper is similar to `TestSled`/`create_sled_and_zpools` in
    /// the `support_bundle` datastore tests. Consider consolidating them if
    /// more tests need similar setup.
    async fn create_sled_with_zpools(
        datastore: &DataStore,
        opctx: &OpContext,
        pool_count: usize,
    ) {
        use nexus_db_model::RendezvousDebugDataset;
        use nexus_db_model::SledBaseboard;
        use nexus_db_model::SledCpuFamily;
        use nexus_db_model::SledSystemHardware;
        use nexus_db_model::SledUpdate;
        use nexus_db_model::Zpool;
        use omicron_common::api::external::ByteCount;
        use omicron_generation_kinds::SledRegistrationGeneration;
        use omicron_uuid_kinds::BlueprintUuid;
        use omicron_uuid_kinds::DatasetUuid;
        use omicron_uuid_kinds::PhysicalDiskUuid;
        use omicron_uuid_kinds::RackUuid;
        use omicron_uuid_kinds::SledUuid;
        use omicron_uuid_kinds::ZpoolUuid;

        let sled_id = SledUuid::new_v4();
        let sled = SledUpdate::new(
            sled_id,
            "[::1]:0".parse().unwrap(),
            0,
            SledBaseboard {
                serial_number: format!("test-sled-{sled_id}"),
                part_number: "test-part".to_string(),
                revision: 0,
            },
            SledSystemHardware {
                is_scrimlet: false,
                usable_hardware_threads: 4,
                usable_physical_ram: ByteCount::from(1024 * 1024).into(),
                reservoir_size: ByteCount::from(0).into(),
                cpu_family: SledCpuFamily::AmdMilan,
            },
            RackUuid::new_v4(),
            SledRegistrationGeneration::new(),
        );
        sled_upsert_expect_written(datastore, sled).await;

        let blueprint_id = BlueprintUuid::new_v4();
        for _ in 0..pool_count {
            let zpool_id = ZpoolUuid::new_v4();
            let zpool = Zpool::new(
                zpool_id,
                sled_id,
                PhysicalDiskUuid::new_v4(),
                ByteCount::from(0).into(),
            );
            datastore.zpool_insert(opctx, zpool).await.unwrap();

            let dataset = RendezvousDebugDataset::new(
                DatasetUuid::new_v4(),
                zpool_id,
                blueprint_id,
            );
            datastore
                .debug_dataset_insert_if_not_exists(opctx, dataset)
                .await
                .unwrap();
        }
    }

    async fn fetch_support_bundle(
        datastore: &DataStore,
        bundle_id: SupportBundleUuid,
    ) -> Result<db::model::SupportBundle, diesel::result::Error> {
        use nexus_db_schema::schema::support_bundle::dsl as sb_dsl;
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        sb_dsl::support_bundle
            .filter(sb_dsl::id.eq(bundle_id.into_untyped_uuid()))
            .select(db::model::SupportBundle::as_select())
            .first_async(&*conn)
            .await
    }

    #[tokio::test]
    async fn test_support_bundle_requests() {
        let logctx = dev::test_setup_log("test_support_bundle_requests");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);

        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let nexus_id = OmicronZoneUuid::new_v4();
        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            nexus_id,
        );

        // Create zpools/datasets so support bundle allocation can succeed.
        create_sled_with_zpools(&datastore, &opctx, 3).await;

        // Build a sitrep with a case containing a support bundle request.
        let sitrep1_id = SitrepUuid::new_v4();
        let case1_id = CaseUuid::new_v4();
        let bundle1_id = SupportBundleUuid::new_v4();

        let mut case1 = fm::Case {
            id: case1_id,
            metadata: fm::case::Metadata {
                created_sitrep_id: sitrep1_id,
                closed_sitrep_id: None,
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: "case with support bundle request".to_string(),
            },
            alerts_requested: iddqd::IdOrdMap::new(),
            ereports: iddqd::IdOrdMap::new(),
            support_bundles_requested: iddqd::IdOrdMap::new(),
            facts: iddqd::IdOrdMap::new(),
            problems: iddqd::IdOrdMap::new(),
        };
        case1
            .support_bundles_requested
            .insert_unique(fm::case::SupportBundleRequest {
                id: bundle1_id,
                requested_sitrep_id: sitrep1_id,
                data_selection: BundleDataSelection::all(),
                comment: "test support bundle".to_string(),
            })
            .unwrap();

        let sitrep1 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case1.clone()).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep1_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "test sitrep 1".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };

        // The sitrep-guard combinator in `fm_rendezvous_support_bundle_create`
        // consults `fm_sitrep_history` to check that the rendezvous task's
        // expected generation matches the current one.
        // Insert the sitrep so it shows up in the DB before activating.
        datastore
            .fm_sitrep_insert(opctx, sitrep1.clone(), None)
            .await
            .expect("inserted sitrep1");

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep1_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                sitrep1,
            ))))
            .unwrap();

        // First activation: should create the support bundle.
        let status = dbg!(task.actually_activate(opctx).await);
        assert_eq!(status.sitrep_id, Some(sitrep1_id));
        let support_bundles = executed(&status.support_bundles);
        assert_eq!(
            support_bundles.details,
            SupportBundleCreationStatus {
                total_bundles_requested: 1,
                current_sitrep_bundles_requested: 1,
                bundles_created: 1,
                bundles_already_existed: 0,
            }
        );
        assert_matches!(support_bundles.result, OpResult::Completed);
        assert!(support_bundles.errors.is_empty());

        // The bundle-side GC op ran against the real
        // `rendezvous_support_bundle_created` / `fm_support_bundle_request`
        // tables; an error here would mean the identifiers the generic query
        // splices for `SupportBundle` don't match the real schema.
        let support_bundle_marker_gc =
            executed(&status.support_bundle_marker_gc);
        assert!(
            support_bundle_marker_gc.errors.is_empty(),
            "support bundle marker GC should not have failed: {:?}",
            support_bundle_marker_gc.errors,
        );

        // The bundle should exist in the database in Collecting state.
        let db_bundle = fetch_support_bundle(&datastore, bundle1_id)
            .await
            .expect("bundle1 must have been created");
        assert_eq!(db_bundle.state, db::model::SupportBundleState::Collecting,);
        assert_eq!(db_bundle.fm_case_id.map(|id| id.into()), Some(case1_id),);
        assert_eq!(
            db_bundle.reason_for_creation, "test support bundle",
            "DE-provided comment should be used as reason_for_creation",
        );

        // The DE-built selection had no time bounds; creation must have
        // stamped the default start bound onto the persisted selection.
        let authz_bundle = nexus_db_queries::authz::SupportBundle::new(
            nexus_db_queries::authz::FLEET,
            bundle1_id,
            omicron_common::api::external::LookupType::ById(
                bundle1_id.into_untyped_uuid(),
            ),
        );
        let selection = datastore
            .support_bundle_data_selection_get(opctx, &authz_bundle)
            .await
            .expect("should read created bundle's data selection");
        assert!(selection.time_range().start().is_some());

        // The collector should have been activated.
        support_bundle_collector_activator.assert_activated(
            "collector should be activated when bundles are created",
        );

        // Build a second sitrep that carries forward the existing bundle
        // request from sitrep1 and adds a new one. The task should create
        // only the new bundle (the old one already exists and hits a
        // conflict, which is treated as a no-op).
        let sitrep2_id = SitrepUuid::new_v4();
        let bundle2_id = SupportBundleUuid::new_v4();
        case1
            .support_bundles_requested
            .insert_unique(fm::case::SupportBundleRequest {
                id: bundle2_id,
                requested_sitrep_id: sitrep2_id,
                data_selection: BundleDataSelection::all(),
                comment: String::new(),
            })
            .unwrap();

        let sitrep2 = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case1.clone()).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep2_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: Some(sitrep1_id),
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "test sitrep 2".to_string(),
                    time_created: Utc::now(),
                    next_inv_min_time_started: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };

        datastore
            .fm_sitrep_insert(opctx, sitrep2.clone(), None)
            .await
            .expect("inserted sitrep2");

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep2_id,
                    version: 2,
                    time_made_current: Utc::now(),
                },
                sitrep2,
            ))))
            .unwrap();

        // Activation with sitrep2: should create only the new bundle. The
        // carried-forward request is satisfied by its marker, so it counts as
        // already-existed rather than created.
        let status = dbg!(task.actually_activate(opctx).await);
        let support_bundles = executed(&status.support_bundles);
        assert_eq!(
            support_bundles.details,
            SupportBundleCreationStatus {
                total_bundles_requested: 2,
                current_sitrep_bundles_requested: 1,
                bundles_created: 1,
                bundles_already_existed: 1,
            }
        );
        assert_matches!(support_bundles.result, OpResult::Completed);
        assert!(support_bundles.errors.is_empty());

        // Verify the second bundle exists.
        let db_bundle2 = fetch_support_bundle(&datastore, bundle2_id)
            .await
            .expect("bundle2 must have been created");
        assert_eq!(db_bundle2.state, db::model::SupportBundleState::Collecting,);

        // Cleanup
        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_support_bundle_requests_capacity_error() {
        let logctx =
            dev::test_setup_log("test_support_bundle_requests_capacity_error");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (sitrep_tx, sitrep_rx) = watch::channel(None);

        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();

        let nexus_id = OmicronZoneUuid::new_v4();
        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            nexus_id,
        );

        // Do NOT create any zpools/datasets, so bundle allocation will fail
        // due to insufficient capacity.

        let sitrep_id = SitrepUuid::new_v4();
        let case_id = CaseUuid::new_v4();
        let bundle_id = SupportBundleUuid::new_v4();

        let mut case = fm::Case {
            id: case_id,
            metadata: fm::case::Metadata {
                created_sitrep_id: sitrep_id,
                closed_sitrep_id: None,
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: "case with no capacity".to_string(),
            },
            alerts_requested: iddqd::IdOrdMap::new(),
            ereports: iddqd::IdOrdMap::new(),
            support_bundles_requested: iddqd::IdOrdMap::new(),
            facts: iddqd::IdOrdMap::new(),
            problems: iddqd::IdOrdMap::new(),
        };
        case.support_bundles_requested
            .insert_unique(fm::case::SupportBundleRequest {
                id: bundle_id,
                requested_sitrep_id: sitrep_id,
                data_selection: BundleDataSelection::all(),
                comment: String::new(),
            })
            .unwrap();

        let sitrep = {
            let mut cases = iddqd::IdOrdMap::new();
            cases.insert_unique(case).unwrap();
            fm::Sitrep {
                metadata: fm::SitrepMetadata {
                    id: sitrep_id,
                    inv_collection_id: CollectionUuid::new_v4(),
                    parent_sitrep_id: None,
                    next_inv_min_time_started: Utc::now(),
                    creator_id: OmicronZoneUuid::new_v4(),
                    comment: "test sitrep no capacity".to_string(),
                    time_created: Utc::now(),
                    alert_generation: SitrepAlertGeneration::new(),
                    support_bundle_generation:
                        SitrepSupportBundleGeneration::new(),
                    problem_generation: SitrepProblemGeneration::new(),
                },
                cases,
                ereports_by_id: Default::default(),
                problems: Default::default(),
            }
        };

        datastore
            .fm_sitrep_insert(opctx, sitrep.clone(), None)
            .await
            .expect("inserted sitrep");

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                sitrep,
            ))))
            .unwrap();

        let status = dbg!(task.actually_activate(opctx).await);
        let support_bundles = executed(&status.support_bundles);
        assert_eq!(support_bundles.errors.len(), 1);
        assert_matches!(support_bundles.result, OpResult::Completed);
        let support_bundles = &support_bundles.details;
        assert_eq!(support_bundles.bundles_created, 0);
        assert_eq!(support_bundles.total_bundles_requested, 1);

        // The bundle should NOT exist in the database.
        let result = fetch_support_bundle(&datastore, bundle_id).await;
        assert!(
            result.is_err(),
            "bundle should not exist when capacity is exhausted"
        );

        // The collector should NOT have been activated (no bundles created).
        support_bundle_collector_activator.assert_not_activated(
            "collector should not be activated when no bundles were created",
        );

        // Cleanup
        db.terminate().await;
        logctx.cleanup_successful();
    }

    // --- Problem rendezvous ---

    fn problem_revision(
        number: u32,
        sitrep_id: SitrepUuid,
        resolved: bool,
    ) -> fm::problem::SitrepRevision {
        fm::problem::SitrepRevision {
            number: ProblemRevNum::from_u32(number),
            requested_sitrep_id: sitrep_id,
            state: if resolved {
                fm::problem::ProblemState::Resolved(fm::problem::Resolution {
                    time_resolved: omicron_common::now_db_precision(),
                    message: "test problem resolved".to_string(),
                })
            } else {
                fm::problem::ProblemState::Active
            },
            code: fm::problem::ProblemCode::UnhealthyZpool,
            summary: format!("test problem (rev {number})"),
            description: format!("a test problem at revision {number}"),
            action_required: "none".to_string(),
        }
    }

    fn alert_link(
        alert_id: AlertUuid,
        revision: u32,
        sitrep_id: SitrepUuid,
    ) -> fm::problem::AlertLink {
        fm::problem::AlertLink {
            alert_id,
            revision: ProblemRevNum::from_u32(revision),
            linked_sitrep_id: sitrep_id,
            comment: String::new(),
        }
    }

    /// Returns a case requesting an alert for each of `alert_ids`.
    fn case_requesting_alerts(
        sitrep_id: SitrepUuid,
        alert_ids: impl IntoIterator<Item = AlertUuid>,
    ) -> fm::Case {
        let mut case = fm::Case {
            id: CaseUuid::new_v4(),
            metadata: fm::case::Metadata {
                created_sitrep_id: sitrep_id,
                closed_sitrep_id: None,
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: "case with problems".to_string(),
            },
            alerts_requested: iddqd::IdOrdMap::new(),
            ereports: iddqd::IdOrdMap::new(),
            support_bundles_requested: iddqd::IdOrdMap::new(),
            facts: iddqd::IdOrdMap::new(),
            problems: iddqd::IdOrdMap::new(),
        };
        for id in alert_ids {
            case.alerts_requested
                .insert_unique(fm::case::AlertRequest {
                    id,
                    class: AlertClass::TestFoo,
                    version: 0,
                    requested_sitrep_id: sitrep_id,
                    payload: serde_json::json!({}),
                    comment: String::new(),
                })
                .unwrap();
        }
        case
    }

    fn sitrep_with_problems(
        id: SitrepUuid,
        parent_sitrep_id: Option<SitrepUuid>,
        problem_generation: SitrepProblemGeneration,
        cases: impl IntoIterator<Item = fm::Case>,
        problems: impl IntoIterator<Item = fm::problem::SitrepProblem>,
    ) -> fm::Sitrep {
        fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id,
                inv_collection_id: CollectionUuid::new_v4(),
                parent_sitrep_id,
                creator_id: OmicronZoneUuid::new_v4(),
                comment: format!("sitrep {id}"),
                time_created: Utc::now(),
                next_inv_min_time_started: Utc::now(),
                alert_generation: SitrepAlertGeneration::new(),
                support_bundle_generation: SitrepSupportBundleGeneration::new(),
                problem_generation,
            },
            cases: cases.into_iter().collect(),
            ereports_by_id: Default::default(),
            problems: fm::problem::AllProblems::try_from_iter(problems)
                .expect("test problems should be valid"),
        }
    }

    /// Inserts `sitrep` into the database, hands it to the rendezvous task,
    /// and activates the task.
    async fn activate_with(
        task: &mut FmRendezvous,
        opctx: &OpContext,
        datastore: &DataStore,
        sitrep_tx: &watch::Sender<Option<CurrentSitrep>>,
        sitrep: fm::Sitrep,
        version: u32,
    ) -> Status {
        let id = sitrep.id();
        datastore
            .fm_sitrep_insert(opctx, sitrep.clone(), None)
            .await
            .expect("inserted sitrep");
        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id,
                    version,
                    time_made_current: Utc::now(),
                },
                sitrep,
            ))))
            .unwrap();
        dbg!(task.actually_activate(opctx).await)
    }

    /// Counts a problem's revision records.
    async fn count_revisions(datastore: &DataStore, id: ProblemUuid) -> i64 {
        use nexus_db_schema::schema::problem_revision::dsl;
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        dsl::problem_revision
            .filter(dsl::problem_id.eq(id.into_untyped_uuid()))
            .count()
            .get_result_async(&*conn)
            .await
            .unwrap()
    }

    /// Tests creating a problem with its revisions and links, sending an alert
    /// linked to it, and then making a later revision current.
    #[tokio::test]
    async fn test_problem_requests() {
        let logctx = dev::test_setup_log("test_problem_requests");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();
        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        let sitrep1_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let alert_id = AlertUuid::new_v4();
        let bundle_id = SupportBundleUuid::new_v4();
        let mut problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: sitrep1_id,
            comment: "a test problem".to_string(),
            revisions: [problem_revision(1, sitrep1_id, false)]
                .into_iter()
                .collect(),
            alerts: [alert_link(alert_id, 1, sitrep1_id)].into_iter().collect(),
            support_bundles: [fm::problem::SupportBundleLink {
                support_bundle_id: bundle_id,
                revision: ProblemRevNum::from_u32(1),
                linked_sitrep_id: sitrep1_id,
                comment: String::new(),
            }]
            .into_iter()
            .collect(),
            causes: iddqd::IdOrdMap::new(),
        };
        let case = case_requesting_alerts(sitrep1_id, [alert_id]);
        let sitrep1 = sitrep_with_problems(
            sitrep1_id,
            None,
            SitrepProblemGeneration::new(),
            [case.clone()],
            [problem.clone()],
        );

        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep1, 1)
                .await;
        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::Completed);
        assert!(problems.errors.is_empty());
        assert_eq!(
            *problems.details,
            ProblemRendezvousStatus {
                total_problems_requested: 1,
                current_sitrep_problems_requested: 1,
                problems: [ProblemStatus {
                    problem_id,
                    record: ProblemRecord::Created {
                        current_revision: ProblemRevNum::from_u32(1)
                    },
                    latest_revision: ProblemRevNum::from_u32(1),
                    revisions_created: 1,
                    revisions_made_current: 1,
                    alert_links_created: 1,
                    support_bundle_links_created: 1,
                    records_for_missing_revisions: Vec::new(),
                    ensure_error: None,
                }]
                .into_iter()
                .collect(),
            }
        );
        assert_eq!(
            helpers::load_problem(&datastore, problem_id)
                .await
                .current_revision(),
            ProblemRevNum::from_u32(1),
        );
        // We created the problem before we started creating alerts, so we
        // should have created the linked alert in this activation, too.
        let alerts = executed(&status.alerts);
        assert_eq!(alerts.details.alerts_created, 1);
        assert_eq!(alerts.details.waiting_for_unpublished_revisions, 0);
        assert_eq!(alerts.details.waiting_for_unknown_problems, 0);
        fetch_alert(&datastore, alert_id)
            .await
            .expect("the alert linked to a published problem is created");

        // A later sitrep resolves the problem in a new revision.
        let sitrep2_id = SitrepUuid::new_v4();
        problem
            .revisions
            .insert_unique(problem_revision(2, sitrep2_id, true))
            .unwrap();
        let sitrep2 = sitrep_with_problems(
            sitrep2_id,
            Some(sitrep1_id),
            SitrepProblemGeneration::new(),
            [case],
            [problem],
        );
        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep2, 2)
                .await;
        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::Completed);
        assert!(problems.errors.is_empty());
        assert_eq!(
            *problems.details,
            ProblemRendezvousStatus {
                total_problems_requested: 1,
                current_sitrep_problems_requested: 0,
                problems: [ProblemStatus {
                    problem_id,
                    record: ProblemRecord::AlreadyCreated {
                        current_revision: ProblemRevNum::from_u32(2)
                    },
                    latest_revision: ProblemRevNum::from_u32(2),
                    revisions_created: 1,
                    revisions_made_current: 1,
                    alert_links_created: 0,
                    support_bundle_links_created: 0,
                    records_for_missing_revisions: Vec::new(),
                    ensure_error: None,
                }]
                .into_iter()
                .collect(),
            }
        );
        assert_eq!(
            helpers::load_problem(&datastore, problem_id)
                .await
                .current_revision(),
            ProblemRevNum::from_u32(2),
        );
        assert_eq!(count_revisions(&datastore, problem_id).await, 2);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that an alert linked to a problem that problem rendezvous didn't
    /// get to isn't created, while an unlinked alert is.
    ///
    /// We give the task a sitrep with a stale `problem_generation` and a
    /// current `alert_generation`, so that problem rendezvous stops before it
    /// learns anything about the problem, but alert rendezvous still runs.
    #[tokio::test]
    async fn test_alerts_wait_for_unknown_problems() {
        let logctx =
            dev::test_setup_log("test_alerts_wait_for_unknown_problems");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();
        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        let stale_sitrep_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let linked_alert_id = AlertUuid::new_v4();
        let unlinked_alert_id = AlertUuid::new_v4();
        let problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: stale_sitrep_id,
            comment: "a test problem".to_string(),
            revisions: [problem_revision(1, stale_sitrep_id, false)]
                .into_iter()
                .collect(),
            alerts: [alert_link(linked_alert_id, 1, stale_sitrep_id)]
                .into_iter()
                .collect(),
            support_bundles: iddqd::IdOrdMap::new(),
            causes: iddqd::IdOrdMap::new(),
        };
        let stale_sitrep = sitrep_with_problems(
            stale_sitrep_id,
            None,
            SitrepProblemGeneration::new(),
            [case_requesting_alerts(
                stale_sitrep_id,
                [linked_alert_id, unlinked_alert_id],
            )],
            [problem],
        );
        datastore
            .fm_sitrep_insert(opctx, stale_sitrep.clone(), None)
            .await
            .expect("inserted stale sitrep");

        // Insert a newer sitrep with a later problem generation, but the same
        // alert generation. The task will find that its sitrep is stale when
        // it tries to create the problem, but not when it creates alerts.
        let current_sitrep = sitrep_with_problems(
            SitrepUuid::new_v4(),
            Some(stale_sitrep_id),
            SitrepProblemGeneration::new().next(),
            [],
            [],
        );
        datastore
            .fm_sitrep_insert(opctx, current_sitrep, None)
            .await
            .expect("inserted current sitrep");

        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: stale_sitrep_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                stale_sitrep,
            ))))
            .unwrap();
        let status = dbg!(task.actually_activate(opctx).await);

        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::StaleSitrep);
        // The task found out its sitrep was stale when it tried to create the
        // first problem, before it did anything for that problem.
        assert!(problems.details.problems.is_empty());

        let alerts = executed(&status.alerts);
        assert_matches!(alerts.result, OpResult::Completed);
        assert!(alerts.errors.is_empty());
        assert_eq!(alerts.details.alerts_created, 1);
        // Problem rendezvous never got to the problem, so we don't know
        // whether it has been published.
        assert_eq!(alerts.details.waiting_for_unpublished_revisions, 0);
        assert_eq!(alerts.details.waiting_for_unknown_problems, 1);
        assert_matches!(
            fetch_alert(&datastore, linked_alert_id).await,
            Err(diesel::result::Error::NotFound),
            "an alert linked to a problem that may not have been published \
             must not be created"
        );
        fetch_alert(&datastore, unlinked_alert_id)
            .await
            .expect("an alert with no linked problems should be created");

        sitrep_loader_activator.assert_activated(
            "sitrep loader should be activated when a stale sitrep is detected",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that if we create a problem but then fail to publish it, we don't
    /// create alerts that are linked to it.
    #[tokio::test]
    async fn test_alerts_wait_for_problems_that_failed() {
        let logctx =
            dev::test_setup_log("test_alerts_wait_for_problems_that_failed");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();
        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        // The problem's first revision is numbered 0, which isn't a valid
        // revision number, so creating it will fail after we've created the
        // problem record. Since revisions are made current in order, we won't
        // make revision 1 current either, and the problem won't be published.
        let sitrep_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let linked_alert_id = AlertUuid::new_v4();
        let unlinked_alert_id = AlertUuid::new_v4();
        let problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: sitrep_id,
            comment: "a problem we can't publish".to_string(),
            revisions: [
                problem_revision(0, sitrep_id, false),
                problem_revision(1, sitrep_id, false),
            ]
            .into_iter()
            .collect(),
            alerts: [alert_link(linked_alert_id, 1, sitrep_id)]
                .into_iter()
                .collect(),
            support_bundles: iddqd::IdOrdMap::new(),
            causes: iddqd::IdOrdMap::new(),
        };
        let sitrep = sitrep_with_problems(
            sitrep_id,
            None,
            SitrepProblemGeneration::new(),
            [case_requesting_alerts(
                sitrep_id,
                [linked_alert_id, unlinked_alert_id],
            )],
            [problem],
        );

        // The sitrep table might reject the bad link too, so we store a sitrep
        // with the same generations but no problems in the database, and only
        // give the task the sitrep with the bad link. The guarded inserts only
        // compare generations, so the task won't think its sitrep is stale.
        datastore
            .fm_sitrep_insert(
                opctx,
                sitrep_with_problems(
                    sitrep_id,
                    None,
                    SitrepProblemGeneration::new(),
                    [],
                    [],
                ),
                None,
            )
            .await
            .expect("inserted sitrep");
        sitrep_tx
            .send(Some(Arc::new((
                fm::SitrepVersion {
                    id: sitrep_id,
                    version: 1,
                    time_made_current: Utc::now(),
                },
                sitrep,
            ))))
            .unwrap();
        let status = dbg!(task.actually_activate(opctx).await);

        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::Completed);

        // Errors are recorded in the individual problem's status.
        let mut details = (*problems.details).clone();
        let ensure_error = details
            .problems
            .get_mut(&problem_id)
            .expect("there should be a status for the problem")
            .ensure_error
            .take();
        assert!(
            ensure_error.as_deref().is_some_and(|e| e.contains("revision 0")),
            "the problem's status should record the error creating revision \
             0, got {ensure_error:?}"
        );
        assert_eq!(
            details,
            ProblemRendezvousStatus {
                total_problems_requested: 1,
                current_sitrep_problems_requested: 1,
                problems: [ProblemStatus {
                    problem_id,
                    record: ProblemRecord::Created {
                        current_revision: ProblemRevNum::ZERO
                    },
                    latest_revision: ProblemRevNum::from_u32(1),
                    revisions_created: 0,
                    revisions_made_current: 0,
                    alert_links_created: 0,
                    support_bundle_links_created: 0,
                    records_for_missing_revisions: Vec::new(),
                    ensure_error: None,
                }]
                .into_iter()
                .collect(),
            }
        );
        assert_eq!(
            helpers::load_problem(&datastore, problem_id)
                .await
                .current_revision(),
            ProblemRevNum::ZERO,
        );

        let alerts = executed(&status.alerts);
        assert_matches!(alerts.result, OpResult::Completed);
        assert!(alerts.errors.is_empty());
        assert_eq!(alerts.details.alerts_created, 1);
        // Problem rendezvous determined that the problem has no current
        // revision.
        assert_eq!(alerts.details.waiting_for_unpublished_revisions, 1);
        assert_eq!(alerts.details.waiting_for_unknown_problems, 0);
        assert_matches!(
            fetch_alert(&datastore, linked_alert_id).await,
            Err(diesel::result::Error::NotFound),
            "an alert linked to an unpublished problem must not be created"
        );
        fetch_alert(&datastore, unlinked_alert_id)
            .await
            .expect("an alert with no linked problems should be created");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that rendezvous doesn't create new records for a deleted problem,
    /// but still creates alerts that are linked to it.
    #[tokio::test]
    async fn test_deleted_problem() {
        let logctx = dev::test_setup_log("test_deleted_problem");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let TestActivators {
            alert_dispatcher_activator,
            support_bundle_collector_activator,
            sitrep_loader_activator,
        } = make_activators();
        let mut task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            alert_dispatcher_activator.clone(),
            support_bundle_collector_activator.clone(),
            sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );

        let sitrep1_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let mut problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: sitrep1_id,
            comment: "a test problem".to_string(),
            revisions: [problem_revision(1, sitrep1_id, true)]
                .into_iter()
                .collect(),
            alerts: iddqd::IdOrdMap::new(),
            support_bundles: iddqd::IdOrdMap::new(),
            causes: iddqd::IdOrdMap::new(),
        };
        let sitrep1 = sitrep_with_problems(
            sitrep1_id,
            None,
            SitrepProblemGeneration::new(),
            [],
            [problem.clone()],
        );
        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep1, 1)
                .await;
        assert_matches!(
            executed(&status.problems).details.problems.get(&problem_id),
            Some(ProblemStatus { record, .. }) if record.has_been_published()
        );

        // The (resolved) problem is deleted.
        datastore
            .problem_soft_delete(
                opctx,
                &authz::Problem::new(
                    authz::FLEET,
                    problem_id,
                    LookupType::by_id(problem_id),
                ),
            )
            .await
            .expect("deleting a resolved problem should succeed");

        // A later sitrep still carries the problem, now with an additional
        // revision and a linked alert.
        let sitrep2_id = SitrepUuid::new_v4();
        let alert_id = AlertUuid::new_v4();
        problem
            .revisions
            .insert_unique(problem_revision(2, sitrep2_id, true))
            .unwrap();
        problem
            .alerts
            .insert_unique(alert_link(alert_id, 2, sitrep2_id))
            .unwrap();
        let sitrep2 = sitrep_with_problems(
            sitrep2_id,
            Some(sitrep1_id),
            SitrepProblemGeneration::new(),
            [case_requesting_alerts(sitrep2_id, [alert_id])],
            [problem],
        );
        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep2, 2)
                .await;

        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::Completed);
        assert!(problems.errors.is_empty());
        assert_eq!(
            *problems.details,
            ProblemRendezvousStatus {
                total_problems_requested: 1,
                current_sitrep_problems_requested: 0,
                problems: [ProblemStatus {
                    problem_id,
                    record: ProblemRecord::Deleted,
                    latest_revision: ProblemRevNum::from_u32(2),
                    revisions_created: 0,
                    revisions_made_current: 0,
                    alert_links_created: 0,
                    support_bundle_links_created: 0,
                    records_for_missing_revisions: Vec::new(),
                    ensure_error: None,
                }]
                .into_iter()
                .collect(),
            }
        );
        // No records were created for the deleted problem.
        assert_eq!(count_revisions(&datastore, problem_id).await, 1);
        assert_eq!(
            helpers::count_alert_attachments(&datastore, problem_id).await,
            0
        );
        // We treat a deleted problem as published, so we should have created
        // the linked alert.
        let alerts = executed(&status.alerts);
        assert_eq!(alerts.details.alerts_created, 1);
        assert_eq!(alerts.details.waiting_for_unpublished_revisions, 0);
        assert_eq!(alerts.details.waiting_for_unknown_problems, 0);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Returns a rendezvous task, the sender for its sitreps, and its
    /// activators.
    fn problem_task(
        datastore: &Arc<DataStore>,
    ) -> (FmRendezvous, watch::Sender<Option<CurrentSitrep>>, TestActivators)
    {
        let (sitrep_tx, sitrep_rx) = watch::channel(None);
        let activators = make_activators();
        let task = FmRendezvous::new(
            datastore.clone(),
            sitrep_rx,
            activators.alert_dispatcher_activator.clone(),
            activators.support_bundle_collector_activator.clone(),
            activators.sitrep_loader_activator.clone(),
            OmicronZoneUuid::new_v4(),
        );
        (task, sitrep_tx, activators)
    }

    /// Tests that when a sitrep contains several revisions of a problem that
    /// haven't been published, rendezvous makes each of them current in turn,
    /// creating each revision's links before making it current.
    #[tokio::test]
    async fn test_problem_revisions_published_in_order() {
        let logctx =
            dev::test_setup_log("test_problem_revisions_published_in_order");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (mut task, sitrep_tx, _activators) = problem_task(datastore);

        let sitrep_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: sitrep_id,
            comment: "a test problem".to_string(),
            revisions: [
                problem_revision(1, sitrep_id, false),
                problem_revision(2, sitrep_id, false),
                problem_revision(3, sitrep_id, true),
            ]
            .into_iter()
            .collect(),
            alerts: [
                alert_link(AlertUuid::new_v4(), 1, sitrep_id),
                alert_link(AlertUuid::new_v4(), 3, sitrep_id),
            ]
            .into_iter()
            .collect(),
            support_bundles: [fm::problem::SupportBundleLink {
                support_bundle_id: SupportBundleUuid::new_v4(),
                revision: ProblemRevNum::from_u32(2),
                linked_sitrep_id: sitrep_id,
                comment: String::new(),
            }]
            .into_iter()
            .collect(),
            causes: iddqd::IdOrdMap::new(),
        };
        let sitrep = sitrep_with_problems(
            sitrep_id,
            None,
            SitrepProblemGeneration::new(),
            [],
            [problem],
        );

        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep, 1)
                .await;
        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::Completed);
        assert!(problems.errors.is_empty(), "{:?}", problems.errors);
        assert_eq!(
            problems.details.problems.get(&problem_id),
            Some(&ProblemStatus {
                problem_id,
                record: ProblemRecord::Created {
                    current_revision: ProblemRevNum::from_u32(3)
                },
                latest_revision: ProblemRevNum::from_u32(3),
                revisions_created: 3,
                // Each revision was made current in turn, rather than only
                // the latest one.
                revisions_made_current: 3,
                alert_links_created: 2,
                support_bundle_links_created: 1,
                records_for_missing_revisions: Vec::new(),
                ensure_error: None,
            }),
        );
        assert_eq!(
            helpers::load_problem(&datastore, problem_id)
                .await
                .current_revision(),
            ProblemRevNum::from_u32(3),
        );
        assert_eq!(count_revisions(&datastore, problem_id).await, 3);
        assert_eq!(
            helpers::count_alert_attachments(&datastore, problem_id).await,
            2
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests that rendezvous doesn't revisit revisions at or below a problem's
    /// current revision, since every record for them must already exist.
    #[tokio::test]
    async fn test_problem_skips_current_revisions() {
        let logctx =
            dev::test_setup_log("test_problem_skips_current_revisions");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (mut task, sitrep_tx, _activators) = problem_task(datastore);

        let sitrep1_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let mut problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: sitrep1_id,
            comment: "a test problem".to_string(),
            revisions: [
                problem_revision(1, sitrep1_id, false),
                problem_revision(2, sitrep1_id, false),
            ]
            .into_iter()
            .collect(),
            alerts: iddqd::IdOrdMap::new(),
            support_bundles: iddqd::IdOrdMap::new(),
            causes: iddqd::IdOrdMap::new(),
        };
        let sitrep1 = sitrep_with_problems(
            sitrep1_id,
            None,
            SitrepProblemGeneration::new(),
            [],
            [problem.clone()],
        );
        activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep1, 1)
            .await;
        assert_eq!(
            helpers::load_problem(&datastore, problem_id)
                .await
                .current_revision(),
            ProblemRevNum::from_u32(2),
        );

        // Remove revision 1's record behind rendezvous' back. Nothing should
        // ever do this; we do it so that we can tell whether rendezvous looked
        // at revision 1 again. If it did, it would re-create the record.
        {
            use nexus_db_schema::schema::problem_revision::dsl;
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let deleted = diesel::delete(dsl::problem_revision)
                .filter(dsl::problem_id.eq(problem_id.into_untyped_uuid()))
                .filter(dsl::revision.eq(1i64))
                .execute_async(&*conn)
                .await
                .unwrap();
            assert_eq!(deleted, 1);
        }

        // A later sitrep adds revision 3.
        let sitrep2_id = SitrepUuid::new_v4();
        problem
            .revisions
            .insert_unique(problem_revision(3, sitrep2_id, true))
            .unwrap();
        let sitrep2 = sitrep_with_problems(
            sitrep2_id,
            Some(sitrep1_id),
            SitrepProblemGeneration::new(),
            [],
            [problem],
        );
        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep2, 2)
                .await;
        let problems = executed(&status.problems);
        assert!(problems.errors.is_empty(), "{:?}", problems.errors);
        let problem_status = problems
            .details
            .problems
            .get(&problem_id)
            .expect("there should be a status for the problem");
        assert_eq!(problem_status.revisions_created, 1);
        assert_eq!(problem_status.revisions_made_current, 1);
        assert_eq!(
            problem_status.record,
            ProblemRecord::AlreadyCreated {
                current_revision: ProblemRevNum::from_u32(3)
            }
        );
        // Only revisions 2 and 3 exist: rendezvous didn't re-create revision
        // 1, because it was below the problem's current revision.
        assert_eq!(count_revisions(&datastore, problem_id).await, 2);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Tests the behavior of problem rendezvous when encountering revision
    /// child records (i.e. alert/support bundle attachments) that reference
    /// revisions that don't exist.
    #[tokio::test]
    async fn test_problem_records_for_missing_revisions() {
        let logctx =
            dev::test_setup_log("test_problem_records_for_missing_revisions");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (mut task, sitrep_tx, _activators) = problem_task(datastore);

        let sitrep_id = SitrepUuid::new_v4();
        let problem_id = ProblemUuid::new_v4();
        let problem = fm::problem::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: sitrep_id,
            comment: "a test problem".to_string(),
            // There is no revision 2.
            revisions: [
                problem_revision(1, sitrep_id, false),
                problem_revision(3, sitrep_id, false),
            ]
            .into_iter()
            .collect(),
            alerts: [
                alert_link(AlertUuid::new_v4(), 3, sitrep_id),
                // Past the latest revision.
                alert_link(AlertUuid::new_v4(), 4, sitrep_id),
            ]
            .into_iter()
            .collect(),
            support_bundles: [fm::problem::SupportBundleLink {
                support_bundle_id: SupportBundleUuid::new_v4(),
                // In the gap between revisions.
                revision: ProblemRevNum::from_u32(2),
                linked_sitrep_id: sitrep_id,
                comment: String::new(),
            }]
            .into_iter()
            .collect(),
            causes: iddqd::IdOrdMap::new(),
        };
        let sitrep = sitrep_with_problems(
            sitrep_id,
            None,
            SitrepProblemGeneration::new(),
            [],
            [problem],
        );

        let status =
            activate_with(&mut task, opctx, datastore, &sitrep_tx, sitrep, 1)
                .await;
        let problems = executed(&status.problems);
        assert_matches!(problems.result, OpResult::Completed);

        // Errors are recorded in the individual problem's status object.
        let mut problem_status = problems
            .details
            .problems
            .get(&problem_id)
            .expect("there should be a status for the problem")
            .clone();
        // One for the alert past the latest revision, and one for the support
        // bundle in the gap between revisions.
        let missing =
            std::mem::take(&mut problem_status.records_for_missing_revisions);
        assert_eq!(missing.len(), 2, "{missing:?}");
        assert!(
            missing.iter().any(|r| r.starts_with("alert ")
                && r.contains("at revision 4")),
            "{missing:?}"
        );
        assert!(
            missing.iter().any(|r| r.starts_with("support bundle ")
                && r.contains("at revision 2")),
            "{missing:?}"
        );

        assert_eq!(
            problem_status,
            ProblemStatus {
                problem_id,
                record: ProblemRecord::Created {
                    current_revision: ProblemRevNum::from_u32(3)
                },
                latest_revision: ProblemRevNum::from_u32(3),
                revisions_created: 2,
                revisions_made_current: 2,
                alert_links_created: 1,
                support_bundle_links_created: 0,
                records_for_missing_revisions: Vec::new(),
                ensure_error: None,
            },
        );
        assert_eq!(
            helpers::count_alert_attachments(&datastore, problem_id).await,
            1
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
