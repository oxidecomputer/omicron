// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Sitrep builder

use crate::analysis_input;
use iddqd::IdOrdMap;
use nexus_types::fm;
use nexus_types::inventory;
use omicron_generation_kinds::SitrepAlertGeneration;
use omicron_generation_kinds::SitrepProblemGeneration;
use omicron_generation_kinds::SitrepSupportBundleGeneration;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::SitrepUuid;
use slog::Logger;
use std::sync::Arc;

mod case;
pub use case::{AllCases, CaseBuilder};
pub(crate) mod rng;
pub use rng::SitrepBuilderRng;
mod problem;
pub use problem::{ActiveProblemRequest, ProblemSetBuilder, RevisionBuilder};

#[derive(Debug)]
pub struct SitrepBuilder<'a> {
    logger: Logger,
    debug_log: fm::analysis_reports::DebugLog,
    pub inventory: &'a inventory::Collection,
    pub parent_sitrep: Option<&'a fm::Sitrep>,
    pub active_problems: ProblemSetBuilder<'a>,
    pub sitrep_id: SitrepUuid,
    pub cases: case::AllCases,
    /// The analysis input this builder was constructed from; `cases` is
    /// seeded from its open cases.
    input: &'a analysis_input::Input,
    closed_cases_copied_forward: &'a IdOrdMap<fm::Case>,
    resolved_problems_copied_forward: &'a IdOrdMap<Arc<fm::SitrepProblem>>,
    alerts_changed: bool,
    support_bundles_changed: bool,
    resolved_problems_dropped: usize,
    comment: String,
}

/// Generation counters inherited from the parent sitrep, or the initial
/// generation on the first-ever sitrep. Read once by [`SitrepBuilder::build`]
/// to seed the stamped generations on the child.
#[derive(Debug, Clone, Copy)]
struct ParentGenerations {
    alert_generation: SitrepAlertGeneration,
    support_bundle_generation: SitrepSupportBundleGeneration,
    problem_generation: SitrepProblemGeneration,
}

impl ParentGenerations {
    /// Initial generations for the first sitrep, which has no parent.
    fn new() -> Self {
        Self {
            alert_generation: SitrepAlertGeneration::new(),
            support_bundle_generation: SitrepSupportBundleGeneration::new(),
            problem_generation: SitrepProblemGeneration::new(),
        }
    }
}

impl<'a> SitrepBuilder<'a> {
    pub fn new(log: &Logger, inputs: &'a analysis_input::Input) -> Self {
        Self::new_with_rng(log, inputs, SitrepBuilderRng::from_entropy())
    }

    pub fn new_with_rng(
        log: &Logger,
        inputs: &'a analysis_input::Input,
        mut rng: SitrepBuilderRng,
    ) -> Self {
        let parent_sitrep = inputs.parent_sitrep();
        let inventory = inputs.inventory();

        // TODO(eliza): should the RNG also be seeded with the parent sitrep
        // UUID and/or the Omicron zone UUID? Hmm.
        let sitrep_id = rng.sitrep_id();
        let log = log.new(slog::o!(
            "sitrep_id" => format!("{sitrep_id:?}"),
            "parent_sitrep_id" => format!("{:?}", parent_sitrep.as_ref().map(|s| s.id())),
            "inv_collection_id" => format!("{:?}", inventory.id),
        ));

        let active_problems = ProblemSetBuilder::new(
            rng.problem_builder_rng(),
            sitrep_id,
            inputs.active_problems(),
            log.clone(),
        );
        let cases = case::AllCases::new(log.clone(), sitrep_id, inputs, rng);
        let closed_cases_copied_forward = inputs.closed_cases_copied_forward();
        let resolved_problems_copied_forward =
            inputs.resolved_problems_copied_forward();

        slog::info!(
            &log,
            "building sitrep {sitrep_id:?}";
            "existing_open_cases" => cases.len(),
            "closed_cases_copied_forward" => closed_cases_copied_forward.len(),
            "existing_active_problems" => inputs.active_problems().len(),
            "resolved_problems_copied_forward" =>
                resolved_problems_copied_forward.len(),
        );

        SitrepBuilder {
            logger: log,
            debug_log: fm::analysis_reports::DebugLog::default(),
            sitrep_id,
            inventory,
            parent_sitrep,
            comment: String::new(),
            input: inputs,
            closed_cases_copied_forward,
            resolved_problems_copied_forward,
            alerts_changed: inputs.alerts_changed(),
            support_bundles_changed: inputs.support_bundles_changed(),
            resolved_problems_dropped: inputs.resolved_problems_dropped(),
            active_problems,
            cases,
        }
    }

    /// The analysis input this builder was constructed from.
    ///
    /// The returned reference borrows the input (lifetime `'a`), not the
    /// builder, so callers may hold it while mutating the builder.
    pub fn input(&self) -> &'a analysis_input::Input {
        self.input
    }

    pub fn comment(&self) -> &str {
        &self.comment
    }

    pub fn comment_mut(&mut self) -> &mut String {
        &mut self.comment
    }

    pub fn log_event(
        &mut self,
        event: impl ToString,
    ) -> fm::analysis_reports::LogEntryBuilder<'_> {
        self.debug_log.entry(&self.logger, event)
    }

    pub fn log_warning(
        &mut self,
        event: impl ToString,
    ) -> fm::analysis_reports::LogEntryBuilder<'_> {
        self.debug_log.warning(&self.logger, event)
    }

    /// The parent sitrep's generations, or the initial generation on the
    /// first-ever sitrep.
    fn parent_generations(&self) -> ParentGenerations {
        self.parent_sitrep
            .map(|p| ParentGenerations {
                alert_generation: p.metadata.alert_generation,
                support_bundle_generation: p.metadata.support_bundle_generation,
                problem_generation: p.metadata.problem_generation,
            })
            .unwrap_or_else(ParentGenerations::new)
    }

    pub fn build(
        mut self,
        creator_id: OmicronZoneUuid,
        time_created: chrono::DateTime<chrono::Utc>,
    ) -> (fm::Sitrep, fm::analysis_reports::AnalysisReport) {
        let parent = self.parent_generations();
        let alert_generation = if self.cases.alert_set_changed()
            || self.alerts_changed
        {
            let new_gen = parent.alert_generation.next();
            self.log_event("alerts changed").kv("generation", new_gen.as_u64());
            new_gen
        } else {
            parent.alert_generation
        };
        let support_bundle_generation =
            if self.cases.support_bundle_set_changed()
                || self.support_bundles_changed
            {
                let new_gen = parent.support_bundle_generation.next();
                self.log_event("support bundles changed")
                    .kv("generation", new_gen.as_u64());
                new_gen
            } else {
                parent.support_bundle_generation
            };

        let new_active_problems =
            self.active_problems.new_active_problems_requested();

        // Dropping a resolved problem from the sitrep changes the set of
        // requested problems just as much as requesting a new one does. If the
        // generation weren't bumped, the marker GC run against this sitrep
        // could delete the dropped problem's creation marker while rendezvous
        // tasks executing the parent sitrep, at the same generation, still
        // request the problem, and they could re-create it if it had been
        // hard-deleted.
        let problems_dropped = self.resolved_problems_dropped;
        let problem_generation =
            if new_active_problems > 0 || problems_dropped > 0 {
                let new_gen = parent.problem_generation.next();
                self.log_event("requested problems changed")
                    .kv("generation", new_gen.as_u64())
                    .kv("new_active_problems", new_active_problems)
                    .kv("resolved_problems_dropped", problems_dropped);
                new_gen
            } else {
                parent.problem_generation
            };

        let mut ereports_by_id = iddqd::IdOrdMap::new();
        let mut report_cases = IdOrdMap::new();
        let cases = self
            .cases
            .cases
            .into_iter()
            // Note that entries are only pushed to `report_cases` for open
            // cases, as the closed cases which are just being copied forward
            // into the next sitrep have, by construction, not been changed in
            // this builder, since they weren't exposed for modification by the
            // builder API. Thus, we really don't have anything new to say about
            // them that's worth including in the report, as the fact that they
            // were copied forward will be recorded in the input report.
            .map(|mut case_builder| {
                // Before building the case, make sure it does not add any links
                // to problems that do not exist in this sitrep.
                case_builder
                    .ensure_new_problem_links_exist(&self.active_problems);
                let (case, report) = case_builder.build();
                report_cases.insert_unique(report).expect(
                    "we are iterating over an IdOrdMap, so the entries \
                     should already be unique",
                );
                case
            })
            .chain(self.closed_cases_copied_forward.iter().cloned())
            .inspect(|case| {
                ereports_by_id
                    .extend(case.ereports.iter().map(|ce| ce.ereport.clone()));
            })
            .collect();
        let (mut problems, problem_report) = self.active_problems.build();
        // Like closed cases, resolved problems which are copied forward were
        // never exposed to the builder API, so they are unchanged, and have
        // nothing to report.
        problems
            .try_extend(self.resolved_problems_copied_forward.iter().cloned())
            .expect(
                "resolved problems copied forward come from the parent \
                 sitrep, so they are valid and unique among themselves. they \
                 can't share an ID with an active problem from the parent \
                 sitrep, and new problems are given random IDs, so they \
                 shouldn't collide with those either",
            );
        let report = fm::analysis_reports::AnalysisReport {
            log: self.debug_log,
            sitrep_id: self.sitrep_id,
            comment: self.comment.clone(),
            cases: report_cases,
            active_problems: problem_report,
        };
        let sitrep = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: self.sitrep_id,
                parent_sitrep_id: self.parent_sitrep.map(|s| s.metadata.id),
                inv_collection_id: self.inventory.id,
                creator_id,
                comment: self.comment,
                time_created,
                // When creating a new sitrep that is a child of this sitrep,
                // the input inventory collection must either be the same
                // inventory as this sitrep, or have started after this sitrep's
                // inventory collection ended.
                next_inv_min_time_started: self.inventory.time_done,
                alert_generation,
                support_bundle_generation,
                problem_generation,
            },
            cases,
            ereports_by_id,
            problems,
        };

        (sitrep, report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis_input::Input;
    use nexus_inventory::CollectionBuilder;
    use nexus_types::alert::AlertClass;
    use nexus_types::alert::test_alerts;
    use nexus_types::fm;
    use nexus_types::fm::SitrepVersion;
    use nexus_types::fm::case::AlertRequest;
    use nexus_types::fm::case::SupportBundleRequest;
    use nexus_types::fm::problem::ProblemCode;
    use nexus_types::fm::problem::ProblemExistence;
    use nexus_types::fm::problem::ProblemState;
    use nexus_types::fm::problem::Resolution;
    use nexus_types::fm::problem::SitrepRevision;
    use nexus_types::inventory;
    use nexus_types::support_bundle::BundleDataSelection;
    use omicron_generation_kinds::ProblemRevNum;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::AlertUuid;
    use omicron_uuid_kinds::OmicronZoneUuid;
    use omicron_uuid_kinds::ProblemUuid;
    use omicron_uuid_kinds::SupportBundleUuid;
    use std::sync::Arc;

    /// Build an empty inventory `Collection`. The id is irrelevant to these
    /// tests, so we let `CollectionBuilder` pick one.
    fn make_collection() -> Arc<inventory::Collection> {
        Arc::new(CollectionBuilder::new("test").build())
    }

    /// Finalize the builder with throwaway values for `creator_id` and
    /// `time_created` (which these tests don't exercise), asserting that
    /// building preserved slippy-cleanliness.
    #[track_caller]
    fn build_sitrep(builder: SitrepBuilder<'_>) -> fm::Sitrep {
        let parent = builder.input().parent_sitrep().cloned();
        let (sitrep, _) =
            builder.build(OmicronZoneUuid::new_v4(), chrono::Utc::now());
        crate::test_util::assert_analysis_preserves_slippy_clean(
            &sitrep,
            parent.as_ref(),
        );
        sitrep
    }

    /// Build a minimal `Input` with no parent sitrep and an empty inventory.
    fn make_input() -> Input {
        let (input, _) = Input::builder(None, make_collection())
            .expect("no parent sitrep, so builder should succeed")
            .with_empty_defaults()
            .build()
            .expect("all inputs provided");
        input
    }

    /// Build a minimal `Input` whose parent sitrep is stamped with the given
    /// generations, simulating a prior builder run that bumped them. The
    /// parent and child share an inventory so the freshness check trivially
    /// passes.
    fn make_input_with_parent_generations(gens: ParentGenerations) -> Input {
        let inv = make_collection();
        let parent_id = SitrepUuid::new_v4();
        let parent = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: parent_id,
                parent_sitrep_id: None,
                inv_collection_id: inv.id,
                next_inv_min_time_started: inv.time_done,
                creator_id: OmicronZoneUuid::new_v4(),
                comment: String::new(),
                time_created: chrono::Utc::now(),
                alert_generation: gens.alert_generation,
                support_bundle_generation: gens.support_bundle_generation,
                problem_generation: gens.problem_generation,
            },
            cases: IdOrdMap::new(),
            ereports_by_id: IdOrdMap::new(),
            problems: Default::default(),
        };
        let parent_version = SitrepVersion {
            id: parent_id,
            version: 1,
            time_made_current: chrono::Utc::now(),
        };
        let (input, _) =
            Input::builder(Some(Arc::new((parent_version, parent))), inv)
                .expect("parent and child share an inventory")
                .with_empty_defaults()
                .build()
                .expect("all inputs provided");
        input
    }

    /// A diagnosis engine can request an alert from a case, request a problem,
    /// link the alert to the problem and the problem to the case, and all of it
    /// ends up in the built sitrep. Creating the problem bumps
    /// `problem_generation`. A child sitrep in which nothing is modified
    /// carries the problem forward unchanged, without bumping the generation.
    #[test]
    fn test_new_active_problem() {
        let logctx = dev::test_setup_log("test_new_active_problem");
        const DE: fm::DiagnosisEngineKind = fm::DiagnosisEngineKind::PowerShelf;
        let inv = make_collection();
        let (inputs, _) = Input::builder(None, inv.clone())
            .expect("no parent sitrep, so builder should succeed")
            .with_empty_defaults()
            .build()
            .expect("all inputs provided");
        let mut builder = SitrepBuilder::new(&logctx.log, &inputs);
        let (case_id, problem_id, alert_id) = {
            let mut case = builder.cases.open_case(DE, "test case");
            let alert_id = case
                .request_alert(&test_alerts::Foo(serde_json::json!({})), "")
                .unwrap();
            let mut problem = builder.active_problems.request_active_problem(
                DE,
                ActiveProblemRequest {
                    code: fm::problem::ProblemCode::UnhealthyZpool,
                    summary: "summary".to_string(),
                    description: "description".to_string(),
                    action_required: "action".to_string(),
                },
                "test problem",
            );
            problem.attach_alert(alert_id, "an alert for this problem");
            let problem_id = problem.id();
            case.link_active_problem(problem_id, "this case found the problem");
            (case.id, problem_id, alert_id)
        };
        let sitrep = build_sitrep(builder);

        assert_eq!(
            sitrep.metadata.problem_generation,
            SitrepProblemGeneration::new().next()
        );
        let problem =
            sitrep.problems.by_id().get(&problem_id).expect("problem built");
        assert!(problem.alerts.contains_key(&alert_id));
        let case = sitrep.cases.get(&case_id).expect("case built");
        assert!(case.alerts_requested.contains_key(&alert_id));
        assert!(case.problems.contains_key(&problem_id));

        let parent_version = SitrepVersion {
            id: sitrep.metadata.id,
            version: 1,
            time_made_current: chrono::Utc::now(),
        };
        let (child_inputs, _) = Input::builder(
            Some(Arc::new((parent_version, sitrep.clone()))),
            inv,
        )
        .expect("parent and child share an inventory")
        .with_empty_defaults()
        .build()
        .expect("all inputs provided");
        let child =
            build_sitrep(SitrepBuilder::new(&logctx.log, &child_inputs));
        assert_eq!(
            child.problems.by_id().get(&problem_id),
            sitrep.problems.by_id().get(&problem_id),
            "the problem is carried forward unchanged"
        );
        assert_eq!(
            child.metadata.problem_generation,
            sitrep.metadata.problem_generation
        );
        let child_case = child.cases.get(&case_id).expect("case carried");
        assert!(child_case.problems.contains_key(&problem_id));
        logctx.cleanup_successful();
    }

    #[test]
    fn first_sitrep_with_no_requests_stamps_initial_generation() {
        let logctx = dev::test_setup_log(
            "first_sitrep_with_no_requests_stamps_initial_generation",
        );
        let inputs = make_input();
        let sitrep = build_sitrep(SitrepBuilder::new(&logctx.log, &inputs));
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::new()
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::new()
        );
        assert_eq!(
            sitrep.metadata.problem_generation,
            SitrepProblemGeneration::new()
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn first_sitrep_with_alert_request_bumps_alert_generation() {
        let logctx = dev::test_setup_log(
            "first_sitrep_with_alert_request_bumps_alert_generation",
        );
        let inputs = make_input();
        let mut builder = SitrepBuilder::new(&logctx.log, &inputs);
        {
            let mut case = builder
                .cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_alert(&test_alerts::Foo(serde_json::json!({})), "")
                .unwrap();
        }
        let sitrep = build_sitrep(builder);
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::new().next()
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::new()
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn first_sitrep_with_support_bundle_request_bumps_bundle_generation() {
        let logctx = dev::test_setup_log(
            "first_sitrep_with_support_bundle_request_bumps_bundle_generation",
        );
        let inputs = make_input();
        let mut builder = SitrepBuilder::new(&logctx.log, &inputs);
        {
            let mut case = builder
                .cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_support_bundle(Default::default(), "");
        }
        let sitrep = build_sitrep(builder);
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::new()
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::new().next()
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn generation_stable_when_no_new_requests_with_parent() {
        let logctx = dev::test_setup_log(
            "generation_stable_when_no_new_requests_with_parent",
        );
        let inputs = make_input_with_parent_generations(ParentGenerations {
            alert_generation: SitrepAlertGeneration::from_u32(1),
            support_bundle_generation: SitrepSupportBundleGeneration::from_u32(
                2,
            ),
            problem_generation: SitrepProblemGeneration::from_u32(3),
        });
        let sitrep = build_sitrep(SitrepBuilder::new(&logctx.log, &inputs));
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::from_u32(1)
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::from_u32(2)
        );
        assert_eq!(
            sitrep.metadata.problem_generation,
            SitrepProblemGeneration::from_u32(3)
        );
        logctx.cleanup_successful();
    }

    /// Verifies that the alert bump is relative to the parent sitrep's
    /// generation (not restarted from a fixed initial value), and that the
    /// support bundle generation is left untouched.
    #[test]
    fn child_sitrep_with_new_alert_bumps_alert_generation_only() {
        let logctx = dev::test_setup_log(
            "child_sitrep_with_new_alert_bumps_alert_generation_only",
        );
        let inputs = make_input_with_parent_generations(ParentGenerations {
            alert_generation: SitrepAlertGeneration::from_u32(5),
            support_bundle_generation: SitrepSupportBundleGeneration::from_u32(
                7,
            ),
            problem_generation: SitrepProblemGeneration::new(),
        });
        let mut builder = SitrepBuilder::new(&logctx.log, &inputs);
        {
            let mut case = builder
                .cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_alert(&test_alerts::Foo(serde_json::json!({})), "")
                .unwrap();
        }
        let sitrep = build_sitrep(builder);
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::from_u32(6)
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::from_u32(7)
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn child_sitrep_with_new_bundle_bumps_bundle_generation_only() {
        let logctx = dev::test_setup_log(
            "child_sitrep_with_new_bundle_bumps_bundle_generation_only",
        );
        let inputs = make_input_with_parent_generations(ParentGenerations {
            alert_generation: SitrepAlertGeneration::from_u32(5),
            support_bundle_generation: SitrepSupportBundleGeneration::from_u32(
                7,
            ),
            problem_generation: SitrepProblemGeneration::new(),
        });
        let mut builder = SitrepBuilder::new(&logctx.log, &inputs);
        {
            let mut case = builder
                .cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_support_bundle(Default::default(), "");
        }
        let sitrep = build_sitrep(builder);
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::from_u32(5)
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::from_u32(8)
        );
        logctx.cleanup_successful();
    }

    /// Verifies that the bump is relative to the parent sitrep's generation,
    /// not restarted from a fixed initial value.
    #[test]
    fn child_sitrep_with_both_new_requests_bumps_both_generations() {
        let logctx = dev::test_setup_log(
            "child_sitrep_with_both_new_requests_bumps_both_generations",
        );
        let inputs = make_input_with_parent_generations(ParentGenerations {
            alert_generation: SitrepAlertGeneration::from_u32(5),
            support_bundle_generation: SitrepSupportBundleGeneration::from_u32(
                7,
            ),
            problem_generation: SitrepProblemGeneration::new(),
        });
        let mut builder = SitrepBuilder::new(&logctx.log, &inputs);
        {
            let mut case = builder
                .cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_alert(&test_alerts::Foo(serde_json::json!({})), "")
                .unwrap();
            case.request_support_bundle(Default::default(), "");
        }
        let sitrep = build_sitrep(builder);
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::from_u32(6)
        );
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::from_u32(8)
        );
        logctx.cleanup_successful();
    }

    /// A closed case with an outstanding alert request becomes "satisfied" via
    /// marker presence, carry-forward drops it, and alert_generation bumps even
    /// though no open-case builder mutations happened.
    #[test]
    fn carry_forward_drop_bumps_alert_generation() {
        let logctx =
            dev::test_setup_log("carry_forward_drop_bumps_alert_generation");
        let inv = make_collection();
        let alert_id = AlertUuid::new_v4();
        let case_id = omicron_uuid_kinds::CaseUuid::new_v4();
        let parent_id = SitrepUuid::new_v4();

        let closed_case = fm::Case {
            id: case_id,
            metadata: fm::case::Metadata {
                created_sitrep_id: parent_id,
                closed_sitrep_id: Some(parent_id),
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: String::new(),
            },
            ereports: IdOrdMap::new(),
            alerts_requested: [AlertRequest {
                id: alert_id,
                class: AlertClass::TestFoo,
                version: 0,
                payload: serde_json::json!({}),
                requested_sitrep_id: parent_id,
                comment: String::new(),
            }]
            .into_iter()
            .collect(),
            support_bundles_requested: IdOrdMap::new(),
            facts: IdOrdMap::new(),
            problems: IdOrdMap::new(),
        };

        let parent = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: parent_id,
                parent_sitrep_id: None,
                inv_collection_id: inv.id,
                next_inv_min_time_started: inv.time_done,
                creator_id: OmicronZoneUuid::new_v4(),
                comment: String::new(),
                time_created: chrono::Utc::now(),
                alert_generation: SitrepAlertGeneration::new(),
                support_bundle_generation: SitrepSupportBundleGeneration::new(),
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: [closed_case].into_iter().collect(),
            ereports_by_id: IdOrdMap::new(),
            problems: Default::default(),
        };
        let parent_version = SitrepVersion {
            id: parent_id,
            version: 1,
            time_made_current: chrono::Utc::now(),
        };
        let mut builder_inputs = crate::analysis_input::Input::builder(
            Some(Arc::new((parent_version, parent))),
            inv,
        )
        .unwrap()
        .with_empty_defaults();
        // Marker exists, so carry-forward will drop the case.
        builder_inputs.add_marked_alert_requests([alert_id]);
        let (input, _) = builder_inputs.build().expect("all inputs provided");

        let sitrep = build_sitrep(SitrepBuilder::new(&logctx.log, &input));
        assert_eq!(
            sitrep.metadata.alert_generation,
            SitrepAlertGeneration::new().next(),
            "dropping a case with alerts from the set of closed cases being \
             carried forwards must bump alert_generation past the parent's"
        );
        logctx.cleanup_successful();
    }

    /// A closed case with an outstanding support-bundle request becomes
    /// "satisfied" via marker presence, carry-forward drops it, and
    /// support_bundle_generation bumps even though no open-case builder
    /// mutations happened.
    #[test]
    fn carry_forward_drop_bumps_support_bundle_generation() {
        let logctx = dev::test_setup_log(
            "carry_forward_drop_bumps_support_bundle_generation",
        );
        let inv = make_collection();
        let bundle_id = SupportBundleUuid::new_v4();
        let case_id = omicron_uuid_kinds::CaseUuid::new_v4();
        let parent_id = SitrepUuid::new_v4();

        let closed_case = fm::Case {
            id: case_id,
            metadata: fm::case::Metadata {
                created_sitrep_id: parent_id,
                closed_sitrep_id: Some(parent_id),
                de: fm::DiagnosisEngineKind::PowerShelf,
                comment: String::new(),
            },
            ereports: IdOrdMap::new(),
            alerts_requested: IdOrdMap::new(),
            support_bundles_requested: [SupportBundleRequest {
                id: bundle_id,
                requested_sitrep_id: parent_id,
                data_selection: BundleDataSelection::default(),
                comment: String::new(),
            }]
            .into_iter()
            .collect(),
            facts: IdOrdMap::new(),
            problems: IdOrdMap::new(),
        };

        let parent = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: parent_id,
                parent_sitrep_id: None,
                inv_collection_id: inv.id,
                next_inv_min_time_started: inv.time_done,
                creator_id: OmicronZoneUuid::new_v4(),
                comment: String::new(),
                time_created: chrono::Utc::now(),
                alert_generation: SitrepAlertGeneration::new(),
                support_bundle_generation: SitrepSupportBundleGeneration::new(),
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: [closed_case].into_iter().collect(),
            ereports_by_id: IdOrdMap::new(),
            problems: Default::default(),
        };
        let parent_version = SitrepVersion {
            id: parent_id,
            version: 1,
            time_made_current: chrono::Utc::now(),
        };
        let mut builder_inputs = crate::analysis_input::Input::builder(
            Some(Arc::new((parent_version, parent))),
            inv,
        )
        .unwrap()
        .with_empty_defaults();
        // Marker exists, so carry-forward will drop the case.
        builder_inputs.add_marked_support_bundle_requests([bundle_id]);
        let (input, _) = builder_inputs.build().expect("all inputs provided");

        let sitrep = build_sitrep(SitrepBuilder::new(&logctx.log, &input));
        assert_eq!(
            sitrep.metadata.support_bundle_generation,
            SitrepSupportBundleGeneration::new().next(),
            "dropping a case with support bundle requests from the set of \
             closed cases being carried forwards must bump \
             support_bundle_generation past the parent's"
        );
        logctx.cleanup_successful();
    }

    /// Builds an `Input` whose parent sitrep contains a single problem with
    /// ID `problem_id`, which is resolved by its only revision, and records
    /// `existence` as the existence of that problem's database records.
    fn input_with_resolved_problem(
        problem_id: ProblemUuid,
        existence: ProblemExistence,
    ) -> Input {
        let inv = make_collection();
        let parent_id = SitrepUuid::new_v4();
        let revision = SitrepRevision {
            number: ProblemRevNum::from_u32(1),
            requested_sitrep_id: parent_id,
            state: ProblemState::Resolved(Resolution {
                time_resolved: chrono::Utc::now(),
                message: "the problem went away".to_string(),
            }),
            code: ProblemCode::UnhealthyZpool,
            summary: String::new(),
            description: String::new(),
            action_required: String::new(),
        };
        let problem = fm::SitrepProblem {
            id: problem_id,
            requested_sitrep_id: parent_id,
            comment: String::new(),
            revisions: [revision].into_iter().collect(),
            alerts: IdOrdMap::new(),
            support_bundles: IdOrdMap::new(),
            causes: IdOrdMap::new(),
        };
        let parent = fm::Sitrep {
            metadata: fm::SitrepMetadata {
                id: parent_id,
                parent_sitrep_id: None,
                inv_collection_id: inv.id,
                next_inv_min_time_started: inv.time_done,
                creator_id: OmicronZoneUuid::new_v4(),
                comment: String::new(),
                time_created: chrono::Utc::now(),
                alert_generation: SitrepAlertGeneration::new(),
                support_bundle_generation: SitrepSupportBundleGeneration::new(),
                problem_generation: SitrepProblemGeneration::new(),
            },
            cases: IdOrdMap::new(),
            ereports_by_id: IdOrdMap::new(),
            problems: fm::AllProblems::try_from_iter([problem])
                .expect("the test problem is valid"),
        };
        let parent_version = SitrepVersion {
            id: parent_id,
            version: 1,
            time_made_current: chrono::Utc::now(),
        };
        let mut builder_inputs = crate::analysis_input::Input::builder(
            Some(Arc::new((parent_version, parent))),
            inv,
        )
        .unwrap()
        .with_empty_defaults();
        builder_inputs
            .add_resolved_problem_existence([(problem_id, existence)]);
        let (input, _) = builder_inputs.build().expect("all inputs provided");
        input
    }

    /// Dropping a resolved problem that rendezvous has finished with removes
    /// it from the child sitrep, and bumps `problem_generation`.
    #[test]
    fn dropping_resolved_problem_bumps_problem_generation() {
        let logctx = dev::test_setup_log(
            "dropping_resolved_problem_bumps_problem_generation",
        );
        let problem_id = ProblemUuid::new_v4();
        let input = input_with_resolved_problem(
            problem_id,
            ProblemExistence::Exists {
                current_revision: ProblemRevNum::from_u32(1),
            },
        );

        let sitrep = build_sitrep(SitrepBuilder::new(&logctx.log, &input));
        assert!(
            !sitrep.problems.contains(&problem_id),
            "a resolved problem that rendezvous has finished with should be \
             dropped"
        );
        assert_eq!(
            sitrep.metadata.problem_generation,
            SitrepProblemGeneration::new().next(),
            "dropping a resolved problem must bump problem_generation past \
             the parent's"
        );
        logctx.cleanup_successful();
    }

    /// A resolved problem that rendezvous hasn't finished with is copied into
    /// the child sitrep, and `problem_generation` is unchanged.
    #[test]
    fn copying_resolved_problem_forward_keeps_problem_generation() {
        let logctx = dev::test_setup_log(
            "copying_resolved_problem_forward_keeps_problem_generation",
        );
        let problem_id = ProblemUuid::new_v4();
        let input = input_with_resolved_problem(
            problem_id,
            ProblemExistence::Exists { current_revision: ProblemRevNum::ZERO },
        );

        let sitrep = build_sitrep(SitrepBuilder::new(&logctx.log, &input));
        assert!(
            sitrep.problems.contains(&problem_id),
            "a resolved problem whose resolving revision isn't current yet \
             should be copied forward"
        );
        assert_eq!(
            sitrep.metadata.problem_generation,
            SitrepProblemGeneration::new(),
        );
        logctx.cleanup_successful();
    }

    /// A case may not be linked to a problem which was resolved in the parent
    /// sitrep, even if that problem is still being copied forward. The link is
    /// removed when the sitrep is built.
    #[test]
    fn case_link_to_resolved_problem_is_removed() {
        let logctx =
            dev::test_setup_log("case_link_to_resolved_problem_is_removed");
        let problem_id = ProblemUuid::new_v4();
        // The problem hasn't been created yet, so it is copied forward.
        let input = input_with_resolved_problem(
            problem_id,
            ProblemExistence::NotCreated,
        );

        let mut builder = SitrepBuilder::new(&logctx.log, &input);
        let case_id = {
            let mut case = builder
                .cases
                .open_case(fm::DiagnosisEngineKind::PhysicalDisk, "test case");
            case.link_active_problem(problem_id, "link a resolved problem");
            case.id
        };
        let (sitrep, _) =
            builder.build(OmicronZoneUuid::new_v4(), chrono::Utc::now());

        assert!(
            sitrep.problems.contains(&problem_id),
            "the resolved problem should still be copied forward"
        );
        let case = sitrep.cases.get(&case_id).expect("case built");
        assert!(
            !case.problems.contains_key(&problem_id),
            "a link to a problem resolved in the parent sitrep should be \
             removed"
        );
        logctx.cleanup_successful();
    }
}
