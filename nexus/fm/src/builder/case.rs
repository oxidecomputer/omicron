// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::ProblemSetBuilder;
use super::rng;
use anyhow::Context;
use fm::analysis_reports;
use iddqd::id_ord_map::{self, IdOrdMap};
use nexus_types::alert::AlertPayload;
use nexus_types::fm;
use nexus_types::support_bundle::BundleDataSelection;
use omicron_uuid_kinds::AlertUuid;
use omicron_uuid_kinds::CaseUuid;
use omicron_uuid_kinds::FactUuid;
use omicron_uuid_kinds::ProblemUuid;
use omicron_uuid_kinds::SitrepUuid;
use omicron_uuid_kinds::SupportBundleUuid;
use std::sync::Arc;

#[derive(Debug)]
pub struct CaseBuilder {
    log: slog::Logger,
    case: fm::Case,
    sitrep_id: SitrepUuid,
    rng: rng::CaseBuilderRng,
    report_log: analysis_reports::DebugLog,
    /// Set to `true` if this case requested at least one new alert during the
    /// current analysis run. This means the new sitrep's alert request set will
    /// differ from its parent's, so its alert generation must be bumped. Set by
    /// [`Self::request_alert`], read by [`super::SitrepBuilder::build`] via
    /// [`AllCases::alert_set_changed`].
    pub(super) new_alerts_requested: bool,
    /// Set to `true` if this case requested at least one new support bundle
    /// during the current analysis run. This means the new sitrep's support
    /// bundle request set will differ from its parent's, so its support
    /// bundle generation must be bumped. Set by
    /// [`Self::request_support_bundle`], read by
    /// [`super::SitrepBuilder::build`] via
    /// [`AllCases::support_bundle_set_changed`].
    pub(super) new_support_bundles_requested: bool,
}

#[derive(Debug)]
pub struct AllCases {
    log: slog::Logger,
    sitrep_id: SitrepUuid,
    pub(super) cases: IdOrdMap<CaseBuilder>,
    rng: rng::SitrepBuilderRng,
}

impl AllCases {
    pub(super) fn new(
        log: slog::Logger,
        sitrep_id: SitrepUuid,
        inputs: &crate::analysis_input::Input,
        mut rng: rng::SitrepBuilderRng,
    ) -> Self {
        let cases = inputs
            .open_cases()
            .iter()
            .map(|case| {
                let rng = rng::CaseBuilderRng::new(case.id, &mut rng);
                CaseBuilder::new(&log, sitrep_id, case.clone(), rng)
            })
            .collect();

        Self { log, sitrep_id, cases, rng }
    }

    pub fn open_case(
        &mut self,
        de: fm::DiagnosisEngineKind,
        comment: impl ToString,
    ) -> iddqd::id_ord_map::RefMut<'_, CaseBuilder> {
        let (id, case_rng) = loop {
            let (id, case_rng) = self.rng.next_case();
            if !self.cases.contains_key(&id) {
                break (id, case_rng);
            }
        };
        let sitrep_id = self.sitrep_id;
        let case = match self.cases.entry(&id) {
            iddqd::id_ord_map::Entry::Occupied(_) => {
                unreachable!("UUID should be unused")
            }
            iddqd::id_ord_map::Entry::Vacant(entry) => {
                let comment = comment.to_string();
                let case = fm::Case {
                    id,
                    metadata: fm::case::Metadata {
                        created_sitrep_id: self.sitrep_id,
                        closed_sitrep_id: None,
                        de,
                        comment: comment.clone(),
                    },
                    ereports: Default::default(),
                    alerts_requested: Default::default(),
                    support_bundles_requested: Default::default(),
                    facts: Default::default(),
                    problems: Default::default(),
                };
                let mut builder =
                    CaseBuilder::new(&self.log, sitrep_id, case, case_rng);
                builder.log_event("opened case").comment(comment).finish();
                entry.insert(builder)
            }
        };

        case
    }

    pub fn case(&self, id: &CaseUuid) -> Option<&CaseBuilder> {
        self.cases.get(id)
    }

    pub fn case_mut(
        &mut self,
        id: &CaseUuid,
    ) -> Option<id_ord_map::RefMut<'_, CaseBuilder>> {
        self.cases.get_mut(id)
    }

    pub fn len(&self) -> usize {
        self.cases.len()
    }

    pub fn is_empty(&self) -> bool {
        self.cases.is_empty()
    }

    pub(super) fn alert_set_changed(&self) -> bool {
        self.cases.iter().any(|c| c.new_alerts_requested)
    }

    pub(super) fn support_bundle_set_changed(&self) -> bool {
        self.cases.iter().any(|c| c.new_support_bundles_requested)
    }
}

impl CaseBuilder {
    fn new(
        log: &slog::Logger,
        sitrep_id: SitrepUuid,
        case: fm::Case,
        rng: rng::CaseBuilderRng,
    ) -> Self {
        let log = log.new(slog::o!(
            "case_id" => case.id.to_string(),
            "de" => case.metadata.de.to_string(),
            "created_sitrep_id" => case.metadata.created_sitrep_id.to_string(),
        ));
        Self {
            log,
            case,
            sitrep_id,
            rng,
            report_log: Default::default(),
            new_alerts_requested: false,
            new_support_bundles_requested: false,
        }
    }

    pub fn request_alert<A: AlertPayload>(
        &mut self,
        alert: &A,
        comment: impl ToString,
    ) -> anyhow::Result<AlertUuid> {
        let class = A::CLASS;
        let version = A::VERSION;
        let payload_type = std::any::type_name::<A>();

        let id = loop {
            let id = self.rng.next_alert();
            if !self.case.alerts_requested.contains_key(&id) {
                break id;
            }
        };
        let req = fm::case::AlertRequest {
            id,
            class,
            version,
            requested_sitrep_id: self.sitrep_id,
            payload: serde_json::to_value(alert).with_context(|| {
                format!(
                    "failed to serialize payload for {class} v{version} alert \
                     (Rust type {payload_type})",
                )
            })?,
            comment: comment.to_string(),
        };
        self.case
            .alerts_requested
            .insert_unique(req)
            .expect("UUID should be unused");

        let comment = comment.to_string();
        self.log_event("requested an alert")
            .kv("alert_id", id)
            .kv("alert_class", &class)
            .kv("alert_version", version)
            .kv("alert_payload_type", payload_type)
            .comment(comment)
            .finish();
        self.new_alerts_requested = true;
        Ok(id)
    }

    pub fn request_support_bundle(
        &mut self,
        data_selection: BundleDataSelection,
        comment: impl ToString,
    ) -> SupportBundleUuid {
        let id = loop {
            let id = self.rng.next_support_bundle();
            if !self.case.support_bundles_requested.contains_key(&id) {
                break id;
            }
        };
        let req = fm::case::SupportBundleRequest {
            id,
            requested_sitrep_id: self.sitrep_id,
            data_selection,
            comment: comment.to_string(),
        };
        self.case
            .support_bundles_requested
            .insert_unique(req)
            .expect("UUID should be unused");

        self.log_event("requested support bundle")
            .kv("support_bundle_id", id)
            .comment(comment);
        self.new_support_bundles_requested = true;
        id
    }

    /// Associates the problem with ID `problem_id` with this case.
    ///
    /// A problem may be associated with any number of cases, and a case with
    /// any number of problems. If the problem is already associated with this
    /// case, either in the parent sitrep or earlier in the current one, the
    /// existing association is left unchanged and a warning is recorded in
    /// the debug log.
    ///
    /// The problem being linked to the case must be active in the current
    /// sitrep. If it does not, no link is created, and a warning will be logged
    /// when this sitrep is built. This is necessary in order to ensure that
    /// diagnosis engines can rely on the non-existence of a linked problem in a
    /// future sitrep as an indication that the problem has been resolved.
    pub fn link_active_problem(
        &mut self,
        problem_id: ProblemUuid,
        comment: impl ToString,
    ) {
        let comment = comment.to_string();
        if let Some(existing) = self.case.problems.get(&problem_id) {
            let linked_sitrep_id = existing.linked_sitrep_id;
            self.log_warning(
                "attempted to link an active problem to a case twice",
            )
            .kv("problem_id", problem_id)
            .kv("existing_link_sitrep_id", linked_sitrep_id)
            .comment(comment)
            .finish();
            return;
        }
        self.case
            .problems
            .insert_unique(fm::case::CaseProblem {
                problem_id,
                linked_sitrep_id: self.sitrep_id,
                comment: comment.clone(),
            })
            .expect("we just checked that the problem is not already linked");
        self.log_event("linked active problem to case")
            .kv("problem_id", problem_id)
            .comment(comment)
            .finish();
    }

    pub fn close(&mut self, comment: impl ToString) {
        self.case.metadata.closed_sitrep_id = Some(self.sitrep_id);

        let comment = comment.to_string();
        self.log_event("case closed").comment(comment);
    }

    /// Replace this case's free-form comment string.
    pub fn set_comment(&mut self, comment: impl ToString) {
        self.case.metadata.comment = comment.to_string();
    }

    /// Emit a new fact under this case.
    ///
    /// Returns the newly generated fact UUID.
    pub fn add_fact(
        &mut self,
        payload: impl Into<fm::FactPayload>,
        comment: impl ToString,
    ) -> FactUuid {
        let id = loop {
            let id = self.rng.next_fact();
            if !self.case.facts.contains_key(&id) {
                break id;
            }
        };
        let payload = payload.into();
        let comment = comment.to_string();
        self.log_event("added fact")
            .kv("fact_id", id)
            .kv("payload", &payload)
            .comment(comment.clone())
            .finish();
        let fact = fm::case::Fact {
            metadata: fm::FactMetadata {
                id,
                created_sitrep_id: self.sitrep_id,
                comment,
            },
            payload,
        };
        self.case.facts.insert_unique(fact).expect("UUID should be unused");
        id
    }

    /// Remove a fact from this case. The fact will not be carried forward
    /// into the next sitrep. `comment` records why it was removed.
    pub fn remove_fact(&mut self, id: FactUuid, comment: impl ToString) {
        let comment = comment.to_string();
        let log = if let Some(fact) = self.case.facts.remove(&id) {
            self.log_event("removed a fact").kv("payload", &fact.payload)
        } else {
            self.log_warning("tried to remove a fact that does not exist")
        };
        log.kv("fact_id", id).comment(comment).finish();
    }

    pub fn add_ereport(
        &mut self,
        report: &Arc<fm::Ereport>,
        comment: impl ToString,
    ) {
        let comment = comment.to_string();
        let assignment_id = self.rng.next_case_ereport();
        let log =
            match self.case.ereports.insert_unique(fm::case::CaseEreport {
                id: assignment_id,
                ereport: report.clone(),
                assigned_sitrep_id: self.sitrep_id,
                comment: comment.clone(),
            }) {
                Ok(_) => self.log_event(format_args!(
                    "assigned ereport {} to case",
                    report.id
                )),
                Err(_) => self.log_warning(
                    "attempted to assign an ereport to a case twice",
                ),
            };

        log.comment(comment)
            .kv("ereport_id", &format_args!("{}", report.id))
            .kv("ereport_class", &report.class.as_deref().unwrap_or("<none>"))
            .kv("assignment_id", assignment_id)
            .finish();
    }

    /// Returns an iterator over all ereports that were assigned to this case in
    /// the current sitrep.
    pub fn new_ereports(
        &self,
    ) -> impl Iterator<Item = &'_ Arc<fm::Ereport>> + '_ {
        self.ereports.iter().filter_map(|ereport| {
            if ereport.assigned_sitrep_id == self.sitrep_id {
                Some(&ereport.ereport)
            } else {
                None
            }
        })
    }

    /// Mutably borrows the case's `comment` field (i.e. to append to it).
    pub fn comment_mut(&mut self) -> &mut String {
        &mut self.case.metadata.comment
    }

    /// Adds an event to the analysis report debug log for this case in the
    /// current sitrep.
    pub fn log_event(
        &mut self,
        event: impl ToString,
    ) -> fm::analysis_reports::LogEntryBuilder<'_> {
        self.report_log.entry(&self.log, event)
    }

    /// Adds a warning-level event to the analysis report debug log for this
    /// case in the current sitrep.
    pub fn log_warning(
        &mut self,
        event: impl ToString,
    ) -> fm::analysis_reports::LogEntryBuilder<'_> {
        self.report_log.warning(&self.log, event)
    }

    /// Ensures that any problem links being added to the case in this sitrep
    /// reference problems that are active in this sitrep. Any links to
    /// problems that do not exist are removed and a warning is logged.
    ///
    /// This should be called only when building the sitrep, so that no new
    /// problems will be added to the problem set builder after this check is
    /// performed.
    pub(in crate::builder) fn ensure_new_problem_links_exist(
        &mut self,
        problems: &ProblemSetBuilder,
    ) {
        let report_log = &mut self.report_log;
        self.case.problems.retain(|link| {
            // If the problem was linked in a previous sitrep, it's okay for the
            // problem to no longer exist. This would just indicate that it was
            // resolved several sitreps ago and is no longer being copied
            // forward.
            if link.linked_sitrep_id != self.sitrep_id {
                return true;
            }

            // Otherwise, if the link was added in this sitrep, the problem must
            // be active in this sitrep! If it isn't, remove the link and log a
            // warning.
            if !problems.contains_problem(&link.problem_id) {
                report_log
                    .warning(
                        &self.log,
                        "a problem link added in this sitrep references \
                        a problem that is not active in this sitrep, removing \
                        it!",
                    )
                    .kv("problem_id", &link.problem_id);
                false
            } else {
                true
            }
        })
    }

    pub(crate) fn build(self) -> (fm::Case, fm::analysis_reports::CaseReport) {
        let Self { case, report_log, .. } = self;
        let report = fm::analysis_reports::CaseReport {
            id: case.id,
            metadata: case.metadata.clone(),
            log: report_log,
        };
        (case, report)
    }
}

impl core::ops::Deref for CaseBuilder {
    type Target = fm::Case;
    fn deref(&self) -> &Self::Target {
        &self.case
    }
}

impl iddqd::IdOrdItem for CaseBuilder {
    type Key<'a> = &'a CaseUuid;
    fn key(&self) -> Self::Key<'_> {
        &self.case.id
    }

    iddqd::id_upcast!();
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::alert::test_alerts;
    use nexus_types::support_bundle::BundleDataSelection;
    use omicron_test_utils::dev;

    fn make_all_cases(log: &slog::Logger) -> AllCases {
        AllCases {
            log: log.clone(),
            sitrep_id: SitrepUuid::new_v4(),
            cases: IdOrdMap::new(),
            rng: rng::SitrepBuilderRng::from_seed("make_all_cases"),
        }
    }

    #[test]
    fn dirty_bits_default_false() {
        let logctx = dev::test_setup_log("dirty_bits_default_false");
        let mut all_cases = make_all_cases(&logctx.log);
        let case = all_cases
            .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
        assert!(!case.new_alerts_requested);
        assert!(!case.new_support_bundles_requested);
        logctx.cleanup_successful();
    }

    #[test]
    fn request_alert_flips_alert_state() {
        let logctx = dev::test_setup_log("request_alert_flips_alert_state");
        let mut all_cases = make_all_cases(&logctx.log);
        assert!(!all_cases.alert_set_changed());

        {
            let mut case = all_cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_alert(&test_alerts::Foo(serde_json::json!({})), "")
                .unwrap();
            assert!(case.new_alerts_requested);
            assert!(!case.new_support_bundles_requested);
        }

        assert!(all_cases.alert_set_changed());
        assert!(!all_cases.support_bundle_set_changed());
        logctx.cleanup_successful();
    }

    #[test]
    fn request_support_bundle_flips_bundle_state() {
        let logctx =
            dev::test_setup_log("request_support_bundle_flips_bundle_state");
        let mut all_cases = make_all_cases(&logctx.log);
        assert!(!all_cases.support_bundle_set_changed());

        {
            let mut case = all_cases
                .open_case(fm::DiagnosisEngineKind::PowerShelf, "test case");
            case.request_support_bundle(BundleDataSelection::default(), "");
            assert!(case.new_support_bundles_requested);
            assert!(!case.new_alerts_requested);
        }

        assert!(all_cases.support_bundle_set_changed());
        assert!(!all_cases.alert_set_changed());
        logctx.cleanup_successful();
    }
}
