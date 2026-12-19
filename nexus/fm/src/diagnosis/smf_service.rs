// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! SMF service diagnosis engine.
//!
//! Opens one case per SMF service instance (sled, zone, FMRI) that inventory
//! reports in the `maintenance` state. Other non-online states (`offline`,
//! `degraded`, unrecognized) are deliberately ignored, as are services in
//! Propolis zones.

use crate::SitrepBuilder;
use crate::builder::{ActiveProblemRequest, ProblemSetBuilder};
use iddqd::{BiHashItem, BiHashMap, bi_upcast};
use nexus_types::fm;
use nexus_types::fm::DiagnosisEngineKind;
use nexus_types::fm::problem::{ProblemCode, Resolution};
use nexus_types::fm::{SmfServiceFact, SmfServiceFactPayload};
use nexus_types::inventory;
use nexus_types::inventory::is_propolis_zone;
use omicron_uuid_kinds::{CaseUuid, ProblemUuid, SledUuid};
use sled_agent_types::inventory::SvcEnabledNotOnlineState;
use sled_agent_types::inventory::SvcsEnabledNotOnlineResult;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

/// Identifies one SMF service instance. Each case concerns exactly one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ServiceKey {
    sled_id: SledUuid,
    zone_name: String,
    fmri: String,
}

impl ServiceKey {
    fn from_payload(p: &SmfServiceFactPayload) -> Self {
        Self {
            sled_id: p.sled_id,
            zone_name: p.zone_name.clone(),
            fmri: p.fmri.clone(),
        }
    }
}

impl fmt::Display for ServiceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { sled_id, zone_name, fmri } = self;
        write!(f, "{fmri} in zone {zone_name} on sled {sled_id}")
    }
}

/// A parent-forwarded SMF service case, parsed into the form this engine
/// acts on.
struct ParsedCase {
    case_id: CaseUuid,
    service: ServiceKey,
}

/// Keying on the service makes "at most one case per service" an invariant
/// of the map: inserting a second case for a service already present fails.
impl BiHashItem for ParsedCase {
    type K1<'a> = CaseUuid;
    type K2<'a> = &'a ServiceKey;
    fn key1(&self) -> Self::K1<'_> {
        self.case_id
    }
    fn key2(&self) -> Self::K2<'_> {
        &self.service
    }
    bi_upcast!();
}

/// Why a parent-forwarded SMF service case could not be interpreted.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
enum UninterpretableCase {
    #[error(transparent)]
    ForeignFact(#[from] fm::case::ForeignFact),
    #[error("facts reference different services ({expected} and {found})")]
    DisagreeingServices { expected: ServiceKey, found: ServiceKey },
    #[error("case has no facts, so the service it concerns is unknown")]
    NoFacts,
}

fn parse_case(case: &fm::Case) -> Result<ParsedCase, UninterpretableCase> {
    let mut service: Option<ServiceKey> = None;
    for fact in case.facts.iter() {
        let SmfServiceFact::InMaintenance(payload) = fact.as_smf_service()?;
        let found = ServiceKey::from_payload(payload);
        match &service {
            None => service = Some(found),
            Some(expected) if *expected != found => {
                return Err(UninterpretableCase::DisagreeingServices {
                    expected: expected.clone(),
                    found,
                });
            }
            Some(_) => {}
        }
    }
    let service = service.ok_or(UninterpretableCase::NoFacts)?;
    Ok(ParsedCase { case_id: case.id, service })
}

/// What the current inventory says about one sled's SMF services.
enum SledObservation<'a> {
    /// The sled reported its services. `in_maintenance` holds the non-Propolis
    /// services in maintenance, keyed by `(zone_name, fmri)`.
    Observed {
        in_maintenance: BTreeSet<(&'a str, &'a str)>,
        /// Number of `svcs` output lines that could not be parsed.
        parse_errors: usize,
        time_of_status: chrono::DateTime<chrono::Utc>,
    },
    /// The sled is in inventory, but its service states are unknown.
    Unknown,
}

pub(super) fn analyze(builder: &mut SitrepBuilder<'_>) -> anyhow::Result<()> {
    let input = builder.input();
    let inv = input.inventory();
    let in_service_sleds = input.in_service_sleds();

    let observations: BTreeMap<SledUuid, SledObservation<'_>> = inv
        .sled_agents
        .iter()
        .map(|sa| {
            let obs = match &sa.smf_services_enabled_not_online {
                SvcsEnabledNotOnlineResult::SvcsEnabledNotOnline(svcs) => {
                    SledObservation::Observed {
                        in_maintenance: svcs
                            .services
                            .iter()
                            .filter(|svc| {
                                svc.state
                                    == SvcEnabledNotOnlineState::Maintenance
                                    && !is_propolis_zone(&svc.zone)
                            })
                            .map(|svc| (svc.zone.as_str(), svc.fmri.as_str()))
                            .collect(),
                        parse_errors: svcs.errors.len(),
                        time_of_status: svcs.time_of_status,
                    }
                }
                SvcsEnabledNotOnlineResult::SvcsCmdError(_)
                | SvcsEnabledNotOnlineResult::DataUnavailable => {
                    SledObservation::Unknown
                }
            };
            (sa.sled_id, obs)
        })
        .collect();

    for (sled_id, obs) in &observations {
        if let SledObservation::Observed { parse_errors: n @ 1.., .. } = obs {
            builder
                .log_warning("sled reported unparseable SMF service status")
                .kv("sled_id", sled_id)
                .kv("parse_errors", n)
                .finish();
        }
    }

    // Index the SMF service cases from the parent sitrep, closing any we
    // cannot interpret and any duplicates.
    let mut cases = BiHashMap::<ParsedCase>::new();
    for case in input
        .open_cases()
        .iter()
        .filter(|c| c.metadata.de == DiagnosisEngineKind::SmfService)
    {
        let parsed = match parse_case(case) {
            Ok(parsed) => parsed,
            Err(reason) => {
                builder
                    .log_warning("closing uninterpretable SMF service case")
                    .kv("case_id", case.id)
                    .kv("reason", reason.to_string())
                    .finish();
                close_case(
                    builder,
                    case.id,
                    format!("cannot interpret case: {reason}"),
                    Resolution {
                        time_resolved: input.reference_time(),
                        message: "The system can no longer interpret this \
                            active problem's internal state. It may be \
                            corrupted or may have been diagnosed in error. If \
                            the impacted service is still unavailable, a new \
                            active problem will be created."
                            .to_string(),
                    },
                );
                continue;
            }
        };
        if let Err(dup) = cases.insert_unique(parsed) {
            let kept = dup.duplicates()[0];
            let reason = format!(
                "duplicate of case {} for {}",
                kept.case_id, kept.service,
            );
            close_case(
                builder,
                case.id,
                reason,
                Resolution {
                    time_resolved: inv.time_done,
                    message: "The system has determined this problem to be a \
                        duplicate of another active problem."
                        .to_string(),
                },
            );
        }
    }

    // Close cases whose service has left maintenance or whose sled has left
    // service. A sled missing from inventory, or whose service states are
    // unknown, is not evidence of recovery.
    for parsed in cases.iter() {
        let service = &parsed.service;
        if !in_service_sleds.contains(&service.sled_id) {
            let reason =
                format!("sled {} no longer in service", service.sled_id);
            close_case(
                builder,
                parsed.case_id,
                reason,
                Resolution {
                    // Record the time of the most recent inventory, since this
                    // is the closest to when we first determined that the sled
                    // is out of service.
                    // TODO(eliza): it would be nice if there was a way of
                    // tracking when a sled was expunged.
                    time_resolved: inv.time_done,
                    message: "The impacted sled is no longer in service.\n\
                        Services previously running on this sled will be \
                        restarted elsewhere."
                        .to_string(),
                },
            );
            continue;
        }
        match observations.get(&service.sled_id) {
            // Unparseable lines could hide this service, so absence from
            // a partial listing is not evidence of recovery.
            Some(SledObservation::Observed {
                in_maintenance,
                parse_errors: 0,
                time_of_status,
            }) if !in_maintenance.contains(&(
                service.zone_name.as_str(),
                service.fmri.as_str(),
            )) =>
            {
                let reason =
                    format!("{service} no longer reported in maintenance");
                close_case(
                    builder,
                    parsed.case_id,
                    reason,
                    Resolution {
                        time_resolved: *time_of_status,
                        message: "The service is no longer in maintenance."
                            .to_string(),
                    },
                );
            }
            // The service is still in maintenance, or we can't tell whether
            // it has recovered, so the case stays open and should have an
            // active problem. Cases opened by older versions of this engine
            // have no linked problem, so request one if it's missing.
            _ => {
                let mut case = builder
                    .cases
                    .case_mut(&parsed.case_id)
                    .expect("case_id came from builder's open cases");
                let has_active_problem = case.problems.iter().any(|link| {
                    builder
                        .active_problems
                        .contains_active_problem(&link.problem_id)
                });
                if !has_active_problem {
                    let comment = format!(
                        "open case for {service} had no active problem"
                    );
                    let problem_id = request_problem(
                        &mut builder.active_problems,
                        inv,
                        service,
                        &comment,
                    );
                    case.link_active_problem(problem_id, comment);
                }
            }
        }
    }

    // Open a case for each service in maintenance on an in-service sled that
    // doesn't already have one. Parsed maintenance lines are trustworthy even
    // when other lines failed to parse, so this ignores `parse_errors`.
    for (sled_id, obs) in &observations {
        if !in_service_sleds.contains(sled_id) {
            continue;
        }
        let SledObservation::Observed {
            in_maintenance, time_of_status, ..
        } = obs
        else {
            continue;
        };
        for (zone_name, fmri) in in_maintenance {
            let service = ServiceKey {
                sled_id: *sled_id,
                zone_name: zone_name.to_string(),
                fmri: fmri.to_string(),
            };
            if cases.contains_key2(&&service) {
                continue;
            }
            let mut case = builder.cases.open_case(
                DiagnosisEngineKind::SmfService,
                format!("opened because {service} is in maintenance"),
            );
            case.add_fact(
                SmfServiceFact::InMaintenance(SmfServiceFactPayload {
                    sled_id: *sled_id,
                    zone_name: zone_name.to_string(),
                    fmri: fmri.to_string(),
                    observed_in_inv: inv.id,
                    time_observed: *time_of_status,
                }),
                format!("{service} in maintenance"),
            );
            let comment = format!("{service} is in maintenance");
            let problem_id = request_problem(
                &mut builder.active_problems,
                inv,
                &service,
                &comment,
            );
            case.link_active_problem(problem_id, comment);
        }
    }

    Ok(())
}

/// Requests a new active problem for `service` being in maintenance, and return
/// returns the problem's ID.
fn request_problem(
    problems: &mut ProblemSetBuilder<'_>,
    inv: &inventory::Collection,
    service: &ServiceKey,
    comment: impl ToString,
) -> ProblemUuid {
    let ServiceKey { sled_id, zone_name, fmri } = service;
    let baseboard =
        inv.sled_agents.get(sled_id).and_then(|sa| sa.baseboard_id.as_ref());
    let sled = match baseboard {
        Some(baseboard) => {
            format!("{sled_id} (serial number {})", baseboard.serial_number)
        }
        None => sled_id.to_string(),
    };
    let request = ActiveProblemRequest {
        code: ProblemCode::SmfSvcsInMaintenance,
        summary: format!("Service {fmri} on sled {sled_id} is in maintenance"),
        description: format!(
            "The control plane service {fmri} in zone {zone_name} on sled \
             {sled} has failed and will not be automatically restarted.\n\
             Depending on the service, running instances, distributed disks, \
             networking, or control plane functionality may be degraded or \
             unavailable. If the service is redundant, there may be no \
             user- or operator-visible impact."
        ),
        action_required: "Contact Oxide support.".to_string(),
    };
    problems
        .request_active_problem(
            DiagnosisEngineKind::SmfService,
            request,
            comment,
        )
        .id()
}

/// Closes the open case with ID `case_id`, and resolves any active problems
/// linked to it with `resolution`.
fn close_case(
    builder: &mut SitrepBuilder<'_>,
    case_id: CaseUuid,
    reason: String,
    resolution: Resolution,
) {
    // TODO(eliza): eventually we may want to have a shared API for "close case
    // and resolve all active problems associated with it". We probably *don't*
    // want to do this automatically every time we close a case, though, because
    // a problem may eventually be linked to multiple cases for bookkeeping
    // reasons, and may not be considered "owned" by those cases.
    let mut case = builder
        .cases
        .case_mut(&case_id)
        .expect("case_id came from builder's open cases");
    for link in case.problems.iter() {
        let problem = builder
            .active_problems
            .revise(DiagnosisEngineKind::SmfService, &link.problem_id);
        // `revise` returns `None` if the problem was already resolved in the
        // parent sitrep, or is no longer carried forward at all.
        let Some(mut problem) = problem else {
            continue;
        };
        if !problem.is_resolved() {
            problem
                .set_action_required("None.", &reason)
                .resolve(resolution.clone(), &reason);
        }
    }
    case.close(reason);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis_input::Input;
    use crate::test_util::{
        FmTest, make_parent_sitrep, make_zpool_degraded_fact, run_analyze,
        run_analyze_with_seed,
    };
    use chrono::Utc;
    use iddqd::IdOrdMap;
    use illumos_utils::zone::PROPOLIS_ZONE_PREFIX;
    use nexus_types::fm::Sitrep;
    use nexus_types::fm::problem::{
        ProblemState, SitrepProblem, SitrepRevision,
    };
    use nexus_types::inventory;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::{
        CollectionUuid, FactUuid, PhysicalDiskUuid, PropolisUuid, SitrepUuid,
        ZpoolUuid,
    };
    use sled_agent_types::inventory::{
        SvcEnabledNotOnline, SvcsEnabledNotOnline, SvcsError,
    };
    use std::sync::Arc;

    const ZONE: &str = "oxz_ntp_aaaa";
    const FMRI: &str = "svc:/oxide/ntp:default";

    /// Returns the example system's collection, with every sled reporting
    /// no services in a non-online state, and the IDs of its sleds.
    fn setup(
        test_name: &'static str,
    ) -> (dev::LogContext, inventory::Collection, Vec<SledUuid>) {
        let (fm_test, logctx) = FmTest::new_with_logctx(test_name);
        let (example, _bp) = fm_test.system_builder.build();
        let mut collection = example.collection;
        let sled_ids: Vec<SledUuid> =
            collection.sled_agents.iter().map(|sa| sa.sled_id).collect();
        assert!(sled_ids.len() >= 2, "example system should have 2+ sleds");
        for sled_id in &sled_ids {
            set_services(&mut collection, *sled_id, &[], &[]);
        }
        (logctx, collection, sled_ids)
    }

    fn set_result(
        collection: &mut inventory::Collection,
        sled_id: SledUuid,
        result: SvcsEnabledNotOnlineResult,
    ) {
        collection
            .sled_agents
            .get_mut(sled_id)
            .expect("sled is in collection")
            .smf_services_enabled_not_online = result;
    }

    fn set_services(
        collection: &mut inventory::Collection,
        sled_id: SledUuid,
        services: &[(&str, &str, SvcEnabledNotOnlineState)],
        errors: &[&str],
    ) {
        set_result(
            collection,
            sled_id,
            SvcsEnabledNotOnlineResult::SvcsEnabledNotOnline(
                SvcsEnabledNotOnline {
                    services: services
                        .iter()
                        .map(|(zone, fmri, state)| SvcEnabledNotOnline {
                            fmri: fmri.to_string(),
                            zone: zone.to_string(),
                            state: *state,
                        })
                        .collect(),
                    errors: errors.iter().map(|e| e.to_string()).collect(),
                    time_of_status: Utc::now(),
                },
            ),
        );
    }

    fn set_maintenance(
        collection: &mut inventory::Collection,
        sled_id: SledUuid,
    ) {
        set_services(
            collection,
            sled_id,
            &[(ZONE, FMRI, SvcEnabledNotOnlineState::Maintenance)],
            &[],
        );
    }

    fn build_input(
        collection: inventory::Collection,
        parent: Option<Sitrep>,
        in_service_sleds: impl IntoIterator<Item = SledUuid>,
    ) -> Input {
        let parent = parent.map(|s| {
            Arc::new((
                fm::SitrepVersion {
                    id: s.id(),
                    version: 0,
                    time_made_current: Utc::now(),
                },
                s,
            ))
        });
        let (input, _report) = Input::builder(parent, Arc::new(collection))
            .expect("input builder should accept inventory")
            .in_service_sleds(Arc::new(in_service_sleds.into_iter().collect()))
            .with_empty_defaults()
            .build()
            .expect("all inputs provided");
        input
    }

    fn make_fact(
        parent_sitrep_id: SitrepUuid,
        inv_id: CollectionUuid,
        sled_id: SledUuid,
        fmri: &str,
    ) -> fm::case::Fact {
        fm::case::Fact {
            metadata: fm::FactMetadata {
                id: FactUuid::new_v4(),
                created_sitrep_id: parent_sitrep_id,
                comment: String::new(),
            },
            payload: SmfServiceFact::InMaintenance(SmfServiceFactPayload {
                sled_id,
                zone_name: ZONE.to_string(),
                fmri: fmri.to_string(),
                observed_in_inv: inv_id,
                time_observed: Utc::now(),
            })
            .into(),
        }
    }

    fn make_case(
        parent_sitrep_id: SitrepUuid,
        facts: impl IntoIterator<Item = fm::case::Fact>,
    ) -> fm::Case {
        let mut fact_map = IdOrdMap::new();
        for fact in facts {
            fact_map.insert_unique(fact).unwrap();
        }
        fm::Case {
            id: CaseUuid::new_v4(),
            metadata: fm::case::Metadata {
                created_sitrep_id: parent_sitrep_id,
                closed_sitrep_id: None,
                de: DiagnosisEngineKind::SmfService,
                comment: "an SMF service case".to_string(),
            },
            ereports: Default::default(),
            alerts_requested: Default::default(),
            support_bundles_requested: Default::default(),
            problems: Default::default(),
            facts: fact_map,
        }
    }

    /// Returns a parent sitrep holding one open case for `FMRI` on
    /// `sled_id`, and that case's ID.
    fn parent_with_case(
        collection: &inventory::Collection,
        sled_id: SledUuid,
    ) -> (Sitrep, CaseUuid) {
        let parent_id = SitrepUuid::new_v4();
        let case = make_case(
            parent_id,
            [make_fact(parent_id, collection.id, sled_id, FMRI)],
        );
        let case_id = case.id;
        (make_parent_sitrep(parent_id, collection.id, [case]), case_id)
    }

    fn smf_cases(sitrep: &Sitrep) -> Vec<&fm::Case> {
        sitrep
            .cases
            .iter()
            .filter(|c| c.metadata.de == DiagnosisEngineKind::SmfService)
            .collect()
    }

    fn open_smf_cases(sitrep: &Sitrep) -> Vec<&fm::Case> {
        smf_cases(sitrep).into_iter().filter(|c| c.is_open()).collect()
    }

    fn is_open(sitrep: &Sitrep, case_id: CaseUuid) -> bool {
        sitrep.cases.get(&case_id).expect("case is in sitrep").is_open()
    }

    fn smf_problems(sitrep: &Sitrep) -> Vec<&Arc<SitrepProblem>> {
        sitrep
            .problems
            .by_code()
            .get(&ProblemCode::SmfSvcsInMaintenance)
            .map(|problems| problems.iter().collect())
            .unwrap_or_default()
    }

    /// Returns the problem linked to the case with ID `case_id`, panicking
    /// unless the case is linked to exactly one problem in `sitrep`.
    #[track_caller]
    fn linked_problem(
        sitrep: &Sitrep,
        case_id: CaseUuid,
    ) -> &Arc<SitrepProblem> {
        let case = sitrep.cases.get(&case_id).expect("case is in sitrep");
        let links: Vec<_> = case.problems.iter().collect();
        assert_eq!(links.len(), 1, "case {case_id} should link one problem");
        sitrep
            .problems
            .by_id()
            .get(&links[0].problem_id)
            .expect("linked problem is in sitrep")
    }

    /// Asserts that `problem` was resolved by one new revision on top of
    /// `before`, which records `resolution` and sets the action required to
    /// "None.".
    #[track_caller]
    fn assert_resolution_revision(
        before: &SitrepRevision,
        problem: &SitrepProblem,
        resolution: Resolution,
    ) {
        let after = problem.current_revision();
        assert_eq!(after.number, before.number.next());
        assert_eq!(after.state, ProblemState::Resolved(resolution));
        assert_eq!(after.action_required, "None.");
        assert_eq!(after.summary, before.summary);
        assert_eq!(after.description, before.description);
    }

    /// Runs the engine over `collection` with no parent sitrep, and returns
    /// the resulting sitrep and the ID of its one open SMF service case.
    fn first_sitrep(
        log: &slog::Logger,
        collection: &inventory::Collection,
        sleds: &[SledUuid],
    ) -> (Sitrep, CaseUuid) {
        let input = build_input(collection.clone(), None, sleds.to_vec());
        let (sitrep, _) = run_analyze_with_seed(log, &input, "first");
        let cases = open_smf_cases(&sitrep);
        assert_eq!(cases.len(), 1);
        let case_id = cases[0].id;
        (sitrep, case_id)
    }

    #[test]
    fn opens_case_for_service_in_maintenance() {
        let (logctx, mut collection, sleds) = setup("smf_opens_case");
        set_maintenance(&mut collection, sleds[0]);
        let inv_id = collection.id;
        let input = build_input(collection, None, sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        let cases = open_smf_cases(&sitrep);
        assert_eq!(cases.len(), 1);
        let facts: Vec<_> = cases[0].facts.iter().collect();
        assert_eq!(facts.len(), 1);
        let SmfServiceFact::InMaintenance(payload) =
            facts[0].as_smf_service().unwrap();
        assert_eq!(payload.sled_id, sleds[0]);
        assert_eq!(payload.zone_name, ZONE);
        assert_eq!(payload.fmri, FMRI);
        assert_eq!(payload.observed_in_inv, inv_id);
        logctx.cleanup_successful();
    }

    #[test]
    fn ignores_other_states_and_propolis_zones() {
        let (logctx, mut collection, sleds) = setup("smf_ignores_others");
        let propolis_zone =
            format!("{PROPOLIS_ZONE_PREFIX}{}", PropolisUuid::new_v4());
        set_services(
            &mut collection,
            sleds[0],
            &[
                (ZONE, "svc:/a:default", SvcEnabledNotOnlineState::Offline),
                (ZONE, "svc:/b:default", SvcEnabledNotOnlineState::Degraded),
                (
                    ZONE,
                    "svc:/c:default",
                    SvcEnabledNotOnlineState::Unrecognized,
                ),
                (
                    &propolis_zone,
                    "svc:/d:default",
                    SvcEnabledNotOnlineState::Maintenance,
                ),
            ],
            &[],
        );
        let input = build_input(collection, None, sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(smf_cases(&sitrep).is_empty());
        logctx.cleanup_successful();
    }

    #[test]
    fn does_not_open_case_on_sled_not_in_service() {
        let (logctx, mut collection, sleds) = setup("smf_not_in_service");
        set_maintenance(&mut collection, sleds[0]);
        let input =
            build_input(collection, None, sleds.iter().copied().skip(1));

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(smf_cases(&sitrep).is_empty());
        logctx.cleanup_successful();
    }

    #[test]
    fn keeps_case_while_still_in_maintenance() {
        let (logctx, mut collection, sleds) = setup("smf_keeps_case");
        set_maintenance(&mut collection, sleds[0]);
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        let parent_case = parent.cases.get(&case_id).unwrap().clone();
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        let cases = open_smf_cases(&sitrep);
        assert_eq!(cases.len(), 1);
        assert_eq!(cases[0].id, case_id);
        assert_eq!(cases[0].facts, parent_case.facts);
        logctx.cleanup_successful();
    }

    #[test]
    fn closes_case_when_service_recovers() {
        let (logctx, collection, sleds) = setup("smf_closes_recovered");
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(!is_open(&sitrep, case_id));
        assert!(open_smf_cases(&sitrep).is_empty());
        logctx.cleanup_successful();
    }

    #[test]
    fn closes_case_when_sled_leaves_service() {
        let (logctx, mut collection, sleds) = setup("smf_closes_expunged");
        set_maintenance(&mut collection, sleds[0]);
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        let input = build_input(
            collection,
            Some(parent),
            sleds.iter().copied().skip(1),
        );

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(!is_open(&sitrep, case_id));
        assert!(open_smf_cases(&sitrep).is_empty());
        logctx.cleanup_successful();
    }

    #[test]
    fn closes_case_when_absent_sled_leaves_service() {
        let (logctx, mut collection, sleds) =
            setup("smf_closes_absent_expunged");
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        collection.sled_agents.remove(sleds[0]);
        let input = build_input(
            collection,
            Some(parent),
            sleds.iter().copied().skip(1),
        );

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(!is_open(&sitrep, case_id));
        logctx.cleanup_successful();
    }

    #[test]
    fn keeps_case_when_status_unknown() {
        type MakeUnknown = fn(&mut inventory::Collection, SledUuid);
        let unknown: [(&str, MakeUnknown); 3] = [
            ("smf_unknown_absent", |c, s| {
                c.sled_agents.remove(s);
            }),
            ("smf_unknown_data_unavailable", |c, s| {
                set_result(c, s, SvcsEnabledNotOnlineResult::DataUnavailable)
            }),
            ("smf_unknown_cmd_error", |c, s| {
                set_result(
                    c,
                    s,
                    SvcsEnabledNotOnlineResult::SvcsCmdError(SvcsError {
                        error: "svcs failed".to_string(),
                        time_of_status: Utc::now(),
                    }),
                )
            }),
        ];
        for (test_name, make_unknown) in unknown {
            let (logctx, mut collection, sleds) = setup(test_name);
            let (parent, case_id) = parent_with_case(&collection, sleds[0]);
            make_unknown(&mut collection, sleds[0]);
            let input = build_input(collection, Some(parent), sleds.clone());

            let (sitrep, _) = run_analyze(&logctx.log, &input);
            assert!(is_open(&sitrep, case_id), "{test_name}");
            assert_eq!(open_smf_cases(&sitrep).len(), 1, "{test_name}");
            logctx.cleanup_successful();
        }
    }

    #[test]
    fn partial_listing_opens_but_does_not_close() {
        let (logctx, mut collection, sleds) = setup("smf_partial_listing");
        // The parent has a case for FMRI, which is absent from this partial
        // listing; a different service is newly in maintenance.
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        let new_fmri = "svc:/oxide/other:default";
        set_services(
            &mut collection,
            sleds[0],
            &[(ZONE, new_fmri, SvcEnabledNotOnlineState::Maintenance)],
            &["Unexpected output line: maintenance"],
        );
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, report) = run_analyze(&logctx.log, &input);
        assert!(is_open(&sitrep, case_id));
        let fmris: BTreeSet<_> = open_smf_cases(&sitrep)
            .iter()
            .flat_map(|c| c.facts.iter())
            .map(|f| f.as_smf_service().unwrap().payload().fmri.clone())
            .collect();
        assert_eq!(
            fmris,
            BTreeSet::from([FMRI.to_string(), new_fmri.to_string()])
        );
        let report = format!("{report:?}");
        assert!(
            report.contains("unparseable SMF service status"),
            "expected a warning in the report: {report}"
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn partial_listing_only_blocks_closing_on_its_own_sled() {
        let (logctx, mut collection, sleds) = setup("smf_partial_per_sled");
        let parent_id = SitrepUuid::new_v4();
        let inv_id = collection.id;
        let case_a = make_case(
            parent_id,
            [make_fact(parent_id, inv_id, sleds[0], FMRI)],
        );
        let case_b = make_case(
            parent_id,
            [make_fact(parent_id, inv_id, sleds[1], FMRI)],
        );
        let (id_a, id_b) = (case_a.id, case_b.id);
        let parent = make_parent_sitrep(parent_id, inv_id, [case_a, case_b]);
        set_services(&mut collection, sleds[0], &[], &["bad line"]);
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(is_open(&sitrep, id_a));
        assert!(!is_open(&sitrep, id_b));
        logctx.cleanup_successful();
    }

    #[test]
    fn closes_duplicate_and_uninterpretable_cases() {
        let (logctx, mut collection, sleds) = setup("smf_bad_cases");
        set_maintenance(&mut collection, sleds[0]);
        let parent_id = SitrepUuid::new_v4();
        let inv_id = collection.id;
        let first = make_case(
            parent_id,
            [make_fact(parent_id, inv_id, sleds[0], FMRI)],
        );
        let duplicate = make_case(
            parent_id,
            [make_fact(parent_id, inv_id, sleds[0], FMRI)],
        );
        let empty = make_case(parent_id, []);
        let foreign = make_case(
            parent_id,
            [make_zpool_degraded_fact(
                parent_id,
                inv_id,
                PhysicalDiskUuid::new_v4(),
                ZpoolUuid::new_v4(),
            )],
        );
        let disagreeing = make_case(
            parent_id,
            [
                make_fact(parent_id, inv_id, sleds[0], "svc:/x:default"),
                make_fact(parent_id, inv_id, sleds[1], "svc:/x:default"),
            ],
        );
        let ids =
            [first.id, duplicate.id, empty.id, disagreeing.id, foreign.id];
        let parent = make_parent_sitrep(
            parent_id,
            inv_id,
            [first, duplicate, empty, disagreeing, foreign],
        );
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        let open: Vec<_> =
            open_smf_cases(&sitrep).iter().map(|c| c.id).collect();
        // Open cases are visited in case ID order, so the lower ID survives.
        assert_eq!(open, vec![ids[0].min(ids[1])]);
        assert!(!is_open(&sitrep, ids[2]));
        assert!(!is_open(&sitrep, ids[3]));
        assert!(!is_open(&sitrep, ids[4]));
        // Only the surviving case gets a problem.
        assert_eq!(smf_problems(&sitrep).len(), 1);
        let kept_problem = linked_problem(&sitrep, ids[0].min(ids[1]));
        assert!(!kept_problem.state().is_resolved());
        logctx.cleanup_successful();
    }

    #[test]
    fn requests_problem_for_new_case() {
        let (logctx, mut collection, sleds) = setup("smf_requests_problem");
        set_maintenance(&mut collection, sleds[0]);
        let serial = collection
            .sled_agents
            .get(&sleds[0])
            .expect("sled is in collection")
            .baseboard_id
            .as_ref()
            .expect("example system sleds have baseboards")
            .serial_number
            .clone();

        let (sitrep, case_id) = first_sitrep(&logctx.log, &collection, &sleds);
        assert_eq!(smf_problems(&sitrep).len(), 1);
        let problem = linked_problem(&sitrep, case_id);
        assert!(!problem.state().is_resolved());
        let rev = problem.current_revision();
        assert_eq!(rev.code, ProblemCode::SmfSvcsInMaintenance);
        let sled_id = sleds[0].to_string();
        assert!(
            rev.summary.contains(FMRI) && rev.summary.contains(&sled_id),
            "summary should identify the service and sled ID: {}",
            rev.summary,
        );
        assert!(
            rev.description.contains(ZONE) && rev.description.contains(&serial),
            "description should identify the zone and sled serial: {}",
            rev.description,
        );
        assert_eq!(rev.action_required, "Contact Oxide support.");
        logctx.cleanup_successful();
    }

    #[test]
    fn keeps_problem_while_still_in_maintenance() {
        let (logctx, mut collection, sleds) = setup("smf_keeps_problem");
        set_maintenance(&mut collection, sleds[0]);
        let (first, case_id) = first_sitrep(&logctx.log, &collection, &sleds);
        let problem = linked_problem(&first, case_id).clone();

        let input = build_input(collection, Some(first), sleds.clone());
        let (second, _) = run_analyze_with_seed(&logctx.log, &input, "second");
        assert!(is_open(&second, case_id));
        assert_eq!(
            linked_problem(&second, case_id),
            &problem,
            "the problem is carried forward unchanged"
        );
        assert_eq!(smf_problems(&second).len(), 1);
        logctx.cleanup_successful();
    }

    #[test]
    fn resolves_problem_when_service_recovers() {
        let (logctx, mut collection, sleds) = setup("smf_resolves_recovered");
        set_maintenance(&mut collection, sleds[0]);
        let (first, case_id) = first_sitrep(&logctx.log, &collection, &sleds);
        let problem_id = linked_problem(&first, case_id).id;
        let before = linked_problem(&first, case_id).current_revision().clone();

        set_services(&mut collection, sleds[0], &[], &[]);
        let status = &collection
            .sled_agents
            .get(&sleds[0])
            .expect("sled is in collection")
            .smf_services_enabled_not_online;
        let SvcsEnabledNotOnlineResult::SvcsEnabledNotOnline(svcs) = status
        else {
            panic!("set_services sets an `SvcsEnabledNotOnline` result");
        };
        let time_of_status = svcs.time_of_status;
        let input = build_input(collection, Some(first), sleds.clone());
        let (second, _) = run_analyze_with_seed(&logctx.log, &input, "second");

        assert!(!is_open(&second, case_id));
        let problem = linked_problem(&second, case_id);
        assert_eq!(problem.id, problem_id);
        assert_resolution_revision(
            &before,
            problem,
            Resolution {
                // The problem is resolved as of the sled's service status.
                time_resolved: time_of_status,
                message: "The service is no longer in maintenance.".to_string(),
            },
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn resolves_problem_when_sled_leaves_service() {
        let (logctx, mut collection, sleds) = setup("smf_resolves_expunged");
        set_maintenance(&mut collection, sleds[0]);
        let (first, case_id) = first_sitrep(&logctx.log, &collection, &sleds);
        let problem_id = linked_problem(&first, case_id).id;
        let before = linked_problem(&first, case_id).current_revision().clone();

        let time_done = collection.time_done;
        let input =
            build_input(collection, Some(first), sleds.iter().copied().skip(1));
        let (second, _) = run_analyze_with_seed(&logctx.log, &input, "second");

        assert!(!is_open(&second, case_id));
        let problem = linked_problem(&second, case_id);
        assert_eq!(problem.id, problem_id);
        assert_resolution_revision(
            &before,
            problem,
            Resolution {
                // The problem is resolved as of the inventory collection.
                time_resolved: time_done,
                message: "The impacted sled is no longer in service.\n\
                    Services previously running on this sled will be \
                    restarted elsewhere."
                    .to_string(),
            },
        );
        logctx.cleanup_successful();
    }

    #[test]
    fn requests_problem_for_existing_case_without_one() {
        let (logctx, mut collection, sleds) = setup("smf_backfills_problem");
        set_maintenance(&mut collection, sleds[0]);
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(is_open(&sitrep, case_id));
        assert!(!linked_problem(&sitrep, case_id).state().is_resolved());
        assert_eq!(smf_problems(&sitrep).len(), 1);
        logctx.cleanup_successful();
    }

    /// A case for a service whose current state is unknown stays open, so it
    /// still needs an active problem.
    #[test]
    fn requests_problem_for_existing_case_when_status_unknown() {
        let (logctx, mut collection, sleds) = setup("smf_backfills_unknown");
        let (parent, case_id) = parent_with_case(&collection, sleds[0]);
        set_result(
            &mut collection,
            sleds[0],
            SvcsEnabledNotOnlineResult::DataUnavailable,
        );
        let input = build_input(collection, Some(parent), sleds.clone());

        let (sitrep, _) = run_analyze(&logctx.log, &input);
        assert!(is_open(&sitrep, case_id));
        assert!(!linked_problem(&sitrep, case_id).state().is_resolved());
        logctx.cleanup_successful();
    }

    #[test]
    fn resolves_problem_of_closed_duplicate_case() {
        let (logctx, mut collection, sleds) = setup("smf_resolves_duplicate");
        set_maintenance(&mut collection, sleds[0]);
        let (mut parent, original_id) =
            first_sitrep(&logctx.log, &collection, &sleds);

        // Add a second case for the same service to the parent, linked to its
        // own problem.
        let mut duplicate_problem =
            SitrepProblem::clone(linked_problem(&parent, original_id));
        duplicate_problem.id = ProblemUuid::new_v4();
        let before = duplicate_problem.current_revision().clone();
        let mut duplicate = make_case(
            parent.id(),
            [make_fact(parent.id(), collection.id, sleds[0], FMRI)],
        );
        duplicate
            .problems
            .insert_unique(fm::case::CaseProblem {
                problem_id: duplicate_problem.id,
                linked_sitrep_id: parent.id(),
                comment: "a duplicate problem".to_string(),
            })
            .unwrap();
        let duplicate_id = duplicate.id;
        parent.problems.insert_unique(duplicate_problem).unwrap();
        parent.cases.insert_unique(duplicate).unwrap();

        let time_done = collection.time_done;
        let input = build_input(collection, Some(parent), sleds.clone());
        let (second, _) = run_analyze_with_seed(&logctx.log, &input, "second");

        // Open cases are visited in case ID order, so the lower ID survives.
        let (kept, closed) = if original_id < duplicate_id {
            (original_id, duplicate_id)
        } else {
            (duplicate_id, original_id)
        };
        assert!(is_open(&second, kept));
        assert!(!is_open(&second, closed));
        assert!(!linked_problem(&second, kept).state().is_resolved());
        assert_resolution_revision(
            &before,
            linked_problem(&second, closed),
            Resolution {
                time_resolved: time_done,
                message: "The system has determined this problem to be a \
                    duplicate of another active problem."
                    .to_string(),
            },
        );
        logctx.cleanup_successful();
    }
}
