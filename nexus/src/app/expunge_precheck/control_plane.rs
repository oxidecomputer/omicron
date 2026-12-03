// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Checks whether the control plane has finished recovering from previous
//! expungements
//!
//! When a sled or physical disk is expunged, the blueprint planner expunges the
//! control plane zones on it and deploys replacements elsewhere.  The system
//! does not have its usual redundancy again until those replacements are
//! running and their services are healthy.  This check passes only if all of
//! these are true:
//!
//! 1. The planner has accounted for every expungement.  To determine this, we
//!    check that the most recent target blueprint has no in-service zones on
//!    expunged sleds and no in-service disks that are expunged.  If this is not
//!    true, the other checks would be evaluating a stale plan, so we skip them.
//! 2. The planner has placed all discretionary control plane zones that it
//!    wants to.  Specifically, the report for the blueprint shows that the
//!    planner was able to add new zones if it wanted to (i.e., wasn't blocked
//!    by MUPdate) and that it didn't run into problems placing zones (e.g.,
//!    being out of eligible sleds).  It's possible for the planner to be doing
//!    something else -- like doing MUPdate resolution or an upgrade -- and
//!    still pass this check.
//! 3. All zone deployments have been completed.  Concretely, every in-service
//!    zone in the blueprint appears in the latest inventory collection without
//!    a reconciliation error.
//! 4. Using that same inventory collection, the planner's zone safety checks
//!    pass.  These check that CockroachDB, boundary NTP, and internal DNS have
//!    the redundancy that they need.
//!
//! There's a notable gap here, which is that it's possible that the blueprint
//! we found is so old that it predates the addition of a sled or physical disk
//! in the first place.  In that case, we could miss components that were
//! deployed on that sled concurrently by another Nexus.  If that sled or disk
//! were then expunged, and _then_ somebody ran this check, we'd erroneously
//! report no repairs in progress.  This gap would be good to close, but also
//! seems quite unlikely to happen in practice.
//!
//! That issue aside, these conditions ensure that we're looking at a report
//! from a planner run that's accounted for the expungement, it's deployed any
//! new zones it needs, and they're healthy.  It's possible that services became
//! unhealthy again after that (not due to an expungement), but we're just
//! looking to verify that expungement repairs are complete, not that everything
//! is healthy.

use dropshot::HttpError;
use nexus_db_model::DnsGroup;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_reconfigurator_planning::planner::ZonePropagationStatus;
use nexus_reconfigurator_planning::planner::ZoneSafetyChecks;
use nexus_reconfigurator_planning::planner::ZoneSafetyTargets;
use nexus_reconfigurator_planning::planner::zones_not_yet_propagated_to_inventory;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::DiskFilter;
use nexus_types::deployment::PlanningAddStepReport;
use nexus_types::deployment::PlanningReport;
use nexus_types::deployment::SledFilter;
use nexus_types::deployment::ZoneUnsafeToShutdown;
use nexus_types::deployment::planning_report::ZoneAddWaitingOn;
use nexus_types::external_api::expunge_precheck::ControlPlanePrecheck;
use nexus_types::identity::Asset;
use nexus_types::internal_api::background::BlueprintPlannerLatest;
use nexus_types::internal_api::background::PlannerFailure;
use nexus_types::inventory::Collection;
use omicron_common::api::external::Error;
use omicron_common::api::external::LookupType;
use omicron_common::policy::BOUNDARY_NTP_REDUNDANCY;
use omicron_common::policy::COCKROACHDB_REDUNDANCY;
use omicron_common::policy::INTERNAL_DNS_REDUNDANCY;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::SledUuid;
use sled_agent_types::inventory::ZoneKind;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

/// Checks whether the control plane has finished recovering from previous
/// expungements
///
/// `planner_latest` is the outcome of this Nexus's most recent planner
/// activation.  `inventory` is the inventory collection that this Nexus has
/// most recently loaded.
///
/// This does not fail.  If the check cannot determine whether the control plane
/// has pending repairs, for any reason, it reports that as a risk.
pub(super) async fn check(
    opctx: &OpContext,
    datastore: &DataStore,
    planner_latest: BlueprintPlannerLatest,
    inventory: Option<Arc<Collection>>,
) -> ControlPlanePrecheck {
    let loaded =
        ExpungePrecheckInput::load(opctx, datastore, planner_latest, inventory)
            .await;
    let risks = match loaded {
        Ok(input) => input.to_risks(),
        Err(error) => {
            // The risk that we report includes only the external part of this
            // error, so log the whole thing.
            if let PrecheckError::Other(error) = &error {
                warn!(
                    opctx.log,
                    "expunge precheck: failed to load control plane inputs";
                    InlineErrorChain::new(error),
                );
            }
            vec![ControlPlaneRisk::PrecheckError(error)]
        }
    };
    ControlPlanePrecheck {
        risks: risks.iter().map(|r| r.to_string()).collect(),
    }
}

/// Everything that the control plane check looks at
struct ExpungePrecheckInput {
    /// blueprint that this Nexus's planner most recently planned from or
    /// produced (always a current or former target blueprint)
    blueprint: Arc<Blueprint>,
    /// report from that planning run
    report: Arc<PlanningReport>,
    /// sleds and disks that are in service in the database
    in_service: InServiceHardware,
    /// latest inventory collection
    inventory: Arc<Collection>,
    /// targets used for the zone safety checks
    targets: ZoneSafetyTargets,
}

impl ExpungePrecheckInput {
    /// Loads the inputs to the control plane check
    async fn load(
        opctx: &OpContext,
        datastore: &DataStore,
        planner_latest: BlueprintPlannerLatest,
        inventory: Option<Arc<Collection>>,
    ) -> Result<ExpungePrecheckInput, PrecheckError> {
        let (blueprint_id, report) = match planner_latest {
            BlueprintPlannerLatest::NotYetRun { time_created: _ } => {
                return Err(PrecheckError::PlannerNotYetRun);
            }
            BlueprintPlannerLatest::Failed { time_planned: _, reason } => {
                return Err(PrecheckError::PlannerFailed(reason));
            }
            BlueprintPlannerLatest::Succeeded {
                time_planned: _,
                blueprint_id,
                report,
            } => (blueprint_id, report),
        };

        let Some(inventory) = inventory else {
            return Err(PrecheckError::InventoryMissing);
        };

        let authz_blueprint = authz::Blueprint::new(
            authz::FLEET,
            blueprint_id.into_untyped_uuid(),
            LookupType::ById(blueprint_id.into_untyped_uuid()),
        );
        let blueprint =
            Arc::new(datastore.blueprint_read(opctx, &authz_blueprint).await?);

        let in_service = InServiceHardware::load(opctx, datastore).await?;

        let internal_dns_version = datastore
            .dns_group_latest_version(opctx, DnsGroup::Internal)
            .await?
            .version
            .into();
        // These targets must match the ones that the planner uses.  See
        // `PlanningInputFromDb::assemble()`.
        let targets = ZoneSafetyTargets {
            target_boundary_ntp_zone_count: BOUNDARY_NTP_REDUNDANCY,
            target_internal_dns_zone_count: INTERNAL_DNS_REDUNDANCY,
            target_cockroachdb_zone_count: COCKROACHDB_REDUNDANCY,
            internal_dns_version,
        };

        Ok(ExpungePrecheckInput {
            blueprint,
            report,
            in_service,
            inventory,
            targets,
        })
    }

    /// Returns the risks found by the control plane check
    ///
    /// See the module-level documentation for details.
    fn to_risks(&self) -> Vec<ControlPlaneRisk> {
        let ExpungePrecheckInput {
            blueprint,
            report,
            in_service,
            inventory,
            targets,
        } = self;

        // Check that the planner has accounted for every expungement by
        // ensuring that there are no components running on hardware other than
        // what's currently in-service.  If this isn't the case, we're looking
        // at an old blueprint, and nothing else it says is relevant.
        let unaccounted_expungements =
            check_in_service_components(blueprint, in_service);
        if !unaccounted_expungements.is_empty() {
            return unaccounted_expungements;
        }

        // Check whether the planner is still placing zones.
        let mut risks = check_zones_being_deployed(&report.add);

        // Check that the planned zones have been deployed.
        risks.extend(check_zones_inventory(blueprint, inventory));

        // Check that services have the redundancy that they need.
        risks.extend(check_services(blueprint, inventory, targets));

        risks
    }
}

/// Why the control plane check could not determine whether the control plane
/// has pending repairs
#[derive(Debug, PartialEq)]
#[cfg_attr(
    test,
    derive(strum::EnumDiscriminants),
    strum_discriminants(derive(strum::EnumIter))
)]
enum PrecheckError {
    /// this Nexus's planner has not run since Nexus started
    PlannerNotYetRun,
    /// this Nexus's most recent planner activation failed
    PlannerFailed(PlannerFailure),
    /// no inventory collection has been loaded
    InventoryMissing,
    /// the check failed to load the information that it needs
    Other(Error),
}

impl From<Error> for PrecheckError {
    fn from(error: Error) -> Self {
        PrecheckError::Other(error)
    }
}

impl fmt::Display for PrecheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PrecheckError::PlannerNotYetRun => {
                write!(f, "the blueprint planner has not run")
            }
            PrecheckError::PlannerFailed(reason) => {
                write!(f, "the most recent planning attempt failed: ")?;
                match reason {
                    PlannerFailure::Disabled => {
                        write!(f, "blueprint planning is disabled")
                    }
                    PlannerFailure::ConfigNotYetLoaded => {
                        write!(f, "reconfigurator config not yet loaded")
                    }
                    PlannerFailure::LimitReached { limit } => write!(
                        f,
                        "the system has reached its limit of {limit} \
                         blueprints"
                    ),
                    // This message may contain internal details, so we
                    // don't report it here.  Operators can find it in the
                    // support details of the operator notes in the update
                    // status API.
                    PlannerFailure::Error(_) => write!(
                        f,
                        "the planner encountered an error (see the operator \
                         notes in the update status for details)"
                    ),
                }
            }
            PrecheckError::InventoryMissing => {
                write!(f, "no inventory collection is available")
            }
            PrecheckError::Other(error) => {
                // Report only the part of the error that's suitable for
                // external clients.  `check()` logs the rest.
                let error = HttpError::from(error.clone());
                write!(
                    f,
                    "failed to load information for this check: {}",
                    error.external_message
                )
            }
        }
    }
}

/// A risk identified by the control plane check
///
/// This describes a reason that it may not be safe to expunge anything, given
/// what the check knows.  That includes the check being unable to determine
/// whether the control plane has pending repairs (see [`PrecheckError`]).
///
/// The external API reports only the `Display` form of these.
#[derive(Debug, PartialEq)]
#[cfg_attr(
    test,
    derive(strum::EnumDiscriminants),
    strum_discriminants(derive(strum::EnumIter))
)]
enum ControlPlaneRisk {
    /// the check could not determine whether the control plane has pending
    /// repairs
    PrecheckError(PrecheckError),
    /// an expunged sled still contains active resources (in-service zones) in
    /// the planned blueprint
    ExpungedSledNotAccountedFor { sled_id: SledUuid },
    /// an expunged disk is still active (in service) in the planned blueprint
    ExpungedDiskNotAccountedFor { sled_id: SledUuid, disk_id: PhysicalDiskUuid },
    /// the check cannot determine whether repairs are needed because MUPdate
    /// resolution is blocking the planner from adding zones
    MupdateResolutionPending,
    /// the check cannot determine whether repairs are needed because something
    /// other than MUPdate resolution is blocking the planner from adding zones
    ZoneAddsBlocked,
    /// repairs are blocked because there are not enough eligible sleds for all
    /// of the zones that the planner wanted to place
    OutOfEligibleSleds,
    /// repairs are in progress because some in-service zones have not yet been
    /// deployed (they do not appear in inventory)
    ZoneDeploymentsPending,
    /// repairs failed because some in-service zones failed to start (the
    /// system will retry)
    ZoneDeploymentsFailed,
    /// a service lacks the redundancy that it needs
    ServiceLacksRedundancy(ZoneUnsafeToShutdown),
}

impl fmt::Display for ControlPlaneRisk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ControlPlaneRisk::PrecheckError(error) => write!(
                f,
                "failed to determine if control plane has pending repairs: \
                 {error}"
            ),
            ControlPlaneRisk::ExpungedSledNotAccountedFor { sled_id } => {
                write!(
                    f,
                    "sled {sled_id} is expunged but still contains active \
                     resources"
                )
            }
            ControlPlaneRisk::ExpungedDiskNotAccountedFor {
                sled_id,
                disk_id,
            } => write!(
                f,
                "physical disk {disk_id} (on sled {sled_id}) is expunged but \
                 still contains active resources",
            ),
            ControlPlaneRisk::MupdateResolutionPending => write!(
                f,
                "cannot determine whether expungement is safe while MUPdate \
                 resolution is pending"
            ),
            ControlPlaneRisk::ZoneAddsBlocked => write!(
                f,
                "cannot determine whether expungement is safe while adding \
                 control plane zones is blocked"
            ),
            ControlPlaneRisk::OutOfEligibleSleds => write!(
                f,
                "control plane repairs blocked on having enough eligible sleds",
            ),
            ControlPlaneRisk::ZoneDeploymentsPending => {
                write!(
                    f,
                    "control plane repairs in progress \
                     (waiting for zone deployments)",
                )
            }
            ControlPlaneRisk::ZoneDeploymentsFailed => {
                write!(f, "control plane repair failed (will retry)")
            }
            ControlPlaneRisk::ServiceLacksRedundancy(reason) => {
                write!(f, "{reason}")
            }
        }
    }
}

/// Sleds and physical disks that are in service in the database
struct InServiceHardware {
    sleds: BTreeSet<SledUuid>,
    disks: BTreeSet<PhysicalDiskUuid>,
}

impl InServiceHardware {
    async fn load(
        opctx: &OpContext,
        datastore: &DataStore,
    ) -> Result<InServiceHardware, Error> {
        // We could either assemble a list of the in-service hardware and make
        // sure that the blueprint is only using this hardware or assemble a
        // list of expunged hardware and make sure that the blueprint is not
        // using this hardware.  Both are probably okay for the medium term
        // (after all, a whole blueprint contains all of the sleds and disks,
        // too).  Both scale badly (in different ways) over time, either as the
        // size of a deployment grows or the set of expunged components grows
        // (as hardware is phased out).
        let sleds = datastore
            .sled_list_all_batched(opctx, SledFilter::InService)
            .await?
            .into_iter()
            .map(|sled| sled.id())
            .collect();
        let disks = datastore
            .physical_disk_list_all_batched(opctx, DiskFilter::InService)
            .await?
            .into_iter()
            .map(|disk| disk.id())
            .collect();
        Ok(InServiceHardware { sleds, disks })
    }
}

/// Checks whether the blueprint reflects resources deployed on sleds or
/// physical disks not currently in service (i.e., expunged)
fn check_in_service_components(
    blueprint: &Blueprint,
    in_service: &InServiceHardware,
) -> Vec<ControlPlaneRisk> {
    let mut risks = Vec::new();
    for (sled_id, sled_config) in &blueprint.sleds {
        if !in_service.sleds.contains(sled_id)
            && sled_config.zones.iter().any(|z| z.disposition.is_in_service())
        {
            risks.push(ControlPlaneRisk::ExpungedSledNotAccountedFor {
                sled_id: *sled_id,
            });
        }

        for disk in &sled_config.disks {
            if disk.disposition.is_in_service()
                && !in_service.disks.contains(&disk.id)
            {
                risks.push(ControlPlaneRisk::ExpungedDiskNotAccountedFor {
                    sled_id: *sled_id,
                    disk_id: disk.id,
                });
            }
        }
    }
    risks
}

/// Checks whether the control plane is currently adding more of its own zones
/// (which is a likely signal that repairs are ongoing)
///
/// There can be false positives here:
///
/// - We may be adding zones to a newly-added sled.  This doesn't reflect any
///   kind of repair or risk.
///
/// - We may be adding a zone after having just expunged one as part of a
///   software update.  This doesn't reflect repair from an expungement, though
///   it may reflect a risk for another expungement.
fn check_zones_being_deployed(
    add: &PlanningAddStepReport,
) -> Vec<ControlPlaneRisk> {
    let mut risks = Vec::new();

    // Destructure the report so that adding a field causes a compile error
    // here.  Whoever adds it should decide whether it indicates that the
    // planner is still placing zones.
    let PlanningAddStepReport {
        waiting_on,
        add_update_blocked_reasons,
        target_release_generation_is_one: _,
        // We don't need to consider sleds waiting for their own NTP zones.
        // That's not part of control plane repair after sled expungement.
        sleds_without_ntp_zones_in_inventory: _,
        sleds_without_zpools_for_ntp_zones: _,
        sleds_waiting_for_ntp_zone: _,
        sleds_getting_ntp_and_discretionary_zones: _,
        sleds_missing_ntp_zone: _,
        // We don't need to consider sleds missing their Crucible zones.
        // That's not part of control plane repair after sled expungement.
        sleds_missing_crucible_zone: _,
        out_of_eligible_sleds,
        // This only describes zone kinds that already have enough zones.
        sufficient_zones_exist: _,
        // Zones that the planner placed in this run are in service in the
        // blueprint, so the inventory check reports them until they're running.
        discretionary_zones_placed: _,
    } = add;

    // If zone adds are blocked, the planner skips the add step entirely.  It
    // never determines whether any zones are missing, so we can't tell whether
    // repairs are needed.  We report that as a risk.  An operator who wants to
    // know the specific blockers can get them from the update status API.
    match waiting_on {
        None => (),
        Some(ZoneAddWaitingOn::Blockers) => {
            // Today, every blocker is related to a MUPdate, but we check rather
            // than assume so that the message stays accurate if that changes.
            let all_mupdate_related = !add_update_blocked_reasons.is_empty()
                && add_update_blocked_reasons
                    .iter()
                    .all(|reason| reason.is_mupdate_related());
            risks.push(if all_mupdate_related {
                ControlPlaneRisk::MupdateResolutionPending
            } else {
                ControlPlaneRisk::ZoneAddsBlocked
            });
        }
    }

    // Being out of eligible sleds implies that the planner wanted to place more
    // zones (for repairs), but couldn't.  (This isn't the same as the whole
    // "add" step being blocked, which is what `waiting_on` covers.)
    if !out_of_eligible_sleds.is_empty() {
        risks.push(ControlPlaneRisk::OutOfEligibleSleds);
    }

    risks
}

/// Checks for zones whose inventory doesn't reflect the blueprint, meaning that
/// there are pending deployment changes
///
/// As above, this can produce false positives.  We err on the side of
/// being conservative.
fn check_zones_inventory(
    blueprint: &Blueprint,
    inventory: &Collection,
) -> Vec<ControlPlaneRisk> {
    let zones = blueprint.in_service_zones().map(|(_sled_id, zone)| zone);
    let mut any_pending = false;
    let mut any_failed = false;
    for zone in zones_not_yet_propagated_to_inventory(zones, inventory) {
        match zone.reason {
            // The zone is still running its previous image.  This is expected
            // during an upgrade and does not reduce redundancy.
            ZonePropagationStatus::ImageSourceMismatch { .. } => (),
            ZonePropagationStatus::MissingInInventory { .. } => {
                any_pending = true;
            }
            ZonePropagationStatus::ReconciliationError { .. } => {
                any_failed = true;
            }
        }
    }

    let mut risks = Vec::new();
    if any_pending {
        risks.push(ControlPlaneRisk::ZoneDeploymentsPending);
    }
    if any_failed {
        risks.push(ControlPlaneRisk::ZoneDeploymentsFailed);
    }
    risks
}

/// Checks app-level health for critical control plane services (CockroachDB,
/// Boundary NTP, and Internal DNS)
fn check_services(
    blueprint: &Blueprint,
    inventory: &Collection,
    targets: &ZoneSafetyTargets,
) -> Vec<ControlPlaneRisk> {
    let checks =
        ZoneSafetyChecks::new(blueprint.in_service_zones(), inventory, targets);

    // The checks report the same reason for every zone of a given kind, so we
    // report each kind once.
    let by_kind: BTreeMap<ZoneKind, &ZoneUnsafeToShutdown> = checks
        .unsafe_zones()
        .map(|(_sled_id, _zone_id, reason)| (reason.zone_kind(), reason))
        .collect();
    by_kind
        .into_values()
        .map(|reason| ControlPlaneRisk::ServiceLacksRedundancy(reason.clone()))
        .collect()
}

#[cfg(test)]
mod test {
    use super::*;
    use expectorate::assert_contents;
    use nexus_inventory::CollectionBuilder;
    use nexus_reconfigurator_planning::example::ExampleSystemBuilder;
    use nexus_reconfigurator_simulation::BlueprintId;
    use nexus_reconfigurator_simulation::CollectionId;
    use nexus_types::deployment::BlueprintSource;
    use nexus_types::deployment::BlueprintZoneImageSource;
    use nexus_types::deployment::CockroachdbUnsafeToShutdown;
    use nexus_types::deployment::planning_report::AddUpdateBlockedReason;
    use nexus_types::deployment::planning_report::CockroachdbUnsafeToShutdownDiscriminants;
    use nexus_types::deployment::planning_report::ZoneUnsafeToShutdownDiscriminants;
    use nexus_types::external_api::physical_disk::PhysicalDiskPolicy as ExternalPhysicalDiskPolicy;
    use nexus_types::internal_api::background::PlannerFailureDiscriminants;
    use omicron_test_utils::dev;
    use reconfigurator_cli::test_utils::ReconfiguratorCliTestState;
    use std::fmt::Write;
    use strum::IntoEnumIterator;

    // The planner has accounted for an expungement once the blueprint has no
    // in-service zones on the expunged sled and no in-service expunged disks.
    #[test]
    fn test_unaccounted_expungements() {
        let logctx = dev::test_setup_log("test_unaccounted_expungements");
        let (_example, blueprint) = ExampleSystemBuilder::new(
            &logctx.log,
            "test_unaccounted_expungements",
        )
        .build();

        // Everything in the blueprint is in service: nothing to account for.
        let all_in_service = InServiceHardware {
            sleds: blueprint.sleds.keys().copied().collect(),
            disks: blueprint
                .sleds
                .values()
                .flat_map(|sled_config| sled_config.disks.iter())
                .map(|disk| disk.id)
                .collect(),
        };
        assert_eq!(
            check_in_service_components(&blueprint, &all_in_service),
            []
        );

        // An expunged sled whose zones are still in service has not been
        // accounted for.
        let (sled_id, sled_config) =
            blueprint.sleds.iter().next().expect("example has sleds");
        let mut expunged_sled = InServiceHardware {
            sleds: all_in_service.sleds.clone(),
            disks: all_in_service.disks.clone(),
        };
        expunged_sled.sleds.remove(sled_id);
        assert_eq!(
            check_in_service_components(&blueprint, &expunged_sled),
            [ControlPlaneRisk::ExpungedSledNotAccountedFor {
                sled_id: *sled_id
            }]
        );

        // Likewise an expunged disk that is still in service.
        let disk_id =
            sled_config.disks.iter().next().expect("example sled has disks").id;
        let mut expunged_disk = InServiceHardware {
            sleds: all_in_service.sleds.clone(),
            disks: all_in_service.disks.clone(),
        };
        expunged_disk.disks.remove(&disk_id);
        assert_eq!(
            check_in_service_components(&blueprint, &expunged_disk),
            [ControlPlaneRisk::ExpungedDiskNotAccountedFor {
                sled_id: *sled_id,
                disk_id,
            }]
        );

        // In-service sleds and disks that the blueprint does not know about
        // are not a problem for this check.
        let mut extra = InServiceHardware {
            sleds: all_in_service.sleds.clone(),
            disks: all_in_service.disks.clone(),
        };
        extra.sleds.insert(SledUuid::new_v4());
        extra.disks.insert(PhysicalDiskUuid::new_v4());
        assert_eq!(check_in_service_components(&blueprint, &extra), []);

        logctx.cleanup_successful();
    }

    #[test]
    fn test_zone_add_risks() {
        // An empty report: the planner added zones and had nothing to do.
        let report = PlanningAddStepReport::new();
        assert_eq!(check_zones_being_deployed(&report), []);

        // Blockers stop the planner from adding zones, so the check can't tell
        // whether repairs are needed.  When every blocker is related to a
        // MUPdate, the check says so.
        let blocked_reasons =
            vec![AddUpdateBlockedReason::SledsWithMupdateOverride {
                sled_ids: BTreeSet::from([SledUuid::new_v4()]),
            }];
        let mut report =
            PlanningAddStepReport::waiting_on(ZoneAddWaitingOn::Blockers);
        report.add_update_blocked_reasons = blocked_reasons.clone();
        assert_eq!(
            check_zones_being_deployed(&report),
            [ControlPlaneRisk::MupdateResolutionPending]
        );

        // Every blocker is related to a MUPdate today, so we can't construct
        // one that isn't.  If the planner reports that it's waiting on
        // blockers without naming any, the check uses the generic message.
        let report =
            PlanningAddStepReport::waiting_on(ZoneAddWaitingOn::Blockers);
        assert_eq!(
            check_zones_being_deployed(&report),
            [ControlPlaneRisk::ZoneAddsBlocked]
        );

        // In target release generation 1, the planner adds zones despite
        // blockers.  That's not a risk by itself.
        let mut report = PlanningAddStepReport::new();
        report.add_update_blocked_reasons = blocked_reasons;
        report.target_release_generation_is_one = true;
        assert_eq!(check_zones_being_deployed(&report), []);

        // The planner placed some zones.  That's not a risk by itself.  The
        // inventory check covers these zones.
        let sled_id = SledUuid::new_v4();
        let mut report = PlanningAddStepReport::new();
        report.discretionary_zone_placed(
            sled_id,
            "cockroach_db",
            &BlueprintZoneImageSource::InstallDataset,
        );
        report.discretionary_zone_placed(
            sled_id,
            "internal_dns",
            &BlueprintZoneImageSource::InstallDataset,
        );
        assert_eq!(check_zones_being_deployed(&report), []);

        // The planner wanted to place zones but could not.
        let mut report = PlanningAddStepReport::new();
        report.out_of_eligible_sleds("cockroach_db", 0, 1);
        assert_eq!(
            check_zones_being_deployed(&report),
            [ControlPlaneRisk::OutOfEligibleSleds]
        );

        // Several kinds of zones that could not be placed are reported once.
        let mut report = PlanningAddStepReport::new();
        report.out_of_eligible_sleds("cockroach_db", 0, 1);
        report.out_of_eligible_sleds("internal_dns", 1, 2);
        assert_eq!(
            check_zones_being_deployed(&report),
            [ControlPlaneRisk::OutOfEligibleSleds]
        );
    }

    // Zones must appear in inventory without reconciliation errors.
    #[test]
    fn test_zone_propagation_risks() {
        let logctx = dev::test_setup_log("test_zone_propagation_risks");
        let (example, blueprint) = ExampleSystemBuilder::new(
            &logctx.log,
            "test_zone_propagation_risks",
        )
        .build();

        // The example system's inventory reflects its blueprint.
        assert_eq!(check_zones_inventory(&blueprint, &example.collection), []);

        // With an empty inventory, every in-service zone is missing.  That's
        // reported once, not once per zone.
        let empty = CollectionBuilder::new("test").build();
        assert!(blueprint.in_service_zones().count() > 1);
        assert_eq!(
            check_zones_inventory(&blueprint, &empty),
            [ControlPlaneRisk::ZoneDeploymentsPending]
        );

        logctx.cleanup_successful();
    }

    // Services that lack redundancy are reported once per kind of zone.
    #[test]
    fn test_zone_safety_risks() {
        let logctx = dev::test_setup_log("test_zone_safety_risks");
        let (example, blueprint) =
            ExampleSystemBuilder::new(&logctx.log, "test_zone_safety_risks")
                .build();
        let targets = ZoneSafetyTargets::from(&example.input);

        // An empty inventory has no reports from CockroachDB, NTP, or DNS.  The
        // example system has several zones of each of these kinds, but each
        // kind should be reported only once.
        let empty = CollectionBuilder::new("test").build();
        let risks = check_services(&blueprint, &empty, &targets);
        let kinds: Vec<_> = risks
            .iter()
            .map(|risk| match risk {
                ControlPlaneRisk::ServiceLacksRedundancy(reason) => {
                    reason.zone_kind()
                }
                other => panic!("unexpected risk: {other:?}"),
            })
            .collect();
        let expected_kinds: Vec<_> = [
            ZoneKind::BoundaryNtp,
            ZoneKind::CockroachDb,
            ZoneKind::InternalDns,
        ]
        .into_iter()
        .filter(|kind| {
            blueprint.in_service_zones().any(|(_, zone)| zone.kind() == *kind)
        })
        .collect();
        assert!(!expected_kinds.is_empty());
        assert_eq!(kinds, expected_kinds);

        logctx.cleanup_successful();
    }

    // Walks through recovery from a sled expungement in a simulated system,
    // using the real planner.
    #[test]
    fn test_recovery_from_sled_expungement() {
        check_recovery(
            "test_recovery_from_sled_expungement",
            |sim, blueprint| {
                // Expunge a sled that has an internal DNS zone.  This also
                // expunges its disks, as the real system does.
                let (sled_id, _) = blueprint
                    .in_service_zones()
                    .find(|(_, zone)| zone.zone_type.is_internal_dns())
                    .expect("example system has an internal DNS zone");
                sim.change_description("expunge sled", |description| {
                    description.sled_expunge(sled_id)?;
                    Ok(())
                })
                .expect("expunged sled");
                ControlPlaneRisk::ExpungedSledNotAccountedFor { sled_id }
            },
        );
    }

    // Walks through recovery from a physical disk expungement in a simulated
    // system, using the real planner.
    #[test]
    fn test_recovery_from_disk_expungement() {
        check_recovery(
            "test_recovery_from_disk_expungement",
            |sim, blueprint| {
                // Expunge the disk that holds an internal DNS zone.
                let (sled_id, zone) = blueprint
                    .in_service_zones()
                    .find(|(_, zone)| zone.zone_type.is_internal_dns())
                    .expect("example system has an internal DNS zone");
                let zpool_id = zone.filesystem_pool.id();
                let disk_id = blueprint.sleds[&sled_id]
                    .disks
                    .iter()
                    .find(|disk| disk.pool_id == zpool_id)
                    .expect("internal DNS zone's zpool has a disk")
                    .id;
                sim.change_description("expunge disk", |description| {
                    description
                        .get_sled_mut(sled_id)?
                        .resources_mut()
                        .zpools
                        .get_mut(&zpool_id)
                        .expect("zpool exists")
                        .policy = ExternalPhysicalDiskPolicy::Expunged;
                    Ok(())
                })
                .expect("expunged disk");
                ControlPlaneRisk::ExpungedDiskNotAccountedFor {
                    sled_id,
                    disk_id,
                }
            },
        );
    }

    /// Walks through recovery from an expungement in a simulated system, using
    /// the real planner
    ///
    /// `expunge` expunges something in the simulated system, given the
    /// blueprint that the system has settled on.  It returns the risk that the
    /// check should report until the planner accounts for the expungement.
    ///
    /// The check should report that the planner hasn't accounted for the
    /// expungement, then that recovery is in progress, and finally that
    /// recovery is complete.
    fn check_recovery(
        test_name: &str,
        expunge: impl FnOnce(
            &mut ReconfiguratorCliTestState,
            &Blueprint,
        ) -> ControlPlaneRisk,
    ) {
        let logctx = dev::test_setup_log(test_name);
        let mut sim = ReconfiguratorCliTestState::new(test_name, &logctx.log);

        // Use enough sleds that the planner can replace every zone on a sled
        // that we expunge.
        sim.load_example_customized(|builder| Ok(builder.nsleds(5)))
            .expect("loaded example system");

        // Before anything is expunged, the system should settle into a state
        // where the check passes.
        let blueprint = sim_recover(&mut sim);
        assert_eq!(sim_risks(&sim, &blueprint), []);
        let replaceable_zone_counts_before =
            replaceable_zone_counts(&blueprint);

        let expected_risk = expunge(&mut sim, &blueprint);

        // Until the planner runs, the check reports only that the planner has
        // not accounted for the expungement.
        let risks = sim_risks(&sim, &blueprint);
        assert!(risks.contains(&expected_risk), "{risks:#?}");
        assert!(risks.iter().all(is_unaccounted_expungement), "{risks:#?}");

        // Once the planner runs, it has accounted for the expungement, but the
        // check reports that recovery is still in progress.
        let blueprint = sim.run_planner().expect("planning succeeded");
        let risks = sim_risks(&sim, &blueprint);
        assert!(!risks.is_empty());
        assert!(!risks.iter().any(is_unaccounted_expungement), "{risks:#?}");

        // Eventually, the system recovers and the check passes again.  By then,
        // every zone that the planner replaces elsewhere should have been
        // replaced.
        let blueprint = sim_recover(&mut sim);
        assert_eq!(sim_risks(&sim, &blueprint), []);
        assert_eq!(
            replaceable_zone_counts(&blueprint),
            replaceable_zone_counts_before
        );

        logctx.cleanup_successful();
    }

    fn is_unaccounted_expungement(risk: &ControlPlaneRisk) -> bool {
        matches!(
            risk,
            ControlPlaneRisk::ExpungedSledNotAccountedFor { .. }
                | ControlPlaneRisk::ExpungedDiskNotAccountedFor { .. }
        )
    }

    /// Repeatedly deploys the latest blueprint, collects inventory, and runs
    /// the planner, until the control plane check passes
    ///
    /// Returns the planner's latest blueprint.  Panics if the check does not
    /// pass after a generous number of rounds.
    fn sim_recover(sim: &mut ReconfiguratorCliTestState) -> Arc<Blueprint> {
        const MAX_ROUNDS: usize = 20;
        let mut last_risks = Vec::new();
        for _ in 0..MAX_ROUNDS {
            let blueprint = sim.run_planner().expect("planning succeeded");
            sim.deploy_configs_to_active_sleds("deploy configs", &blueprint)
                .expect("deployed configs");
            sim.generate_inventory("collect inventory")
                .expect("generated inventory");
            last_risks = sim_risks(sim, &blueprint);
            if last_risks.is_empty() {
                return blueprint;
            }
        }
        panic!(
            "control plane check did not pass after {MAX_ROUNDS} rounds: \
             {last_risks:#?}"
        );
    }

    /// Returns the number of in-service zones of each kind in the blueprint,
    /// counting only the kinds of zones that the planner replaces on other
    /// sleds when a sled is expunged
    fn replaceable_zone_counts(
        blueprint: &Blueprint,
    ) -> BTreeMap<ZoneKind, usize> {
        let mut counts = BTreeMap::new();
        for (_sled_id, zone) in blueprint.in_service_zones() {
            let kind = zone.kind();
            let replaceable = match kind {
                // There is one of each of these for each sled or disk.  They
                // go away with the sled or disk and are not replaced.
                ZoneKind::Crucible | ZoneKind::InternalNtp => false,
                ZoneKind::BoundaryNtp
                | ZoneKind::Clickhouse
                | ZoneKind::ClickhouseKeeper
                | ZoneKind::ClickhouseServer
                | ZoneKind::CockroachDb
                | ZoneKind::CruciblePantry
                | ZoneKind::ExternalDns
                | ZoneKind::InternalDns
                | ZoneKind::Nexus
                | ZoneKind::Oximeter => true,
            };
            if replaceable {
                *counts.entry(kind).or_default() += 1;
            }
        }
        counts
    }

    /// Runs the control plane check against the simulated system, using the
    /// given planner-generated blueprint and the latest inventory collection
    fn sim_risks(
        sim: &ReconfiguratorCliTestState,
        blueprint: &Arc<Blueprint>,
    ) -> Vec<ControlPlaneRisk> {
        let report = match &blueprint.source {
            BlueprintSource::Planner(report) => Arc::clone(report),
            other => panic!("blueprint was not made by the planner: {other:?}"),
        };
        let input =
            sim.planning_input(BlueprintId::Latest).expect("planning input");
        // This mirrors the database queries in `InServiceHardware::load()`.
        let in_service = InServiceHardware {
            sleds: input
                .all_sleds(SledFilter::InService)
                .map(|(sled_id, _)| sled_id)
                .collect(),
            disks: input
                .all_sled_resources(SledFilter::All)
                .flat_map(|(_, resources)| {
                    resources.all_disks(DiskFilter::InService)
                })
                .map(|(_, disk)| disk.disk_id)
                .collect(),
        };
        let inventory = sim
            .inventory(CollectionId::Latest)
            .expect("latest inventory")
            .clone();
        ExpungePrecheckInput {
            blueprint: Arc::clone(blueprint),
            report,
            in_service,
            inventory: Arc::new(inventory),
            targets: ZoneSafetyTargets::from(&input),
        }
        .to_risks()
    }

    // Prints an example of every kind of risk that the control plane check
    // reports.  This is useful to have at a glance in the repo and also helps
    // us notice when we're changing user-facing messages.
    #[test]
    fn control_plane_risk_messages() {
        let mut output = String::new();
        for risk in ControlPlaneRiskDiscriminants::iter()
            .flat_map(control_plane_risk_examples)
        {
            writeln!(output, "{risk:?}").unwrap();
            writeln!(output, "    {risk}").unwrap();
            writeln!(output).unwrap();
        }
        assert_contents(
            "tests/output/expunge_precheck_control_plane_risks.out",
            &output,
        );
    }

    fn control_plane_risk_examples(
        kind: ControlPlaneRiskDiscriminants,
    ) -> Vec<ControlPlaneRisk> {
        let sled_id: SledUuid =
            "4e8a87a0-3102-4014-99d3-e1bf486685bd".parse().unwrap();
        match kind {
            ControlPlaneRiskDiscriminants::PrecheckError => {
                PrecheckErrorDiscriminants::iter()
                    .flat_map(precheck_error_examples)
                    .map(ControlPlaneRisk::PrecheckError)
                    .collect()
            }
            ControlPlaneRiskDiscriminants::ExpungedSledNotAccountedFor => {
                vec![ControlPlaneRisk::ExpungedSledNotAccountedFor { sled_id }]
            }
            ControlPlaneRiskDiscriminants::ExpungedDiskNotAccountedFor => {
                vec![ControlPlaneRisk::ExpungedDiskNotAccountedFor {
                    sled_id,
                    disk_id: "2d0a6a0c-8a7d-4e0e-9d5e-6a0b8d1f3c21"
                        .parse()
                        .unwrap(),
                }]
            }
            ControlPlaneRiskDiscriminants::MupdateResolutionPending => {
                vec![ControlPlaneRisk::MupdateResolutionPending]
            }
            ControlPlaneRiskDiscriminants::ZoneAddsBlocked => {
                vec![ControlPlaneRisk::ZoneAddsBlocked]
            }
            ControlPlaneRiskDiscriminants::OutOfEligibleSleds => {
                vec![ControlPlaneRisk::OutOfEligibleSleds]
            }
            ControlPlaneRiskDiscriminants::ZoneDeploymentsPending => {
                vec![ControlPlaneRisk::ZoneDeploymentsPending]
            }
            ControlPlaneRiskDiscriminants::ZoneDeploymentsFailed => {
                vec![ControlPlaneRisk::ZoneDeploymentsFailed]
            }
            ControlPlaneRiskDiscriminants::ServiceLacksRedundancy => {
                ZoneUnsafeToShutdownDiscriminants::iter()
                    .flat_map(zone_unsafe_to_shutdown_examples)
                    .map(ControlPlaneRisk::ServiceLacksRedundancy)
                    .collect()
            }
        }
    }

    fn zone_unsafe_to_shutdown_examples(
        kind: ZoneUnsafeToShutdownDiscriminants,
    ) -> Vec<ZoneUnsafeToShutdown> {
        match kind {
            ZoneUnsafeToShutdownDiscriminants::Cockroachdb => {
                CockroachdbUnsafeToShutdownDiscriminants::iter()
                    .map(cockroachdb_unsafe_to_shutdown_example)
                    .map(|reason| ZoneUnsafeToShutdown::Cockroachdb { reason })
                    .collect()
            }
            ZoneUnsafeToShutdownDiscriminants::BoundaryNtp => {
                vec![ZoneUnsafeToShutdown::BoundaryNtp {
                    total_boundary_ntp_zones: 2,
                    synchronized_count: 1,
                }]
            }
            ZoneUnsafeToShutdownDiscriminants::InternalDns => {
                vec![ZoneUnsafeToShutdown::InternalDns {
                    total_internal_dns_zones: 3,
                    synchronized_count: 2,
                }]
            }
        }
    }

    fn cockroachdb_unsafe_to_shutdown_example(
        kind: CockroachdbUnsafeToShutdownDiscriminants,
    ) -> CockroachdbUnsafeToShutdown {
        match kind {
            CockroachdbUnsafeToShutdownDiscriminants::MissingLiveNodesStat => {
                CockroachdbUnsafeToShutdown::MissingLiveNodesStat
            }
            CockroachdbUnsafeToShutdownDiscriminants::MissingUnderreplicatedStat => {
                CockroachdbUnsafeToShutdown::MissingUnderreplicatedStat
            }
            CockroachdbUnsafeToShutdownDiscriminants::NotEnoughLiveNodes => {
                CockroachdbUnsafeToShutdown::NotEnoughLiveNodes {
                    live_nodes: 4,
                }
            }
            CockroachdbUnsafeToShutdownDiscriminants::NotEnoughNodes => {
                CockroachdbUnsafeToShutdown::NotEnoughNodes
            }
            CockroachdbUnsafeToShutdownDiscriminants::UnderreplicatedRanges => {
                CockroachdbUnsafeToShutdown::UnderreplicatedRanges { n: 12 }
            }
        }
    }

    fn precheck_error_examples(
        kind: PrecheckErrorDiscriminants,
    ) -> Vec<PrecheckError> {
        match kind {
            PrecheckErrorDiscriminants::PlannerNotYetRun => {
                vec![PrecheckError::PlannerNotYetRun]
            }
            PrecheckErrorDiscriminants::PlannerFailed => {
                PlannerFailureDiscriminants::iter()
                    .map(planner_failure_example)
                    .map(PrecheckError::PlannerFailed)
                    .collect()
            }
            PrecheckErrorDiscriminants::InventoryMissing => {
                vec![PrecheckError::InventoryMissing]
            }
            // The message should include only the external part of these
            // errors.
            PrecheckErrorDiscriminants::Other => vec![
                PrecheckError::Other(Error::internal_error(
                    "internal details that should not be shown",
                )),
                PrecheckError::Other(Error::unavail("database is unavailable")),
            ],
        }
    }

    fn planner_failure_example(
        kind: PlannerFailureDiscriminants,
    ) -> PlannerFailure {
        match kind {
            PlannerFailureDiscriminants::Disabled => PlannerFailure::Disabled,
            PlannerFailureDiscriminants::ConfigNotYetLoaded => {
                PlannerFailure::ConfigNotYetLoaded
            }
            PlannerFailureDiscriminants::LimitReached => {
                PlannerFailure::LimitReached { limit: 20000 }
            }
            PlannerFailureDiscriminants::Error => PlannerFailure::Error(
                String::from("failed to assemble planning input"),
            ),
        }
    }
}
