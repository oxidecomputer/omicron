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
//!
//!    There's a notable gap here, which is that it's possible that the
//!    blueprint we found is so old that it predates the addition of a sled or
//!    physical disk in the first place.  In that case, we could miss components
//!    that were deployed on that sled concurrently by another Nexus.  If that
//!    sled or disk were then expunged, and _then_ somebody ran this check, we'd
//!    erroneously report no repairs in progress.  This gap would be good to
//!    close, but also seems quite unlikely to happen in practice.
//!
//! 2. The planner has placed all discretionary control plane zones that it
//!    wants to.  Specifically, the report for the blueprint shows that the
//!    planner was able to add new zones if it wanted to (i.e., wasn't blocked
//!    by MUPdate) and that it didn't run into problems placing zones (e.g.,
//!    being out of eligible sleds).  It's possible for the planner to be doing
//!    something else -- like an upgrade -- and still pass this check.
//!
//! 3. All zone deployments have been completed.  Concretely, every in-service
//!    zone in the blueprint appears in the latest inventory collection without
//!    a reconciliation error.
//!
//! 4. Using that same inventory collection, the planner's zone safety checks
//!    pass.  These check that CockroachDB, boundary NTP, and internal DNS have
//!    the redundancy that they need.
//!
//! Putting aside the gap mentioned above about very stale blueprints, these
//! conditions ensure that we're looking at a report from a planner run that's
//! accounted for the expungement, it's deployed any new zones it needs, and
//! they're healthy.  It's possible that services became unhealthy again after
//! that (not due to an expungement), but we're just looking to verify that
//! expungement repairs are complete, not that everything is healthy.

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
use omicron_common::policy::BOUNDARY_NTP_REDUNDANCY;
use omicron_common::policy::COCKROACHDB_REDUNDANCY;
use omicron_common::policy::INTERNAL_DNS_REDUNDANCY;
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
    /// proxy for the system's current target blueprint
    ///
    /// The `blueprint` and `report` fields logically go together: you can
    /// intuitively think of them like the latest target blueprint and the
    /// associated planning report.  Technically, it's more complicated than
    /// that.
    ///
    /// 1. If this Nexus process's planner produced a blueprint with changes
    ///    from the system's current target, and it successfully made the new
    ///    blueprint the target, then `blueprint` is the new blueprint and
    ///    `report` is the report that went with that blueprint.
    ///
    /// 2. If this Nexus process's planner produced a blueprint with no changes
    ///    from the system's current target, then `blueprint` is the system's
    ///    current target and `report` is the report generated from the
    ///    locally-generated (and equivalent) blueprint.  Thus, it doesn't
    ///    strictly speaking go with `blueprint`, but it came from a planning
    ///    run that generated an equivalent blueprint.
    ///
    /// 3. When the planner generates a blueprint with changes from the system's
    ///    current target but is unable to make the new blueprint the target
    ///    (i.e., because another Nexus got there first), these fields are
    ///    unchanged from their previous values.  In that case, they'll reflect
    ///    the last blueprint and report that fell into case 1 or 2 above.
    ///
    /// If the planner's most recent run failed or if the planner hasn't run
    /// yet, then we won't get far enough to construct an
    /// `ExpungePrecheckInput`.  In all other cases, this is a proxy for the
    /// most recent target blueprint.  (The reason we don't use the actual
    /// target is that we need a planning report that goes with it and we only
    /// have that for planning runs that happened in this Nexus process.)
    blueprint: Arc<Blueprint>,
    /// report that goes with `blueprint`
    ///
    /// See the comment on `blueprint`.
    report: Arc<PlanningReport>,
    /// sleds and disks that are in service (not expunged), according to the
    /// database
    in_service: InServiceHardware,
    /// latest inventory collection
    inventory: Arc<Collection>,
    /// targets used for the zone safety checks
    targets: ZoneSafetyTargets,
}

impl ExpungePrecheckInput {
    /// Loads the inputs for the control plane check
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

        let authz_blueprint = authz::Blueprint::new_for_id(blueprint_id);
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

    /// Returns any expungement risks identified by the control plane check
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
        //
        // As mentioned in the module comment above, this does not guarantee
        // that the blueprint isn't so old that it predates addition of a sled
        // or disk that's now expunged.  That's extremely unlikely in practice.
        let expunged_components_in_use =
            check_in_service_components(blueprint, in_service);
        if !expunged_components_in_use.is_empty() {
            return expunged_components_in_use;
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
                    // We omit the details of the error here because this is
                    // user-facing text and the error message has internal
                    // details that a user isn't expected to understand.  Over
                    // in the update status API, we have an explicit spot for
                    // these internal details for both support and for curious
                    // users.
                    PlannerFailure::Error(_) => write!(
                        f,
                        "the planner encountered an error (see the operator \
                         notes in the update status API for details)"
                    ),
                }
            }
            PrecheckError::InventoryMissing => {
                write!(f, "no inventory collection is available")
            }
            PrecheckError::Other(error) => {
                // Report only the part of the error that's intended for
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
    ExpungedSledInUse { sled_id: SledUuid },
    /// an expunged disk is still active (in service) in the planned blueprint
    ExpungedDiskInUse { sled_id: SledUuid, disk_id: PhysicalDiskUuid },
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
        // Every message starts with one of these prefixes so that users can
        // tell whether the check found pending repairs, whether those repairs
        // are stuck, or whether the check was unable to tell.  For pending
        // repairs, the specific details go into a parenthetical that's labeled
        // as internal details because users aren't expected to understand
        // them.
        const UNDETERMINED: &str =
            "failed to determine if control plane has pending repairs";
        const PENDING: &str =
            "control plane has pending repairs (internal details";
        const STUCK: &str = "control plane has pending repairs that are \
                             currently stuck (internal details";

        match self {
            ControlPlaneRisk::PrecheckError(error) => {
                write!(f, "{UNDETERMINED}: {error}")
            }
            ControlPlaneRisk::MupdateResolutionPending => {
                write!(f, "{UNDETERMINED}: MUPdate resolution is pending")
            }
            ControlPlaneRisk::ZoneAddsBlocked => write!(
                f,
                "{UNDETERMINED}: adding control plane zones is blocked on \
                 non-MUPdate reasons"
            ),
            ControlPlaneRisk::ExpungedSledInUse { sled_id } => write!(
                f,
                "{PENDING}: sled {sled_id} is expunged but still contains \
                 active resources)"
            ),
            ControlPlaneRisk::ExpungedDiskInUse { sled_id, disk_id } => write!(
                f,
                "{PENDING}: physical disk {disk_id} (on sled {sled_id}) is \
                 expunged but still contains active resources)",
            ),
            ControlPlaneRisk::ZoneDeploymentsPending => {
                write!(f, "{PENDING}: waiting for zone deployments)")
            }
            ControlPlaneRisk::ServiceLacksRedundancy(reason) => {
                write!(f, "{PENDING}: {reason})")
            }
            ControlPlaneRisk::OutOfEligibleSleds => write!(
                f,
                "{STUCK}: there are not enough eligible sleds for the zones \
                 that the planner wants to add)",
            ),
            ControlPlaneRisk::ZoneDeploymentsFailed => write!(
                f,
                "{STUCK}: some zone deployments failed (the system will \
                 retry))"
            ),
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
        // using that hardware.  In terms of scale, both could be pretty large
        // in the long term, and both are probably okay for the medium term.
        // (A whole blueprint contains all of the sleds and disks, too.)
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
            risks.push(ControlPlaneRisk::ExpungedSledInUse {
                sled_id: *sled_id,
            });
        }

        for disk in &sled_config.disks {
            if disk.disposition.is_in_service()
                && !in_service.disks.contains(&disk.id)
            {
                risks.push(ControlPlaneRisk::ExpungedDiskInUse {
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
        // We don't need to look at zones that were placed in this run because
        // there's a separate check later for zones that are configured but not
        // yet reflected in inventory.  That will cover any newly-placed zones.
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
    // zones, but couldn't.  (This isn't the same as the whole "add" step being
    // blocked, which is what `waiting_on` covers.)
    if !out_of_eligible_sleds.is_empty() {
        risks.push(ControlPlaneRisk::OutOfEligibleSleds);
    }

    risks
}

/// Checks for zones whose inventory doesn't reflect the blueprint, meaning that
/// there are pending deployment changes
///
/// This can produce false positives similar to those documented for
/// `check_zones_being_deployed()` above.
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

    // The checks report the same reason for every zone of a given kind.  We
    // only want to report it once for each zone kind.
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
    use nexus_types::deployment::BlueprintPhysicalDiskDisposition;
    use nexus_types::deployment::BlueprintSource;
    use nexus_types::deployment::BlueprintZoneDisposition;
    use nexus_types::deployment::BlueprintZoneImageSource;
    use nexus_types::deployment::CockroachdbUnsafeToShutdown;
    use nexus_types::deployment::planning_report::AddUpdateBlockedReason;
    use nexus_types::deployment::planning_report::CockroachdbUnsafeToShutdownDiscriminants;
    use nexus_types::deployment::planning_report::ZoneUnsafeToShutdownDiscriminants;
    use nexus_types::external_api::physical_disk::PhysicalDiskPolicy as ExternalPhysicalDiskPolicy;
    use nexus_types::internal_api::background::PlannerFailureDiscriminants;
    use omicron_test_utils::dev;
    use reconfigurator_cli::test_utils::ReconfiguratorCliTestState;
    use sled_agent_types::inventory::ConfigReconcilerInventory;
    use sled_agent_types::inventory::ConfigReconcilerInventoryResult;
    use sled_agent_types::inventory::OmicronZoneImageSource;
    use std::fmt::Write;
    use strum::IntoEnumIterator;
    use tufaceous_artifact::ArtifactHash;

    #[test]
    fn test_in_service_components() {
        let logctx = dev::test_setup_log("test_in_service_components");
        let (_example, blueprint) = ExampleSystemBuilder::new(
            &logctx.log,
            "test_in_service_components",
        )
        .build();

        // Verify that no problems are reported when all the hardware referenced
        // by the blueprint is in-service.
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

        // Verify that expunged sleds with zones still in-service in the
        // blueprint are reported.
        let (sled_id, sled_config) =
            blueprint.sleds.iter().next().expect("example has sleds");
        let mut hw_with_expunged_sled = InServiceHardware {
            sleds: all_in_service.sleds.clone(),
            disks: all_in_service.disks.clone(),
        };
        hw_with_expunged_sled.sleds.remove(sled_id);
        assert_eq!(
            check_in_service_components(&blueprint, &hw_with_expunged_sled),
            [ControlPlaneRisk::ExpungedSledInUse { sled_id: *sled_id }]
        );

        // Likewise with an expunged disk that is still in service.
        let disk_id =
            sled_config.disks.iter().next().expect("example sled has disks").id;
        let mut hw_with_expunged_disk = InServiceHardware {
            sleds: all_in_service.sleds.clone(),
            disks: all_in_service.disks.clone(),
        };
        hw_with_expunged_disk.disks.remove(&disk_id);
        assert_eq!(
            check_in_service_components(&blueprint, &hw_with_expunged_disk),
            [ControlPlaneRisk::ExpungedDiskInUse {
                sled_id: *sled_id,
                disk_id,
            }]
        );

        // Verify that no problems are reported for an expunged sled or disk
        // once the blueprint has expunged everything on it.  Here, the sled
        // and all of its disks are expunged in the database, and the blueprint
        // has expunged all of its zones and disks.
        let mut blueprint_with_sled_expunged = blueprint.clone();
        let expunged_sled_config = blueprint_with_sled_expunged
            .sleds
            .get_mut(sled_id)
            .expect("blueprint contains sled");
        let as_of_generation = expunged_sled_config.sled_agent_generation;
        for mut zone in expunged_sled_config.zones.iter_mut() {
            zone.disposition = BlueprintZoneDisposition::Expunged {
                as_of_generation,
                ready_for_cleanup: false,
            };
        }
        for mut disk in expunged_sled_config.disks.iter_mut() {
            disk.disposition = BlueprintPhysicalDiskDisposition::Expunged {
                as_of_generation,
                ready_for_cleanup: false,
            };
        }
        let mut hw_with_expunged_sled_and_disks = InServiceHardware {
            sleds: all_in_service.sleds.clone(),
            disks: all_in_service.disks.clone(),
        };
        hw_with_expunged_sled_and_disks.sleds.remove(sled_id);
        for disk in &sled_config.disks {
            hw_with_expunged_sled_and_disks.disks.remove(&disk.id);
        }
        assert_eq!(
            check_in_service_components(
                &blueprint_with_sled_expunged,
                &hw_with_expunged_sled_and_disks
            ),
            []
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
    fn test_check_zones_being_deployed() {
        // Verify that no problems are reported when the planner went through
        // the "zone add" step and had nothing to do.
        let report = PlanningAddStepReport::new();
        assert_eq!(check_zones_being_deployed(&report), []);

        // Verify that a problem is reported when the planner is blocked from
        // adding new zones.  When there are reasons, and they're all
        // MUPdate-related, the specific problem reported should reflect that.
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

        // There are no non-MUPdate-related reasons today so we can't directly
        // test the logic for other types of blockers.

        // Verify that when the planner reports that it's waiting on blockers
        // without identifying the reason, a problem is reported (and it doesn't
        // say there's a pending MUPdate).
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

        // Verify that it's not a risk by itself that the planner placed some
        // zones.  (`check_zones_inventory()` covers that case.)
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

        // Verify that it's a problem if the planner wanted to place zones but
        // could not.
        let mut report = PlanningAddStepReport::new();
        report.out_of_eligible_sleds("cockroach_db", 0, 1);
        assert_eq!(
            check_zones_being_deployed(&report),
            [ControlPlaneRisk::OutOfEligibleSleds]
        );

        // Verify that we only get one issue reported when there's trouble with
        // multiple different kinds of zone.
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
    fn test_check_zones_inventory() {
        let logctx = dev::test_setup_log("test_check_zones_inventory");
        let (example, blueprint) = ExampleSystemBuilder::new(
            &logctx.log,
            "test_check_zones_inventory",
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

        // For the remaining cases, we modify the inventory's record of how
        // particular zones were last reconciled.
        let mut zones = blueprint.in_service_zones();
        let (sled1, zone1) = zones.next().expect("example has zones");
        let (sled2, zone2) = zones.next().expect("example has 2+ zones");

        // Verify that a zone that failed to start is reported.
        let mut collection = example.collection.clone();
        edit_reconciliation(&mut collection, sled1, |reconciliation| {
            *reconciliation
                .zones
                .get_mut(&zone1.id)
                .expect("zone was reconciled") =
                ConfigReconcilerInventoryResult::Err {
                    message: String::from("failed to start zone"),
                };
        });
        assert_eq!(
            check_zones_inventory(&blueprint, &collection),
            [ControlPlaneRisk::ZoneDeploymentsFailed]
        );

        // Verify that a zone that is missing and a zone that failed to start
        // are both reported.
        edit_reconciliation(&mut collection, sled2, |reconciliation| {
            reconciliation.zones.remove(&zone2.id);
        });
        assert_eq!(
            check_zones_inventory(&blueprint, &collection),
            [
                ControlPlaneRisk::ZoneDeploymentsPending,
                ControlPlaneRisk::ZoneDeploymentsFailed
            ]
        );

        // Verify that a zone running a different image than the blueprint
        // specifies is not reported.  This is expected during an upgrade.
        let mut collection = example.collection.clone();
        edit_reconciliation(&mut collection, sled1, |reconciliation| {
            reconciliation
                .last_reconciled_config
                .zones
                .get_mut(zone1.id)
                .expect("zone was reconciled")
                .image_source = OmicronZoneImageSource::Artifact {
                hash: ArtifactHash([0; 32]),
            };
        });
        assert_eq!(check_zones_inventory(&blueprint, &collection), []);

        logctx.cleanup_successful();
    }

    /// Modifies the inventory's record of the last reconciliation on the given
    /// sled
    fn edit_reconciliation(
        collection: &mut Collection,
        sled_id: SledUuid,
        edit: impl FnOnce(&mut ConfigReconcilerInventory),
    ) {
        let mut sled_agent = collection
            .sled_agents
            .get_mut(sled_id)
            .expect("sled is in inventory");
        let reconciliation = sled_agent
            .last_reconciliation
            .as_mut()
            .expect("sled has reconciled its config");
        edit(reconciliation);
    }

    // Services that lack redundancy are reported once per kind of zone.
    #[test]
    fn test_check_services() {
        let logctx = dev::test_setup_log("test_check_services");
        // Use an example system that has every kind of zone, so that it has
        // the usual redundancy for each service that we check.
        let (example, blueprint) =
            ExampleSystemBuilder::new(&logctx.log, "test_check_services")
                .all_zone_types()
                .expect("configured example system")
                .build();
        let targets = ZoneSafetyTargets::from(&example.input);

        // An empty inventory has no reports from CockroachDB, NTP, or DNS.  The
        // example system has several zones of each of these kinds, but each
        // kind should be reported only once.
        let empty = CollectionBuilder::new("test").build();
        let risks = check_services(&blueprint, &empty, &targets);
        let kinds: BTreeSet<_> = risks
            .iter()
            .map(|risk| match risk {
                ControlPlaneRisk::ServiceLacksRedundancy(reason) => {
                    reason.zone_kind()
                }
                other => panic!("unexpected risk: {other:?}"),
            })
            .collect();
        let expected_kinds = BTreeSet::from([
            ZoneKind::BoundaryNtp,
            ZoneKind::CockroachDb,
            ZoneKind::InternalDns,
        ]);
        assert_eq!(kinds, expected_kinds);
        assert_eq!(risks.len(), kinds.len());

        // Verify that no problems are reported when every service is healthy.
        // The example system's inventory reports healthy status for all of
        // these services.
        assert_eq!(
            check_services(&blueprint, &example.collection, &targets),
            []
        );

        logctx.cleanup_successful();
    }

    /// Walks through recovery from an expungement in a simulated system, using
    /// the real planner
    ///
    /// `expunge` is a helper provided by the caller to expunge something in the
    /// simulated system.  It returns the risk that we expect the expunge
    /// precheck should report, both immediately and until the planner has
    /// finished responding to the expungement.  The check should report that
    /// the planner hasn't accounted for the expungement, then that recovery is
    /// in progress, and finally that recovery is complete.
    fn check_recovery(
        test_name: &str,
        expunge: impl FnOnce(
            &mut ReconfiguratorCliTestState,
            &Blueprint,
        ) -> ControlPlaneRisk,
    ) {
        let logctx = dev::test_setup_log(test_name);
        let mut sim = ReconfiguratorCliTestState::new(test_name, &logctx.log);

        // Use enough sleds that the planner can actually do all the
        // replacements that we need.
        sim.load_example_customized(|builder| Ok(builder.nsleds(5)))
            .expect("loaded example system");

        // Before anything is expunged, the system should settle into a state
        // where the check passes.
        let blueprint = sim_recover(&mut sim);
        assert_eq!(sim_risks(&sim), []);

        // Record how many zones of each kind we had before expunging anything.
        // Later we'll verify that this number didn't change.
        let replaceable_zone_counts_before =
            replaceable_zone_counts(&blueprint);

        // Invoke the caller's helper to expunge something and record the risk
        // that they expect to find after that.
        let expected_risk = expunge(&mut sim, &blueprint);

        // Until the planner runs again, we should find exactly one kind of
        // problem: some expunged components are in-use -- i.e., the planner has
        // not yet accounted for the expungement.
        let risks = sim_risks(&sim);
        assert!(risks.contains(&expected_risk), "{risks:#?}");
        assert!(risks.iter().all(expunged_component_in_use), "{risks:#?}");

        // Once the planner runs, no expunged components should be in-use any
        // more.  But the planner's changes have not yet been deployed.  The
        // check should report some issues, but they shouldn't be that any
        // expunged component is in use.
        sim.run_planner().expect("planning succeeded");
        let risks = sim_risks(&sim);
        assert!(!risks.is_empty());
        assert!(!risks.iter().any(expunged_component_in_use), "{risks:#?}");

        // Eventually, the system recovers and the check passes again.  The
        // counts of zones for each kind should be the same as when we started.
        let blueprint = sim_recover(&mut sim);
        assert_eq!(sim_risks(&sim), []);
        assert_eq!(
            replaceable_zone_counts(&blueprint),
            replaceable_zone_counts_before
        );

        logctx.cleanup_successful();
    }

    /// Returns whether the given risk means that some expunged component is
    /// in-use.
    fn expunged_component_in_use(risk: &ControlPlaneRisk) -> bool {
        matches!(
            risk,
            ControlPlaneRisk::ExpungedSledInUse { .. }
                | ControlPlaneRisk::ExpungedDiskInUse { .. }
        )
    }

    /// In the simulated environment, repeatedly "deploys" the latest blueprint,
    /// collects inventory, and runs the planner until the control plane check
    /// passes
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
            last_risks = sim_risks(sim);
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
                | ZoneKind::OtelCollector
                | ZoneKind::Oximeter => true,
            };
            if replaceable {
                *counts.entry(kind).or_default() += 1;
            }
        }
        counts
    }

    /// Runs the control plane check against the simulated system, using the
    /// latest blueprint and the latest inventory collection
    ///
    /// The latest blueprint must have been made by the planner.
    fn sim_risks(sim: &ReconfiguratorCliTestState) -> Vec<ControlPlaneRisk> {
        let blueprint = sim
            .blueprint(BlueprintId::Latest)
            .expect("latest blueprint")
            .clone();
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
            blueprint,
            report,
            in_service,
            inventory: Arc::new(inventory),
            targets: ZoneSafetyTargets::from(&input),
        }
        .to_risks()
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
                ControlPlaneRisk::ExpungedSledInUse { sled_id }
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
                ControlPlaneRisk::ExpungedDiskInUse { sled_id, disk_id }
            },
        );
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
            ControlPlaneRiskDiscriminants::ExpungedSledInUse => {
                vec![ControlPlaneRisk::ExpungedSledInUse { sled_id }]
            }
            ControlPlaneRiskDiscriminants::ExpungedDiskInUse => {
                vec![ControlPlaneRisk::ExpungedDiskInUse {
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
                PrecheckError::Other(Error::insufficient_capacity(
                    "external message that should be shown",
                    "internal message that should not be shown",
                )),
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
