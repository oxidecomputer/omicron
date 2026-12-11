// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Types representing a report on a planning run that produced a blueprint.

use super::ArtifactHash;
use super::BlueprintZoneConfig;
use super::BlueprintZoneImageSource;
use super::CockroachDbPreserveDowngrade;
use super::PendingMgsUpdates;
use super::PlannerConfig;
use crate::deployment::BlueprintSledUpdateDispositionKind;
use crate::deployment::MgsUpdateComponent;
use crate::inventory::CabooseVersionError;
use crate::inventory::CabooseWhich;

use crate::deployment::OperatorStatus;
use crate::deployment::OperatorStatusDescription;
use crate::deployment::QuiesceInfo;
use crate::deployment::SledEvacuationProgress;
use crate::deployment::UpdateWait;
use crate::internal_api::views::QuiesceState;
use daft::Diffable;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use indent_write::fmt::IndentWriter;
use itertools::Itertools;
use omicron_common::policy::BOUNDARY_NTP_REDUNDANCY;
use omicron_common::policy::COCKROACHDB_REDUNDANCY;
use omicron_common::policy::INTERNAL_DNS_REDUNDANCY;
use omicron_generation_kinds::NexusGeneration;
use omicron_generation_kinds::SledConfigGeneration;
use omicron_generation_kinds::TargetReleaseGeneration;
use omicron_uuid_kinds::MupdateOverrideUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolUuid;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use sled_agent_types::disk::M2Slot;
use sled_agent_types::inventory::ZoneKind;
use sled_hardware_types::BaseboardId;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::fmt::Write;
use std::num::NonZeroUsize;
use std::sync::Arc;
use thiserror::Error;

/// A full blueprint planning report. Other than the blueprint ID, each
/// field corresponds to a step in the update planner, i.e., a subroutine
/// of `omicron_nexus::reconfigurator::planning::Planner::do_plan`.
///
/// The intent of a planning report is to capture information useful to an
/// operator or developer about the planning process itself, especially if
/// it has become "stuck" (unable to proceed with an update). It is *not* a
/// summary of the plan (blueprint), but rather a description of non-fatal
/// conditions the planner is waiting on, unexpected or invalid
/// configurations encountered during planning, etc. The planner may make
/// internal decisions based on the step reports; the intent is that an
/// operator may make administrative decisions based on the full report.
///
/// Only successful planning runs are currently covered by this report.
/// Failures to plan (i.e., to generate a valid blueprint) are represented
/// by `nexus-reconfigurator-planning::blueprint_builder::Error`.
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
#[must_use = "an unread report is not actionable"]
pub struct PlanningReport {
    /// The configuration in effect for this planning run.
    pub planner_config: PlannerConfig,

    // Step reports.
    pub expunge: PlanningExpungeStepReport,
    pub decommission: PlanningDecommissionStepReport,
    pub noop_image_source: PlanningNoopImageSourceStepReport,
    pub mgs_updates: PlanningMgsUpdatesStepReport,
    pub add: PlanningAddStepReport,
    pub zone_updates: PlanningZoneUpdatesStepReport,
    pub nexus_generation_bump: PlanningNexusGenerationBumpReport,
    pub cockroachdb_settings: PlanningCockroachdbSettingsStepReport,
    pub measurement_updates: PlanningMeasurementUpdatesStepReport,
}

impl PlanningReport {
    pub fn new() -> Self {
        Self {
            planner_config: PlannerConfig::default(),
            expunge: PlanningExpungeStepReport::new(),
            decommission: PlanningDecommissionStepReport::new(),
            noop_image_source: PlanningNoopImageSourceStepReport::new(),
            mgs_updates: PlanningMgsUpdatesStepReport::new(),
            add: PlanningAddStepReport::new(),
            zone_updates: PlanningZoneUpdatesStepReport::new(),
            nexus_generation_bump: PlanningNexusGenerationBumpReport::new(),
            cockroachdb_settings: PlanningCockroachdbSettingsStepReport::new(),
            measurement_updates: PlanningMeasurementUpdatesStepReport::new(),
        }
    }

    /// Returns true if there's nothing meaningful to print out about this
    /// report
    pub fn is_empty(&self) -> bool {
        // `has_changes()` does almost the same thing as this function, but
        // ignores `cockroachdb_settings`.  Unlike that function, we care about
        // that field here.
        !self.has_changes() && self.cockroachdb_settings.is_empty()
    }

    /// Returns whether the report reflects that the planner either has made
    /// changes to the system or wants to make changes to the system but can't
    ///
    /// Changes to the CockroachDB setting are explicitly ignored here because
    /// we can't tell from the report alone whether the setting is actually
    /// causing a change.  This isn't a big deal since this setting is only used
    /// for CockroachDB major version updates, which we do not currently do.
    pub fn has_changes(&self) -> bool {
        // The exhaustive match catches newly-added fields that require an
        // update to this function.
        let Self {
            planner_config: _,
            expunge,
            decommission,
            noop_image_source,
            mgs_updates,
            add,
            zone_updates,
            nexus_generation_bump,
            // cockroachdb_settings is explicitly left out of this because it's
            // non-empty even when its value doesn't reflect a change from the
            // previous blueprint.
            cockroachdb_settings: _,
            measurement_updates,
        } = self;

        !(expunge.is_empty()
            && decommission.is_empty()
            && noop_image_source.is_empty()
            && mgs_updates.is_empty()
            && add.is_empty()
            && zone_updates.is_empty()
            && nexus_generation_bump.is_empty()
            // This is equivalent to empty i.e. nothing more to do
            && measurement_updates.all_sleds_updated())
    }
}

impl fmt::Display for PlanningReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        // This generic printer cannot know the specific quiesce status, so the
        // output here will not reflect the details of any pending handoff.
        let OperatorStatusDescription { summary, support_details } =
            self.operator_status(QuiesceInfo::Unknown).describe();
        writeln!(f, "operator status: summary: {summary}")?;
        if let Some(support_details) = support_details {
            writeln!(f, "operator status: support details: {support_details}")?;
        }

        if self.is_empty() {
            writeln!(f, "empty planning report")?;
        } else {
            let Self {
                planner_config,
                expunge,
                decommission,
                noop_image_source,
                mgs_updates,
                add,
                zone_updates,
                nexus_generation_bump,
                cockroachdb_settings,
                measurement_updates,
            } = self;
            writeln!(f, "planning report:")?;
            if *planner_config != PlannerConfig::default() {
                writeln!(f, "planner config:\n{}", planner_config.display())?;
            }
            expunge.fmt(f)?;
            decommission.fmt(f)?;
            noop_image_source.fmt(f)?;
            mgs_updates.fmt(f)?;
            add.fmt(f)?;
            zone_updates.fmt(f)?;
            nexus_generation_bump.fmt(f)?;
            cockroachdb_settings.fmt(f)?;
            measurement_updates.fmt(f)?;
        }
        Ok(())
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningExpungeStepReport {
    /// Expunged disks not present in the parent blueprint.
    pub orphan_disks: BTreeMap<SledUuid, PhysicalDiskUuid>,
}

impl PlanningExpungeStepReport {
    pub fn new() -> Self {
        Self { orphan_disks: BTreeMap::new() }
    }

    pub fn is_empty(&self) -> bool {
        self.orphan_disks.is_empty()
    }
}

impl fmt::Display for PlanningExpungeStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self { orphan_disks } = self;
        if !orphan_disks.is_empty() {
            writeln!(
                f,
                "* planning input contained expunged disks \
                   not present in parent blueprint:",
            )?;
            for (sled, disk) in orphan_disks.iter() {
                writeln!(f, "  * sled {sled}, disk {disk}",)?;
            }
        }
        Ok(())
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningDecommissionStepReport {
    /// Decommissioned sleds that unexpectedly appeared as commissioned.
    pub zombie_sleds: Vec<SledUuid>,
}

impl PlanningDecommissionStepReport {
    pub fn new() -> Self {
        Self { zombie_sleds: Vec::new() }
    }

    pub fn is_empty(&self) -> bool {
        self.zombie_sleds.is_empty()
    }
}

impl fmt::Display for PlanningDecommissionStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self { zombie_sleds } = self;
        if !zombie_sleds.is_empty() {
            let (n, s) = plural_vec(zombie_sleds);
            writeln!(
                f,
                "* {n} decommissioned sled{s} returned by `SledFilter::Commissioned`: {}",
                zombie_sleds
                    .iter()
                    .map(|sled_id| format!("{sled_id}"))
                    .collect::<Vec<String>>()
                    .join(", ")
            )?;
        }
        Ok(())
    }
}

/// How many of the total install-dataset zones and/or host phase 2 slots were
/// noop-converted to use the artifact store on a particular sled.
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningNoopImageSourceConverted {
    pub num_eligible: usize,
    pub num_dataset: usize,
    pub host_phase_2_slot_a_eligible: bool,
    pub host_phase_2_slot_b_eligible: bool,
    pub measurement_eligible: bool,
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningNoopImageSourceStepReport {
    pub no_target_release: bool,
    // Make these maps and sets small to avoid bloating the size of generated
    // test data.
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub skipped_sled_zones:
        BTreeMap<SledUuid, PlanningNoopImageSourceSkipSledZonesReason>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub skipped_sled_host_phase_2:
        BTreeMap<SledUuid, PlanningNoopImageSourceSkipSledHostPhase2Reason>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sled_zones_all_already_artifact: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sled_host_phase_2_both_already_artifact: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sled_measurements_already_artifact: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub skipped_zones:
        BTreeMap<OmicronZoneUuid, PlanningNoopImageSourceSkipZoneReason>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub skipped_sled_measurements:
        BTreeMap<SledUuid, PlanningNoopImageSourceSkipSledMeasurementsReason>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub converted: BTreeMap<SledUuid, PlanningNoopImageSourceConverted>,
}

impl PlanningNoopImageSourceStepReport {
    pub fn new() -> Self {
        Self {
            no_target_release: false,
            skipped_sled_zones: BTreeMap::new(),
            sled_zones_all_already_artifact: BTreeSet::new(),
            skipped_sled_host_phase_2: BTreeMap::new(),
            sled_host_phase_2_both_already_artifact: BTreeSet::new(),
            sled_measurements_already_artifact: BTreeSet::new(),
            skipped_zones: BTreeMap::new(),
            skipped_sled_measurements: BTreeMap::new(),
            converted: BTreeMap::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        !self.no_target_release
            && self.skipped_sled_zones.is_empty()
            && self.skipped_sled_host_phase_2.is_empty()
            && self.skipped_zones.is_empty()
            && self.skipped_sled_measurements.is_empty()
            && self.converted.is_empty()
    }

    pub fn sled_zones_all_already_artifact(&mut self, sled_id: SledUuid) {
        self.sled_zones_all_already_artifact.insert(sled_id);
    }

    pub fn sled_host_phase_2_both_already_artifact(
        &mut self,
        sled_id: SledUuid,
    ) {
        self.sled_host_phase_2_both_already_artifact.insert(sled_id);
    }

    pub fn sled_measurements_already_artifact(&mut self, sled_id: SledUuid) {
        self.sled_measurements_already_artifact.insert(sled_id);
    }

    pub fn converted(
        &mut self,
        sled_id: SledUuid,
        num_eligible: usize,
        num_dataset: usize,
        host_phase_2_slot_a_eligible: bool,
        host_phase_2_slot_b_eligible: bool,
        measurement_eligible: bool,
    ) {
        self.converted.insert(
            sled_id,
            PlanningNoopImageSourceConverted {
                num_eligible,
                num_dataset,
                host_phase_2_slot_a_eligible,
                host_phase_2_slot_b_eligible,
                measurement_eligible,
            },
        );
    }
}

impl fmt::Display for PlanningNoopImageSourceStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self {
            no_target_release,
            skipped_sled_zones,
            skipped_sled_host_phase_2,
            // We track the sleds that are all already artifact, but don't
            // display them in the report because that's the steady state of the
            // system.
            sled_zones_all_already_artifact: _,
            sled_host_phase_2_both_already_artifact: _,
            sled_measurements_already_artifact: _,
            skipped_zones: _,
            converted,
            skipped_sled_measurements,
        } = self;

        if *no_target_release {
            return writeln!(
                f,
                "* skipping noop image source check for all sleds (no current TUF repo)",
            );
        }

        for (sled_id, reason) in skipped_sled_zones.iter() {
            writeln!(
                f,
                "* skipping noop zone image source check on sled {sled_id}: {reason}"
            )?;
        }
        for (sled_id, reason) in skipped_sled_host_phase_2.iter() {
            writeln!(
                f,
                "* skipping noop host phase 2 desired contents check on sled {sled_id}: {reason}"
            )?;
        }
        for (sled_id, reason) in skipped_sled_measurements.iter() {
            writeln!(
                f,
                "* skipping noop measurement desired contents check on sled {sled_id}: {reason}"
            )?;
        }
        for (
            sled_id,
            PlanningNoopImageSourceConverted {
                num_eligible,
                num_dataset,
                host_phase_2_slot_a_eligible,
                host_phase_2_slot_b_eligible,
                measurement_eligible,
            },
        ) in converted.iter()
        {
            if *num_eligible > 0 && *num_dataset > 0 {
                writeln!(
                    f,
                    "* noop converting {num_eligible}/{num_dataset} install-dataset zones \
                       to artifact store on sled {sled_id}",
                )?;
            }
            if *host_phase_2_slot_a_eligible {
                writeln!(
                    f,
                    "* noop converting host phase 2 slot A to Artifact on sled {sled_id}"
                )?;
            }
            if *host_phase_2_slot_b_eligible {
                writeln!(
                    f,
                    "* noop converting host phase 2 slot B to Artifact on sled {sled_id}"
                )?;
            }
            if *measurement_eligible {
                writeln!(
                    f,
                    "* noop converting current measurements to Artifact on sled {sled_id}"
                )?;
            }
        }

        Ok(())
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum PlanningNoopImageSourceSkipSledZonesReason {
    SledNotInInventory,
    ErrorRetrievingZoneManifest { error: String },
    RemoveMupdateOverride { id: MupdateOverrideUuid },
}

impl fmt::Display for PlanningNoopImageSourceSkipSledZonesReason {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::SledNotInInventory => {
                write!(f, "sled not present in latest inventory collection")
            }
            Self::ErrorRetrievingZoneManifest { error } => {
                write!(
                    f,
                    "sled-agent encountered error retrieving zone manifest \
                     (this is abnormal): {error}"
                )
            }
            Self::RemoveMupdateOverride { id } => {
                write!(
                    f,
                    "blueprint has get_remove_mupdate_override set for sled: {id}",
                )
            }
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum PlanningNoopImageSourceSkipSledHostPhase2Reason {
    SledNotInInventory,
}

impl fmt::Display for PlanningNoopImageSourceSkipSledHostPhase2Reason {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::SledNotInInventory => {
                write!(f, "sled not present in latest inventory collection")
            }
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum PlanningNoopImageSourceSkipSledMeasurementsReason {
    BothSlotsAlreadyArtifact,
    SledNotInInventory,
}

impl fmt::Display for PlanningNoopImageSourceSkipSledMeasurementsReason {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::BothSlotsAlreadyArtifact => {
                write!(f, "both measurement sets are already from artifacts")
            }
            Self::SledNotInInventory => {
                write!(f, "sled not present in latest inventory collection")
            }
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum PlanningNoopImageSourceSkipZoneReason {
    ZoneNotInManifest {
        zone_kind: String,
        file_name: String,
    },
    InvalidArtifact {
        zone_kind: String,
        file_name: String,
        error: String,
    },
    ArtifactNotInRepo {
        artifact_hash: ArtifactHash,
        zone_kind: String,
        file_name: String,
    },
}

impl fmt::Display for PlanningNoopImageSourceSkipZoneReason {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::ZoneNotInManifest { file_name, .. } => {
                write!(f, "artifact not found in zone manifest: {file_name}")
            }
            Self::InvalidArtifact { error, .. } => {
                write!(
                    f,
                    "zone manifest inventory indicated install dataset artifact \
                     is invalid, not using artifact (this is abnormal): {error}"
                )
            }
            Self::ArtifactNotInRepo { .. } => {
                write!(f, "install dataset artifact hash not found in TUF repo")
            }
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
pub struct PlanningMupdateOverrideStepReport {
    pub override_ids: BTreeMap<SledUuid, MupdateOverrideUuid>,
}

impl PlanningMupdateOverrideStepReport {
    pub fn new() -> Self {
        Self { override_ids: BTreeMap::new() }
    }
}

/// Describes the reason why an SP component failed to update
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum FailedMgsUpdateReason {
    /// There was a failed attempt to plan a Host OS update
    #[error("failed to plan a Host OS update")]
    HostOs(#[from] FailedHostOsUpdateReason),
    /// There was a failed attempt to plan an RoT update
    #[error("failed to plan an RoT update")]
    Rot(#[from] FailedRotUpdateReason),
    /// There was a failed attempt to plan an RoT bootloader update
    #[error("failed to plan an RoT bootloader update")]
    RotBootloader(#[from] FailedRotBootloaderUpdateReason),
    /// There was a failed attempt to plan an SP update
    #[error("failed to plan an SP update")]
    Sp(#[from] FailedSpUpdateReason),
    /// An update to the given component could be scheduled, but we're waiting
    /// for the sled to evacuate
    #[error("cannot update {component} until sled is evacuated")]
    WaitingOnSledEvacuation {
        sled_id: SledUuid,
        component: MgsUpdateComponent,
        #[source]
        details: WaitingOnSledEvacuationDetails,
    },
}

/// Describes the reason why an RoT bootloader failed to update
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum FailedRotBootloaderUpdateReason {
    /// The version in one of the component's cabooses could not be determined
    #[error(transparent)]
    Caboose(#[from] CabooseVersionError),
    /// The component's corresponding SP was not found in the inventory
    #[error("corresponding SP is not in inventory")]
    SpNotInInventory,
    /// The artifact that the component ought to be running could not be
    /// chosen from the TUF repo
    #[error(transparent)]
    TargetArtifact(#[from] TargetArtifactError),
}

impl FailedRotBootloaderUpdateReason {
    /// Returns what an automated update is waiting for, if this failure means
    /// that it's waiting for something specific
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        match self {
            FailedRotBootloaderUpdateReason::Caboose(_)
            | FailedRotBootloaderUpdateReason::SpNotInInventory
            | FailedRotBootloaderUpdateReason::TargetArtifact(_) => None,
        }
    }
}

/// Describes the reason why an RoT failed to update
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum FailedRotUpdateReason {
    /// The version in one of the component's cabooses could not be determined
    #[error(transparent)]
    Caboose(#[from] CabooseVersionError),
    /// RoT state was not found in inventory
    #[error("rot state is not in inventory")]
    RotStateNotInInventory,
    /// The component's corresponding SP was not found in the inventory
    #[error("corresponding SP is not in inventory")]
    SpNotInInventory,
    /// The artifact that the component ought to be running could not be
    /// chosen from the TUF repo
    #[error(transparent)]
    TargetArtifact(#[from] TargetArtifactError),
}

impl FailedRotUpdateReason {
    /// Returns what an automated update is waiting for, if this failure means
    /// that it's waiting for something specific
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        match self {
            FailedRotUpdateReason::Caboose(_)
            | FailedRotUpdateReason::RotStateNotInInventory
            | FailedRotUpdateReason::SpNotInInventory
            | FailedRotUpdateReason::TargetArtifact(_) => None,
        }
    }
}

/// Describes the reason why an SP failed to update
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum FailedSpUpdateReason {
    /// The version in one of the component's cabooses could not be determined
    #[error(transparent)]
    Caboose(#[from] CabooseVersionError),
    /// The component's corresponding SP was not found in the inventory
    #[error("corresponding SP is not in inventory")]
    SpNotInInventory,
    /// The artifact that the component ought to be running could not be
    /// chosen from the TUF repo
    #[error(transparent)]
    TargetArtifact(#[from] TargetArtifactError),
    /// The component's corresponding sled contains zones that are unsafe to
    /// shut down
    #[error("sled contains zones that are unsafe to shut down: {0}")]
    UnsafeZoneFound(UnsafeZones),
}

impl FailedSpUpdateReason {
    /// Returns what an automated update is waiting for, if this failure means
    /// that it's waiting for something specific
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        match self {
            FailedSpUpdateReason::UnsafeZoneFound(zones) => {
                Some(zones.to_update_wait())
            }
            FailedSpUpdateReason::Caboose(_)
            | FailedSpUpdateReason::SpNotInInventory
            | FailedSpUpdateReason::TargetArtifact(_) => None,
        }
    }
}

/// Describes the reason why the artifact that an SP, RoT, or RoT bootloader
/// ought to be running could not be chosen from a TUF repo
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum TargetArtifactError {
    /// The caboose used to choose the artifact was missing a value for "sign"
    #[error("caboose for {0:?} is missing sign")]
    CabooseMissingSign(CabooseWhich),
    /// No artifact with the required conditions for the component was found
    #[error("no artifact matching {0} was found")]
    NoMatchingArtifactFound(String),
    /// Too many artifacts with the required conditions for the component were
    /// found
    #[error("too many artifacts matching {0} were found")]
    TooManyMatchingArtifacts(String),
}

/// Zones on one sled that are unsafe to shut down, with the reason for each
#[derive(
    Clone,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    JsonSchema,
)]
#[serde(transparent)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct UnsafeZones(BTreeMap<OmicronZoneUuid, ZoneUnsafeToShutdown>);

impl UnsafeZones {
    pub fn new(zones: BTreeMap<OmicronZoneUuid, ZoneUnsafeToShutdown>) -> Self {
        UnsafeZones(zones)
    }

    /// Returns the zones that are unsafe to shut down, with the reason for each
    pub fn zones(&self) -> &BTreeMap<OmicronZoneUuid, ZoneUnsafeToShutdown> {
        &self.0
    }

    /// Returns what an automated update is waiting for because of these zones
    ///
    /// The update is waiting for the services provided by these zones to
    /// recover.
    pub fn to_update_wait(&self) -> UpdateWait {
        UpdateWait::for_service_recovery(
            self.0.values().map(ZoneUnsafeToShutdown::zone_kind),
        )
    }
}

impl fmt::Display for UnsafeZones {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut prefix = "";
        for (zone_id, reason) in &self.0 {
            write!(f, "{prefix}{zone_id}: {reason}")?;
            prefix = ", ";
        }
        Ok(())
    }
}

/// Describes the reason why a Host OS failed to update
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum FailedHostOsUpdateReason {
    /// The active host phase 1 slot does not match the boot disk
    #[error("active phase 1 slot {0:?} does not match boot disk")]
    ActiveHostPhase1SlotBootDiskMismatch(M2Slot),
    /// The active host phase 1 hash was not found in inventory
    #[error("active host phase 1 hash for slot {0:?} is not in inventory")]
    ActiveHostPhase1HashNotInInventory(M2Slot),
    /// The active host phase 1 slot was not found in inventory
    #[error("active host phase 1 slot is not in inventory")]
    ActiveHostPhase1SlotNotInInventory,
    /// The inactive host phase 1 hash was not found in inventory
    #[error("inactive host phase 1 hash for slot {0:?} is not in inventory")]
    InactiveHostPhase1HashNotInInventory(M2Slot),
    /// Last reconciliation details were not found in inventory
    #[error("sled agent last reconciliation is not in inventory")]
    LastReconciliationNotInInventory,
    /// Sled agent info was not found in inventory
    #[error("sled agent info is not in inventory")]
    SledAgentInfoNotInInventory,
    /// The component's corresponding SP was not found in the inventory
    #[error("corresponding SP is not in inventory")]
    SpNotInInventory,
    /// The host OS artifacts that the sled ought to be running could not be
    /// chosen from the TUF repo
    #[error(transparent)]
    TargetArtifact(#[from] HostOsTargetArtifactError),
    /// The sled agent reported an error determining the boot disk
    #[error("sled agent was unable to determine the boot disk: {0:?}")]
    UnableToDetermineBootDisk(String),
    /// The sled agent reported an error retrieving boot disk phase 2 image
    /// details
    #[error("sled agent was unable to retrieve boot disk phase 2 image: {0:?}")]
    UnableToRetrieveBootDiskPhase2Image(String),
    /// The component's corresponding sled contains zones that are unsafe to
    /// shut down
    #[error("sled contains zones that are unsafe to shut down: {0}")]
    UnsafeZoneFound(UnsafeZones),
}

impl FailedHostOsUpdateReason {
    /// Returns what an automated update is waiting for, if this failure means
    /// that it's waiting for something specific
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        match self {
            FailedHostOsUpdateReason::UnsafeZoneFound(zones) => {
                Some(zones.to_update_wait())
            }
            FailedHostOsUpdateReason::ActiveHostPhase1SlotBootDiskMismatch(
                _,
            )
            | FailedHostOsUpdateReason::ActiveHostPhase1HashNotInInventory(_)
            | FailedHostOsUpdateReason::ActiveHostPhase1SlotNotInInventory
            | FailedHostOsUpdateReason::InactiveHostPhase1HashNotInInventory(
                _,
            )
            | FailedHostOsUpdateReason::LastReconciliationNotInInventory
            | FailedHostOsUpdateReason::SledAgentInfoNotInInventory
            | FailedHostOsUpdateReason::SpNotInInventory
            | FailedHostOsUpdateReason::TargetArtifact(_)
            | FailedHostOsUpdateReason::UnableToDetermineBootDisk(_)
            | FailedHostOsUpdateReason::UnableToRetrieveBootDiskPhase2Image(
                _,
            ) => None,
        }
    }
}

/// Describes the reason why the host OS artifacts that a sled ought to be
/// running could not be chosen from a TUF repo
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum HostOsTargetArtifactError {
    /// No artifacts with the required conditions for the component were found
    #[error("no matching artifacts for phase 1 or 2 were found")]
    NoMatchingArtifactsFound,
    /// No artifact with the required conditions for phase 1 was found
    #[error("no matching artifact for phase 1 was found")]
    NoMatchingPhase1ArtifactFound,
    /// No artifact with the required conditions for phase 2 was found
    #[error("no matching artifact for phase 2 was found")]
    NoMatchingPhase2ArtifactFound,
    /// Too many artifacts with the required conditions for the component were
    /// found
    #[error("too many matching artifacts were found")]
    TooManyMatchingArtifacts,
    /// The sled model could not be determined
    #[error("unable to determine the sled model {0:?}")]
    UnableToDetermineSledModel(String),
}

/// Describes the details of what we're waiting on when a sled is being
/// evacuated
#[derive(
    Error,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    Diffable,
    PartialOrd,
    JsonSchema,
    Ord,
    Clone,
)]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
#[cfg_attr(
    test,
    derive(strum::EnumDiscriminants),
    strum_discriminants(derive(strum::EnumIter))
)]
pub enum WaitingOnSledEvacuationDetails {
    #[error("sled is missing from inventory")]
    MissingFromInventory,
    #[error("ledgered sled config is not available from inventory")]
    MissingLedgeredSledConfig,
    #[error(
        "waiting for ledgered sled config generation to be {desired} \
         (currently {current})"
    )]
    WaitingForSledConfigGeneration {
        desired: SledConfigGeneration,
        current: SledConfigGeneration,
    },
    #[error("instance manager has not received its config")]
    InstanceManagerNoConfig,
    #[error("instance manager is still available")]
    InstanceManagerAvailable,
    #[error("instance manager still has {num_registered_vmms} registered VMMs")]
    InstanceManagerRegisteredVmms { num_registered_vmms: NonZeroUsize },
}

#[derive(
    Clone,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Diffable,
    JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct BlockedMgsUpdate {
    /// id of the baseboard that we attempted to update
    pub baseboard_id: Arc<BaseboardId>,
    /// reason why the update failed
    pub reason: FailedMgsUpdateReason,
}

impl BlockedMgsUpdate {
    /// Returns what an automated update is waiting for, if this blocked update
    /// means that it's waiting for something specific
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        match &self.reason {
            FailedMgsUpdateReason::WaitingOnSledEvacuation {
                sled_id,
                component: _,
                details,
            } => Some(UpdateWait::SledEvacuation {
                sled_id: *sled_id,
                baseboard_id: (*self.baseboard_id).clone(),
                progress: SledEvacuationProgress::Waiting(details.clone()),
            }),
            FailedMgsUpdateReason::HostOs(reason) => {
                reason.indicates_update_waiting()
            }
            FailedMgsUpdateReason::Rot(reason) => {
                reason.indicates_update_waiting()
            }
            FailedMgsUpdateReason::RotBootloader(reason) => {
                reason.indicates_update_waiting()
            }
            FailedMgsUpdateReason::Sp(reason) => {
                reason.indicates_update_waiting()
            }
        }
    }
}

impl IdOrdItem for BlockedMgsUpdate {
    type Key<'a> = &'a BaseboardId;
    fn key(&self) -> Self::Key<'_> {
        &*self.baseboard_id
    }
    id_upcast!();
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum PlanningMeasurementUpdatesStepReport {
    Modified { count: usize },
    BlockedAddUpdate,
    EmptyMeasurements,
    NoSledAgentInInventory { sled_id: SledUuid },
    NoSledConfig { sled_id: SledUuid },
    StillInstallDataset { sled_id: SledUuid },
    WaitingOnInventory,
    MatchesInventory,
}

impl PlanningMeasurementUpdatesStepReport {
    pub fn new() -> Self {
        PlanningMeasurementUpdatesStepReport::Modified { count: 0 }
    }

    pub fn all_sleds_updated(&self) -> bool {
        match self {
            // This is only returned once we have checked that our planned
            // measurements match our inventory
            PlanningMeasurementUpdatesStepReport::MatchesInventory => true,
            _ => false,
        }
    }
}

impl fmt::Display for PlanningMeasurementUpdatesStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        // Skip displaying anything if there's nothing to do
        if !self.all_sleds_updated() {
            writeln!(f, "Measurement updates:")?;
            match self {
                PlanningMeasurementUpdatesStepReport::BlockedAddUpdate => {
                    writeln!(f, "Waiting on zone add/update blockers")?;
                }
                PlanningMeasurementUpdatesStepReport::Modified { count } => {
                    writeln!(f, "{count} modifications")?;
                }
                PlanningMeasurementUpdatesStepReport::EmptyMeasurements => {
                    writeln!(
                        f,
                        "attempted to plan with a empty measurement set"
                    )?;
                }
                PlanningMeasurementUpdatesStepReport::NoSledAgentInInventory { sled_id }=> {
                    writeln!(
                        f,
                        "missing sled agent inventory for sled {sled_id}")?;
                }
                PlanningMeasurementUpdatesStepReport::NoSledConfig { sled_id } => {
                    writeln!(
                        f,
                        "No reconciled sled config for sled {sled_id}")?;
                }
                PlanningMeasurementUpdatesStepReport::StillInstallDataset { sled_id } => {
                    writeln!(
                        f,
                        "Sled {sled_id} still using install dataset measurements")?;
                }
                PlanningMeasurementUpdatesStepReport::WaitingOnInventory => {
                    writeln!(
                        f,
                        "Waiting on measurements to match in inventory")?;
                }
                PlanningMeasurementUpdatesStepReport::MatchesInventory => {
                    writeln!(
                        f,
                        "Matches inventory")?;
                }
            }
        }
        Ok(())
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningMgsUpdatesStepReport {
    /// MGS-driven updates in the blueprint that are still in progress
    pub pending_mgs_updates: PendingMgsUpdates,
    /// whether the planner processed MGS-driven updates and what it did
    pub actions: MgsUpdatesStepActions,
}

/// Describes whether the planner processed MGS-driven updates and, if so, what
/// it did
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum MgsUpdatesStepActions {
    /// the planner did not process MGS-driven updates
    ///
    /// In this case, the planner neither checked whether pending updates have
    /// finished nor planned new ones.
    Skipped {
        /// what's preventing the planner from processing MGS-driven updates
        waiting_on: MgsUpdatesWaitingOn,
    },
    /// the planner processed MGS-driven updates
    Processed {
        /// MGS-driven updates that the planner wanted to make but could not
        blocked_mgs_updates: Vec<BlockedMgsUpdate>,
        /// changes to sleds' update dispositions
        #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
        update_disposition_changes: IdOrdMap<SledUpdateDispositionChange>,
    },
}

/// Describes a change to a sled's update disposition (e.g., marking it for
/// evacuation so that it can be updated)
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct SledUpdateDispositionChange {
    /// id of the sled whose update disposition is changing
    pub sled_id: SledUuid,
    /// id of the sled's baseboard
    pub baseboard_id: Arc<BaseboardId>,
    /// the sled's new update disposition
    pub kind: BlueprintSledUpdateDispositionKind,
}

impl IdOrdItem for SledUpdateDispositionChange {
    type Key<'a> = SledUuid;
    fn key(&self) -> Self::Key<'_> {
        self.sled_id
    }
    id_upcast!();
}

/// Reasons why the planner may not process MGS-driven updates
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum MgsUpdatesWaitingOn {
    /// Waiting for all sleds to report the expected reference measurements.
    Measurements,
}

impl MgsUpdatesWaitingOn {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Measurements => "verification of reference measurements",
        }
    }
}

impl PlanningMgsUpdatesStepReport {
    /// Returns a report for a planning run that processed MGS-driven updates
    /// and found nothing to do
    ///
    /// Besides tests, this is used to construct an empty `PlanningReport`.
    pub fn new() -> Self {
        Self::processed(PendingMgsUpdates::new(), Vec::new(), IdOrdMap::new())
    }

    /// Returns a report for a planning run that processed MGS-driven updates
    pub fn processed(
        pending_mgs_updates: PendingMgsUpdates,
        blocked_mgs_updates: Vec<BlockedMgsUpdate>,
        update_disposition_changes: IdOrdMap<SledUpdateDispositionChange>,
    ) -> Self {
        Self {
            pending_mgs_updates,
            actions: MgsUpdatesStepActions::Processed {
                blocked_mgs_updates,
                update_disposition_changes,
            },
        }
    }

    /// Returns a report for a planning run that did not process MGS-driven
    /// updates because sleds do not yet report the expected measurements
    ///
    /// In this case, the planner neither checks whether pending updates have
    /// finished nor plans new ones.  `pending_mgs_updates` are the updates
    /// that were already in progress.  The blueprint carries these over from
    /// its parent, so the report should still reflect them.
    pub fn blocked_on_measurements(
        pending_mgs_updates: PendingMgsUpdates,
    ) -> Self {
        Self {
            pending_mgs_updates,
            actions: MgsUpdatesStepActions::Skipped {
                waiting_on: MgsUpdatesWaitingOn::Measurements,
            },
        }
    }

    /// Returns true if there's nothing meaningful to print out about this
    /// report
    pub fn is_empty(&self) -> bool {
        // Unlike `has_outstanding_updates()`, this function cares about
        // whether the planner skipped this step.  If it did, the report should
        // say so.
        match &self.actions {
            MgsUpdatesStepActions::Skipped { .. } => false,
            MgsUpdatesStepActions::Processed { .. } => {
                !self.has_outstanding_updates()
            }
        }
    }

    /// Returns whether this report contains any MGS-driven updates that are
    /// pending or blocked, or any sled update disposition changes
    ///
    /// This ignores whether the planner skipped this step.  A report for a
    /// skipped step may have no outstanding updates, but that does not mean
    /// that the planner has verified that all MGS-driven updates are finished.
    pub fn has_outstanding_updates(&self) -> bool {
        // The exhaustive destructuring catches newly-added fields that require
        // an update to this function.  `actions` is covered by the two helpers.
        let Self { pending_mgs_updates, actions: _ } = self;
        !pending_mgs_updates.is_empty()
            || self.has_blocked_mgs_updates()
            || self.has_update_disposition_changes()
    }

    /// Returns whether this report contains any MGS-driven updates that the
    /// planner wanted to make but could not
    ///
    /// If the planner skipped this step, this returns false.  In that case,
    /// the planner did not look for any updates to make.
    pub fn has_blocked_mgs_updates(&self) -> bool {
        // The exhaustive match catches newly-added variants and fields that
        // require an update to this function.
        match &self.actions {
            MgsUpdatesStepActions::Skipped { waiting_on: _ } => false,
            MgsUpdatesStepActions::Processed {
                blocked_mgs_updates,
                update_disposition_changes: _,
            } => !blocked_mgs_updates.is_empty(),
        }
    }

    /// Returns whether this report contains any changes to sleds' update
    /// dispositions
    ///
    /// If the planner skipped this step, this returns false.  In that case,
    /// the planner did not make any such changes.
    pub fn has_update_disposition_changes(&self) -> bool {
        // The exhaustive match catches newly-added variants and fields that
        // require an update to this function.
        match &self.actions {
            MgsUpdatesStepActions::Skipped { waiting_on: _ } => false,
            MgsUpdatesStepActions::Processed {
                blocked_mgs_updates: _,
                update_disposition_changes,
            } => !update_disposition_changes.is_empty(),
        }
    }

    /// Returns what an automated update is waiting for, if this step is
    /// waiting on anything
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        // This planning step report can indicate a lot of different things:
        //
        // - we're waiting for a sled to be evacuated for an update
        // - we're waiting for a board update (MGS-driven update) to finish
        // - we're waiting for control plane services to recover after an update
        // - we're waiting to bring a sled back into service after an update
        //
        // Some of these can be going on concurrently and we want to prioritize
        // what's most relevant to the user.  For clarity, we'll assemble the
        // full list of things we might be waiting on and then choose what's
        // most important.
        //
        // Start by looking at changes to a sled's update disposition.  These
        // reflect that the sled is either being evacuated or being brought back
        // into service.  This is an edge-triggered check: we'll only see this
        // in the blueprint that changes the disposition.  (Below, we'll check
        // for sleds that are being evacuated without an update disposition
        // change.  There is no analog for a sled that's waiting to become
        // available without an update disposition change because the planner
        // doesn't really wait for this per se.)
        //
        // If the planner skipped this step, then there are no disposition
        // changes or blocked updates to look at.
        let (blocked_mgs_updates, update_disposition_changes) = match &self
            .actions
        {
            MgsUpdatesStepActions::Skipped { waiting_on: _ } => (None, None),
            MgsUpdatesStepActions::Processed {
                blocked_mgs_updates,
                update_disposition_changes,
            } => (Some(blocked_mgs_updates), Some(update_disposition_changes)),
        };
        let mut blocked_on_evacuation = None;
        let mut blocked_on_available = None;
        for change in update_disposition_changes.into_iter().flatten() {
            match change.kind {
                BlueprintSledUpdateDispositionKind::Evacuating { .. } => {
                    blocked_on_evacuation.get_or_insert_with(|| {
                        UpdateWait::SledEvacuation {
                            sled_id: change.sled_id,
                            baseboard_id: (*change.baseboard_id).clone(),
                            progress: SledEvacuationProgress::Starting,
                        }
                    });
                }
                BlueprintSledUpdateDispositionKind::Available => {
                    blocked_on_available.get_or_insert_with(|| {
                        UpdateWait::SledAvailable {
                            sled_id: change.sled_id,
                            baseboard_id: (*change.baseboard_id).clone(),
                        }
                    });
                }
            }
        }

        // Next, look for any reasons why an MGS update might be blocked.
        let mut blocked_on_other = None;
        for wait in blocked_mgs_updates
            .into_iter()
            .flatten()
            .filter_map(BlockedMgsUpdate::indicates_update_waiting)
        {
            match wait {
                UpdateWait::SledEvacuation { .. } => {
                    blocked_on_evacuation.get_or_insert(wait);
                }
                UpdateWait::ServiceRecovery { .. }
                | UpdateWait::SledAvailable { .. }
                | UpdateWait::Mgs { .. }
                | UpdateWait::Zones { .. }
                | UpdateWait::HandoffSagas
                | UpdateWait::HandoffFinal => {
                    blocked_on_other.get_or_insert(wait);
                }
            }
        }

        // Next, check if we're waiting for a pending MGS update.
        let blocked_on_update =
            self.pending_mgs_updates.iter().next().map(|update| {
                UpdateWait::Mgs {
                    baseboard_id: (*update.baseboard_id).clone(),
                    component: MgsUpdateComponent::from(&update.details),
                }
            });

        // We've now assembled all the reasons that we could report.  Report the
        // most salient one.  This order is somewhat arbitrary.  We prioritize
        // an ongoing update, then a sled evacuation, then any other reason why
        // an update is blocked.  We deprioritize reporting that we're waiting
        // for a sled to return to service (`blocked_on_available`) because the
        // planner doesn't wait for this per se.  (If you re-ran the planner
        // immediately, it would plan the next thing.)
        [
            blocked_on_update,
            blocked_on_evacuation,
            // The "other" category includes other reasons why an MGS update
            // might be blocked, like that it's unsafe to shut down internal DNS
            // or CockroachDB right now (usually because they're recovering from
            // a previous update that took out one of their instances).
            blocked_on_other,
            blocked_on_available,
        ]
        .into_iter()
        .flatten()
        .next()
    }
}

impl fmt::Display for PlanningMgsUpdatesStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self { pending_mgs_updates, actions } = self;
        let processed = match actions {
            MgsUpdatesStepActions::Skipped { waiting_on } => {
                writeln!(
                    f,
                    "* processing of MGS updates is blocked on {}",
                    waiting_on.as_str()
                )?;
                None
            }
            MgsUpdatesStepActions::Processed {
                blocked_mgs_updates,
                update_disposition_changes,
            } => Some((blocked_mgs_updates, update_disposition_changes)),
        };

        if !pending_mgs_updates.is_empty() {
            let n = pending_mgs_updates.len();
            let s = plural(n);
            writeln!(f, "* {n} pending MGS update{s}:")?;
            for update in pending_mgs_updates.iter() {
                writeln!(
                    f,
                    "  * {}: {:?}",
                    update.baseboard_id, update.details
                )?;
            }
        }

        let Some((blocked_mgs_updates, update_disposition_changes)) = processed
        else {
            return Ok(());
        };

        if !blocked_mgs_updates.is_empty() {
            let n = blocked_mgs_updates.len();
            let s = plural(n);
            writeln!(f, "* {n} blocked MGS update{s}:")?;
            for update in blocked_mgs_updates {
                writeln!(
                    f,
                    "  * {}: {}",
                    update.baseboard_id,
                    InlineErrorChain::new(&update.reason)
                )?;
            }
        }

        if !update_disposition_changes.is_empty() {
            let n = update_disposition_changes.len();
            let s = plural(n);
            writeln!(f, "* {n} sled{s} changed update disposition:")?;
            for change in update_disposition_changes.iter() {
                let SledUpdateDispositionChange { sled_id, baseboard_id, kind } =
                    change;
                writeln!(
                    f,
                    "  * sled {sled_id}, baseboard {baseboard_id}: {kind}"
                )?;
            }
        }

        Ok(())
    }
}

/// How many discretionary zones we actually placed out of how many we
/// wanted to place.
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningAddOutOfEligibleSleds {
    pub placed: usize,
    pub wanted_to_place: usize,
}

/// We have at least the minimum required number of zones of a given kind.
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningAddSufficientZonesExist {
    pub target_count: usize,
    pub num_existing: usize,
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct DiscretionaryZonePlacement {
    kind: String,
    source: String,
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum ZoneAddWaitingOn {
    /// Waiting on one or more blockers (typically MUPdate-related reasons) to
    /// clear.
    Blockers,
}

impl ZoneAddWaitingOn {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Blockers => "blockers",
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningAddStepReport {
    /// What are we waiting on to start zone additions?
    pub waiting_on: Option<ZoneAddWaitingOn>,

    /// Reasons why zone adds and any updates are blocked.
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub add_update_blocked_reasons: Vec<AddUpdateBlockedReason>,

    /// Set to true if the target release generation is 1, which would allow
    /// zones to be added.
    pub target_release_generation_is_one: bool,

    // Make these sets and maps small to avoid bloating the size of generated
    // test data.
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sleds_without_ntp_zones_in_inventory: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sleds_without_zpools_for_ntp_zones: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sleds_waiting_for_ntp_zone: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sleds_getting_ntp_and_discretionary_zones: BTreeSet<SledUuid>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
    pub sleds_missing_ntp_zone: BTreeSet<SledUuid>,
    #[cfg_attr(
        test,
        any((
            (0, 16).into(),
            Default::default(),
            ((0, 16).into(), Default::default())
        ))
    )]
    pub sleds_missing_crucible_zone: BTreeMap<SledUuid, Vec<ZpoolUuid>>,

    /// Discretionary zone kind → (placed, wanted to place)
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub out_of_eligible_sleds: BTreeMap<String, PlanningAddOutOfEligibleSleds>,

    /// Discretionary zone kind → (wanted to place, num existing)
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub sufficient_zones_exist:
        BTreeMap<String, PlanningAddSufficientZonesExist>,

    /// Sled ID → kinds of discretionary zones placed there
    // TODO: make `sled_add_zone_*` methods return the added zone config
    // so that we can report it here.
    #[cfg_attr(
        test,
        any((
            (0, 16).into(),
            Default::default(),
            ((0, 16).into(), Default::default())
        ))
    )]
    pub discretionary_zones_placed:
        BTreeMap<SledUuid, Vec<DiscretionaryZonePlacement>>,
}

impl PlanningAddStepReport {
    pub fn new() -> Self {
        Self {
            waiting_on: None,
            add_update_blocked_reasons: Vec::new(),
            target_release_generation_is_one: false,
            sleds_without_ntp_zones_in_inventory: BTreeSet::new(),
            sleds_without_zpools_for_ntp_zones: BTreeSet::new(),
            sleds_waiting_for_ntp_zone: BTreeSet::new(),
            sleds_getting_ntp_and_discretionary_zones: BTreeSet::new(),
            sleds_missing_ntp_zone: BTreeSet::new(),
            sleds_missing_crucible_zone: BTreeMap::new(),
            out_of_eligible_sleds: BTreeMap::new(),
            sufficient_zones_exist: BTreeMap::new(),
            discretionary_zones_placed: BTreeMap::new(),
        }
    }

    pub fn waiting_on(waiting_on: ZoneAddWaitingOn) -> Self {
        let mut new = Self::new();
        new.waiting_on = Some(waiting_on);
        new
    }

    pub fn is_empty(&self) -> bool {
        self.waiting_on.is_none()
            && self.add_update_blocked_reasons.is_empty()
            && self.sleds_without_ntp_zones_in_inventory.is_empty()
            && self.sleds_without_zpools_for_ntp_zones.is_empty()
            && self.sleds_waiting_for_ntp_zone.is_empty()
            && self.sleds_getting_ntp_and_discretionary_zones.is_empty()
            && self.sleds_missing_ntp_zone.is_empty()
            && self.sleds_missing_crucible_zone.is_empty()
            && self.out_of_eligible_sleds.is_empty()
            && self.discretionary_zones_placed.is_empty()
    }

    pub fn any_discretionary_zones_placed(&self) -> bool {
        !self.discretionary_zones_placed.is_empty()
    }

    pub fn missing_crucible_zone(
        &mut self,
        sled_id: SledUuid,
        zpool_id: ZpoolUuid,
    ) {
        self.sleds_missing_crucible_zone
            .entry(sled_id)
            .and_modify(|pools| pools.push(zpool_id))
            .or_insert_with(|| vec![zpool_id]);
    }

    pub fn out_of_eligible_sleds(
        &mut self,
        zone_kind: &str,
        placed: usize,
        wanted_to_place: usize,
    ) {
        self.out_of_eligible_sleds.insert(
            zone_kind.to_owned(),
            PlanningAddOutOfEligibleSleds { placed, wanted_to_place },
        );
    }

    pub fn sufficient_zones_exist(
        &mut self,
        zone_kind: &str,
        target_count: usize,
        num_existing: usize,
    ) {
        self.sufficient_zones_exist.insert(
            zone_kind.to_owned(),
            PlanningAddSufficientZonesExist { target_count, num_existing },
        );
    }

    pub fn discretionary_zone_placed(
        &mut self,
        sled_id: SledUuid,
        zone_kind: &str,
        image_source: &BlueprintZoneImageSource,
    ) {
        self.discretionary_zones_placed
            .entry(sled_id)
            .and_modify(|kinds| {
                kinds.push(DiscretionaryZonePlacement {
                    kind: zone_kind.to_owned(),
                    source: image_source.to_string(),
                })
            })
            .or_insert_with(|| {
                vec![DiscretionaryZonePlacement {
                    kind: zone_kind.to_owned(),
                    source: image_source.to_string(),
                }]
            });
    }

    pub fn is_blocked_on_mupdate(&self) -> bool {
        self.add_update_blocked_reasons
            .iter()
            .any(|reason| reason.is_mupdate_related())
    }
}

impl fmt::Display for PlanningAddStepReport {
    fn fmt(&self, mut f: &mut fmt::Formatter) -> fmt::Result {
        let Self {
            waiting_on,
            add_update_blocked_reasons,
            target_release_generation_is_one,
            sleds_without_ntp_zones_in_inventory,
            sleds_without_zpools_for_ntp_zones,
            sleds_waiting_for_ntp_zone,
            sleds_getting_ntp_and_discretionary_zones,
            sleds_missing_ntp_zone,
            sleds_missing_crucible_zone,
            out_of_eligible_sleds,
            sufficient_zones_exist: _,
            discretionary_zones_placed,
        } = self;

        if let Some(waiting_on) = waiting_on {
            writeln!(f, "* zone adds waiting on {}", waiting_on.as_str())?;
        }

        if !add_update_blocked_reasons.is_empty() {
            // If zone adds are blocked on a set of reasons, zone updates are
            // blocked on the same reason. Make that clear by saying "zone adds
            // and updates are blocked" rather than just "zone adds are
            // blocked".
            writeln!(f, "* zone adds and updates are blocked:")?;
            for reason in add_update_blocked_reasons {
                let mut indent_writer =
                    IndentWriter::new_skip_initial("    ", f);
                writeln!(indent_writer, "  - {}", reason)?;
                f = indent_writer.into_inner();
            }
        }

        if *target_release_generation_is_one {
            writeln!(
                f,
                "* adding zones despite being blocked, because: \
                 target release generation is 1",
            )?;
        }

        if !sleds_without_ntp_zones_in_inventory.is_empty() {
            writeln!(
                f,
                "* waiting for NTP zones to appear in inventory on sleds: {}",
                sleds_without_ntp_zones_in_inventory
                    .iter()
                    .map(|sled_id| format!("{sled_id}"))
                    .collect::<Vec<String>>()
                    .join(", ")
            )?;
        }

        if !sleds_without_zpools_for_ntp_zones.is_empty() {
            writeln!(
                f,
                "* no zpools in service for NTP zones on sleds: {}",
                sleds_without_zpools_for_ntp_zones
                    .iter()
                    .map(|sled_id| format!("{sled_id}"))
                    .collect::<Vec<String>>()
                    .join(", ")
            )?;
        }

        if !sleds_waiting_for_ntp_zone.is_empty() {
            writeln!(
                f,
                "* discretionary zone placement waiting for NTP zones on sleds: {}",
                sleds_waiting_for_ntp_zone
                    .iter()
                    .map(|sled_id| format!("{sled_id}"))
                    .collect::<Vec<String>>()
                    .join(", ")
            )?;
        }

        if !sleds_getting_ntp_and_discretionary_zones.is_empty() {
            writeln!(
                f,
                "* sleds getting NTP zones and which have other services already, \
                   making them eligible for discretionary zones: {}",
                sleds_getting_ntp_and_discretionary_zones
                    .iter()
                    .map(|sled_id| format!("{sled_id}"))
                    .collect::<Vec<String>>()
                    .join(", ")
            )?;
        }

        for sled_id in sleds_missing_ntp_zone {
            writeln!(f, "* missing NTP zone on sled {sled_id}",)?;
        }

        for (sled_id, zpools) in sleds_missing_crucible_zone {
            for zpool_id in zpools {
                writeln!(
                    f,
                    "* missing Crucible zone for sled {sled_id}, zpool {zpool_id}",
                )?;
            }
        }

        for (kind, PlanningAddOutOfEligibleSleds { placed, wanted_to_place }) in
            out_of_eligible_sleds.iter()
        {
            writeln!(
                f,
                "* only placed {placed}/{wanted_to_place} desired {kind} zones"
            )?;
        }

        if !discretionary_zones_placed.is_empty() {
            writeln!(f, "* discretionary zones placed:")?;
            for (sled_id, placements) in discretionary_zones_placed.iter() {
                for DiscretionaryZonePlacement { kind, source } in placements {
                    writeln!(
                        f,
                        "  * {kind} zone on sled {sled_id} from source {source}",
                    )?;
                }
            }
        }

        Ok(())
    }
}

/// Reason why the planner is not adding or updating zones
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(tag = "type", rename_all = "snake_case")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum AddUpdateBlockedReason {
    /// The current target release generation is lower than the minimum
    /// required by the blueprint.  This means that the system has detected that
    /// a MUPdate has occurred since the last time the target release was set.
    TargetReleaseGenerationTooLow {
        /// current target release generation
        current: TargetReleaseGeneration,
        /// minimum target release generation required by the blueprint
        minimum: TargetReleaseGeneration,
    },

    /// Some sleds have `remove_mupdate_override` set in the blueprint.
    SledsWithMupdateOverride {
        #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
        sled_ids: BTreeSet<SledUuid>,
    },

    /// Some sleds reported errors fetching their MUPdate override information.
    SledsWithMupdateOverrideErrors {
        #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
        sled_ids: BTreeSet<SledUuid>,
    },

    /// Some sleds reported zones whose image source is not an artifact.
    ZonesNotFromArtifacts {
        /// number of such zones on each affected sled
        #[cfg_attr(
            test,
            any(((0, 16).into(), Default::default(), Default::default()))
        )]
        zone_counts_by_sled: BTreeMap<SledUuid, usize>,
    },

    /// Some sleds reported measurements set to the install dataset rather than
    /// specific artifacts.
    MeasurementsNotFromArtifacts {
        #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
        sled_ids: BTreeSet<SledUuid>,
    },
}

impl AddUpdateBlockedReason {
    /// Returns true if this reason results from a MUPdate.
    // This is used in messaging to the user about what the system is waiting
    // on.  Currently, all `AddUpdateBlockedReason`s are MUPdate-related.  This
    // helper exists so that callers don't have to assume that.  Instead, if you
    // add a new reason, you need to determine if it's MUPdate-related.
    pub fn is_mupdate_related(&self) -> bool {
        match self {
            AddUpdateBlockedReason::TargetReleaseGenerationTooLow {
                ..
            }
            | AddUpdateBlockedReason::SledsWithMupdateOverride { .. }
            | AddUpdateBlockedReason::SledsWithMupdateOverrideErrors {
                ..
            }
            | AddUpdateBlockedReason::ZonesNotFromArtifacts { .. }
            | AddUpdateBlockedReason::MeasurementsNotFromArtifacts { .. } => {
                true
            }
        }
    }
}

impl fmt::Display for AddUpdateBlockedReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AddUpdateBlockedReason::TargetReleaseGenerationTooLow {
                current,
                minimum,
            } => write!(
                f,
                "current target release generation ({current}) is lower \
                 than minimum required by blueprint ({minimum})",
            ),
            AddUpdateBlockedReason::SledsWithMupdateOverride { sled_ids } => {
                write!(
                    f,
                    "sleds have remove mupdate override set in blueprint: {}",
                    sled_ids.iter().join(", ")
                )
            }
            AddUpdateBlockedReason::SledsWithMupdateOverrideErrors {
                sled_ids,
            } => write!(
                f,
                "sleds have mupdate override errors: {}",
                sled_ids.iter().join(", ")
            ),
            AddUpdateBlockedReason::ZonesNotFromArtifacts {
                zone_counts_by_sled,
            } => {
                writeln!(
                    f,
                    "sleds have deployment units with image sources \
                     not set to Artifact:"
                )?;
                for (sled_id, count) in zone_counts_by_sled {
                    let zones = if *count == 1 { "zone" } else { "zones" };
                    writeln!(f, "- sled {sled_id}: {count} {zones}")?;
                }
                Ok(())
            }
            AddUpdateBlockedReason::MeasurementsNotFromArtifacts {
                sled_ids,
            } => {
                writeln!(
                    f,
                    "sleds have measurements with image sources \
                     not set to Artifact:"
                )?;
                for sled_id in sled_ids {
                    writeln!(f, "- sled {sled_id} set to install dataset")?;
                }
                Ok(())
            }
        }
    }
}

/// We have at least the minimum required number of zones of a given kind.
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningOutOfDateZone {
    pub zone: PlanningReportBlueprintZone,
    pub desired_image_source: BlueprintZoneImageSource,
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningZoneUpdatesStepReport {
    /// What are we waiting on to start zone updates?
    pub waiting_on: Option<ZoneUpdatesWaitingOn>,

    // Make these maps small to avoid bloating the size of generated test data.
    #[cfg_attr(
        test,
        any((
            (0, 16).into(),
            Default::default(),
            ((0, 16).into(), Default::default())
        ))
    )]
    pub out_of_date_zones: BTreeMap<SledUuid, Vec<PlanningOutOfDateZone>>,
    #[cfg_attr(
        test,
        any((
            (0, 16).into(),
            Default::default(),
            ((0, 16).into(), Default::default())
        ))
    )]
    pub expunged_zones: BTreeMap<SledUuid, Vec<PlanningReportBlueprintZone>>,
    #[cfg_attr(
        test,
        any((
            (0, 16).into(),
            Default::default(),
            ((0, 16).into(), Default::default())
        ))
    )]
    pub updated_zones: BTreeMap<SledUuid, Vec<PlanningReportBlueprintZone>>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub unsafe_zones: BTreeMap<OmicronZoneUuid, ZoneUnsafeToShutdown>,
    #[cfg_attr(test, any(((0, 16).into(), Default::default(), Default::default())))]
    pub waiting_zones: BTreeMap<OmicronZoneUuid, ZoneWaitingToExpunge>,
}

impl PlanningZoneUpdatesStepReport {
    pub fn new() -> Self {
        Self {
            waiting_on: None,
            out_of_date_zones: BTreeMap::new(),
            expunged_zones: BTreeMap::new(),
            updated_zones: BTreeMap::new(),
            unsafe_zones: BTreeMap::new(),
            waiting_zones: BTreeMap::new(),
        }
    }

    pub fn waiting_on(waiting_on: ZoneUpdatesWaitingOn) -> Self {
        let mut new = Self::new();
        new.waiting_on = Some(waiting_on);
        new
    }

    pub fn is_empty(&self) -> bool {
        self.waiting_on.is_none()
            && self.out_of_date_zones.is_empty()
            && self.expunged_zones.is_empty()
            && self.updated_zones.is_empty()
            && self.unsafe_zones.is_empty()
            && self.waiting_zones.is_empty()
    }

    pub fn out_of_date_zone(
        &mut self,
        sled_id: SledUuid,
        zone_config: &BlueprintZoneConfig,
        desired_image_source: BlueprintZoneImageSource,
    ) {
        let out_of_date = PlanningOutOfDateZone {
            zone: PlanningReportBlueprintZone::new(zone_config),
            desired_image_source,
        };
        self.out_of_date_zones
            .entry(sled_id)
            .and_modify(|zones| zones.push(out_of_date.clone()))
            .or_insert_with(|| vec![out_of_date]);
    }

    pub fn expunged_zone(
        &mut self,
        sled_id: SledUuid,
        zone_config: &BlueprintZoneConfig,
    ) {
        self.expunged_zones
            .entry(sled_id)
            .and_modify(|zones| {
                zones.push(PlanningReportBlueprintZone::new(zone_config))
            })
            .or_insert_with(|| {
                vec![PlanningReportBlueprintZone::new(zone_config)]
            });

        // We check for out-of-date zones before expunging zones. If we just
        // expunged this zone, it's no longer out of date.
        if let Some(out_of_date) = self.out_of_date_zones.get_mut(&sled_id) {
            out_of_date.retain(|z| z.zone.id != zone_config.id);
        }
    }

    pub fn updated_zone(
        &mut self,
        sled_id: SledUuid,
        zone_config: &BlueprintZoneConfig,
    ) {
        self.updated_zones
            .entry(sled_id)
            .and_modify(|zones| {
                zones.push(PlanningReportBlueprintZone::new(zone_config))
            })
            .or_insert_with(|| {
                vec![PlanningReportBlueprintZone::new(zone_config)]
            });

        // We check for out-of-date zones before updating zones. If we just
        // updated this zone, it's no longer out of date.
        if let Some(out_of_date) = self.out_of_date_zones.get_mut(&sled_id) {
            out_of_date.retain(|z| z.zone.id != zone_config.id);
        }
    }

    pub fn unsafe_zone(
        &mut self,
        zone: &BlueprintZoneConfig,
        reason: ZoneUnsafeToShutdown,
    ) {
        self.unsafe_zones.insert(zone.id, reason);
    }

    pub fn waiting_zone(
        &mut self,
        zone: &BlueprintZoneConfig,
        reason: ZoneWaitingToExpunge,
    ) {
        self.waiting_zones.insert(zone.id, reason);
    }

    /// Returns what an automated update is waiting for, if this step is
    /// waiting on anything
    pub fn indicates_update_waiting(&self) -> Option<UpdateWait> {
        // Check for pending zone updates and expungements.
        let mut changed_zone_kinds = self
            .updated_zones
            .values()
            .flatten()
            .map(|z| z.kind)
            .chain(self.expunged_zones.values().flatten().map(|z| z.kind))
            .peekable();
        if changed_zone_kinds.peek().is_some() {
            return Some(UpdateWait::for_zones(changed_zone_kinds));
        }

        if let Some(waiting) = &self.waiting_on {
            match waiting {
                ZoneUpdatesWaitingOn::InventoryPropagation { kinds } => {
                    // Note that we can see this during an update or when zones
                    // are being added or expunged for other reasons (e.g., when
                    // a sled has been expunged).
                    return Some(UpdateWait::for_zones(kinds.iter().copied()));
                }
                ZoneUpdatesWaitingOn::PendingMgsUpdates
                | ZoneUpdatesWaitingOn::BlockedMgsUpdates
                | ZoneUpdatesWaitingOn::DiscretionaryZones
                | ZoneUpdatesWaitingOn::SledUpdateDispositionChanges
                | ZoneUpdatesWaitingOn::ZoneAddBlockers
                | ZoneUpdatesWaitingOn::Measurements => (),
            }
        }

        if !self.unsafe_zones.is_empty() {
            return Some(UpdateWait::for_service_recovery(
                self.unsafe_zones.values().map(ZoneUnsafeToShutdown::zone_kind),
            ));
        }

        None
    }
}

impl fmt::Display for PlanningZoneUpdatesStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self {
            waiting_on,
            out_of_date_zones,
            expunged_zones,
            updated_zones,
            unsafe_zones,
            waiting_zones,
        } = self;

        if let Some(waiting_on) = waiting_on {
            writeln!(f, "* zone updates waiting on {}", waiting_on.as_str())?;
        }

        if !expunged_zones.is_empty() {
            let (n, s) = plural_map_of_vec(expunged_zones);
            writeln!(f, "* {n} out-of-date zone{s} expunged:")?;
            for (sled_id, zones) in expunged_zones.iter() {
                for zone in zones {
                    writeln!(
                        f,
                        "  * sled {}, zone {} ({})",
                        sled_id,
                        zone.id,
                        zone.kind.report_str(),
                    )?;
                }
            }
        }

        if !updated_zones.is_empty() {
            let (n, s) = plural_map_of_vec(updated_zones);
            writeln!(f, "* {n} out-of-date zone{s} updated in-place:")?;
            for (sled_id, zones) in updated_zones.iter() {
                for zone in zones {
                    writeln!(
                        f,
                        "  * sled {}, zone {} ({})",
                        sled_id,
                        zone.id,
                        zone.kind.report_str(),
                    )?;
                }
            }
        }

        if !out_of_date_zones.is_empty() {
            let (n, s) = plural_map_of_vec(out_of_date_zones);
            writeln!(f, "* {n} remaining out-of-date zone{s}")?;
        }

        if !unsafe_zones.is_empty() {
            let (n, s) = plural_map(unsafe_zones);
            writeln!(f, "* {n} zone{s} not ready to shut down safely:")?;
            for (zone_id, reason) in unsafe_zones.iter() {
                writeln!(f, "  * zone {zone_id}: {reason}")?;
            }
        }

        if !waiting_zones.is_empty() {
            let (n, s) = plural_map(waiting_zones);
            writeln!(f, "* {n} zone{s} waiting to be expunged:")?;
            for (zone_id, reason) in waiting_zones.iter() {
                writeln!(f, "  * zone {zone_id}: {reason}")?;
            }
        }

        Ok(())
    }
}

/// Reduced form of a `BlueprintZoneConfig` stored in a [`PlanningReport`].
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningReportBlueprintZone {
    pub id: OmicronZoneUuid,
    pub kind: ZoneKind,
}

impl PlanningReportBlueprintZone {
    pub fn new(zone: &BlueprintZoneConfig) -> Self {
        Self { id: zone.id, kind: zone.zone_type.kind() }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum ZoneUpdatesWaitingOn {
    /// Waiting on blocked updates to RoT bootloader / RoT / SP / Host OS.
    BlockedMgsUpdates,

    /// Waiting on discretionary zone placement.
    DiscretionaryZones,

    /// Waiting on zones to propagate to inventory.
    InventoryPropagation {
        /// kinds of the zones whose blueprint config is not yet reflected in
        /// inventory
        #[cfg_attr(test, any(((0, 16).into(), Default::default())))]
        kinds: BTreeSet<ZoneKind>,
    },

    /// Waiting on updates to RoT bootloader / RoT / SP / Host OS.
    PendingMgsUpdates,

    /// Waiting on sled update disposition changes in support of MGS updates
    SledUpdateDispositionChanges,

    /// Waiting on the same set of blockers zone adds are waiting on.
    ZoneAddBlockers,

    /// Waiting on measurements
    Measurements,
}

impl ZoneUpdatesWaitingOn {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::BlockedMgsUpdates => {
                "blocked MGS updates (RoT bootloader / RoT / SP / Host OS)"
            }
            Self::DiscretionaryZones => "discretionary zones",
            Self::InventoryPropagation { .. } => {
                "zone propagation to inventory"
            }
            Self::PendingMgsUpdates => {
                "pending MGS updates (RoT bootloader / RoT / SP / Host OS)"
            }
            Self::SledUpdateDispositionChanges => {
                "sled update disposition changes"
            }
            Self::ZoneAddBlockers => "zone add blockers",
            Self::Measurements => "reference measurement changes",
        }
    }
}

/// Zones which should not be shut down, because their lack of availability
/// could be problematic for the successful functioning of the deployed system.
#[derive(
    Clone,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Diffable,
    JsonSchema,
    strum::EnumDiscriminants,
)]
#[strum_discriminants(derive(strum::EnumIter))]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum ZoneUnsafeToShutdown {
    Cockroachdb { reason: CockroachdbUnsafeToShutdown },
    BoundaryNtp { total_boundary_ntp_zones: usize, synchronized_count: usize },
    InternalDns { total_internal_dns_zones: usize, synchronized_count: usize },
}

impl ZoneUnsafeToShutdown {
    /// Returns the kind of zone that this reason applies to
    pub fn zone_kind(&self) -> ZoneKind {
        match self {
            ZoneUnsafeToShutdown::Cockroachdb { .. } => ZoneKind::CockroachDb,
            ZoneUnsafeToShutdown::BoundaryNtp { .. } => ZoneKind::BoundaryNtp,
            ZoneUnsafeToShutdown::InternalDns { .. } => ZoneKind::InternalDns,
        }
    }
}

impl fmt::Display for ZoneUnsafeToShutdown {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Cockroachdb { reason } => {
                write!(f, "cockroach unsafe to shut down: {reason}")
            }
            Self::BoundaryNtp {
                total_boundary_ntp_zones: t,
                synchronized_count: s,
            } => write!(
                f,
                "only {s}/{t} boundary NTP zones are synchronized; require at least {}",
                BOUNDARY_NTP_REDUNDANCY
            ),
            Self::InternalDns {
                total_internal_dns_zones: t,
                synchronized_count: s,
            } => write!(
                f,
                "only {s}/{t} internal DNS zones are synchronized; require at least {}",
                INTERNAL_DNS_REDUNDANCY
            ),
        }
    }
}

/// Out-of-date zones which are not yet ready to be expunged.
///
/// For example, out-of-date Nexus zones should not be expunged until
/// handoff has completed.
#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum ZoneWaitingToExpunge {
    Nexus { zone_generation: NexusGeneration },
}

impl fmt::Display for ZoneWaitingToExpunge {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Nexus { zone_generation } => {
                write!(
                    f,
                    "nexus image out-of-date, but nexus_generation \
                     {zone_generation} is still active"
                )
            }
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(tag = "component", rename_all = "snake_case", content = "value")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum PlanningNexusGenerationBumpReport {
    /// We have no reason to bump the Nexus generation number.
    NothingToReport,

    /// We are waiting on some condition before we can bump the
    /// Nexus generation.
    WaitingOn(NexusGenerationBumpWaitingOn),

    /// We are bumping the Nexus generation number to this value.
    BumpingGeneration(NexusGeneration),
}

impl PlanningNexusGenerationBumpReport {
    pub fn new() -> Self {
        Self::NothingToReport
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, Self::NothingToReport)
    }

    pub fn set_waiting_on(&mut self, why: NexusGenerationBumpWaitingOn) {
        *self = Self::WaitingOn(why);
    }

    pub fn set_next_generation(&mut self, next_generation: NexusGeneration) {
        *self = Self::BumpingGeneration(next_generation);
    }
}

impl fmt::Display for PlanningNexusGenerationBumpReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::WaitingOn(why) => {
                writeln!(
                    f,
                    "* waiting to update top-level nexus_generation: {}",
                    why.as_str()
                )?;
            }
            Self::BumpingGeneration(r#gen) => {
                writeln!(f, "* updating top-level nexus_generation to: {gen}")?;
            }
            // Nothing to report
            Self::NothingToReport => (),
        }
        Ok(())
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum NexusGenerationBumpWaitingOn {
    /// Waiting for the planner to finish updating all non-Nexus zones
    FoundOldNonNexusZones,

    /// Waiting for the planner to deploy new-generation Nexus zones
    MissingNewNexusInBlueprint,

    /// Waiting for `db_metadata_nexus` records to be deployed for
    /// new-generation Nexus zones
    MissingNexusDatabaseAccessRecords,

    /// Waiting for newly deployed Nexus zones to appear to inventory
    MissingNewNexusInInventory,
}

impl NexusGenerationBumpWaitingOn {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FoundOldNonNexusZones => {
                "some non-Nexus zone are not yet updated"
            }
            Self::MissingNewNexusInBlueprint => {
                "new Nexus zones have not been planned yet"
            }
            Self::MissingNexusDatabaseAccessRecords => {
                "new Nexus zones do not have database records yet"
            }
            Self::MissingNewNexusInInventory => {
                "new Nexus zones are not in inventory yet"
            }
        }
    }
}

#[derive(
    Clone,
    Debug,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Diffable,
    JsonSchema,
    strum::EnumDiscriminants,
)]
#[strum_discriminants(derive(strum::EnumIter))]
#[serde(rename_all = "snake_case", tag = "type")]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub enum CockroachdbUnsafeToShutdown {
    MissingLiveNodesStat,
    MissingUnderreplicatedStat,
    NotEnoughLiveNodes { live_nodes: u64 },
    NotEnoughNodes,
    UnderreplicatedRanges { n: u64 },
}

impl fmt::Display for CockroachdbUnsafeToShutdown {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::MissingLiveNodesStat => write!(f, "missing live_nodes stat"),
            Self::MissingUnderreplicatedStat => {
                write!(f, "missing ranges_underreplicated stat")
            }
            Self::NotEnoughLiveNodes { live_nodes } => {
                write!(
                    f,
                    "not enough live nodes: {live_nodes} < {COCKROACHDB_REDUNDANCY}"
                )
            }
            Self::NotEnoughNodes => write!(f, "not enough nodes"),
            Self::UnderreplicatedRanges { n } => {
                if *n > 0 {
                    write!(f, "{n} > 0 underreplicated ranges")
                } else {
                    write!(
                        f,
                        "no underreplicated ranges (this shouldn't happen)"
                    )
                }
            }
        }
    }
}

#[derive(
    Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Diffable, JsonSchema,
)]
#[cfg_attr(test, derive(test_strategy::Arbitrary))]
pub struct PlanningCockroachdbSettingsStepReport {
    pub preserve_downgrade: CockroachDbPreserveDowngrade,
}

impl PlanningCockroachdbSettingsStepReport {
    pub fn new() -> Self {
        Self { preserve_downgrade: CockroachDbPreserveDowngrade::DoNotModify }
    }

    pub fn is_empty(&self) -> bool {
        self.preserve_downgrade == CockroachDbPreserveDowngrade::DoNotModify
    }
}

impl fmt::Display for PlanningCockroachdbSettingsStepReport {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if !self.is_empty() {
            let PlanningCockroachdbSettingsStepReport { preserve_downgrade } =
                self;
            writeln!(
                f,
                "* will ensure cockroachdb setting: {preserve_downgrade}"
            )?;
        }
        Ok(())
    }
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

fn plural_vec<V>(vec: &Vec<V>) -> (usize, &'static str) {
    let n = vec.len();
    (n, plural(n))
}

fn plural_map<K, V>(map: &BTreeMap<K, V>) -> (usize, &'static str) {
    let n = map.len();
    (n, plural(n))
}

fn plural_map_of_vec<K, V>(map: &BTreeMap<K, Vec<V>>) -> (usize, &'static str) {
    let n = map.values().map(|v| v.len()).sum();
    (n, plural(n))
}

impl PlanningReport {
    /// Returns a summary of what the system is doing, intended for operators
    pub fn operator_status(&self, quiesce: QuiesceInfo<'_>) -> OperatorStatus {
        if self.add.is_blocked_on_mupdate() {
            return OperatorStatus::WaitingForMupdateResolution;
        }

        if let Some(wait) = self.mgs_updates.indicates_update_waiting() {
            return OperatorStatus::WaitingForUpdate(wait);
        }

        // Check for pending zone updates.
        if let Some(wait) = self.zone_updates.indicates_update_waiting() {
            return OperatorStatus::WaitingForUpdate(wait);
        }

        // Check if we're in the middle of handoff.  If we don't know the
        // quiesce state, we can't tell, so we skip this check.
        match quiesce {
            QuiesceInfo::Known(QuiesceState::DrainingSagas { .. }) => {
                return OperatorStatus::WaitingForUpdate(
                    UpdateWait::HandoffSagas,
                );
            }
            QuiesceInfo::Known(
                QuiesceState::DrainingDb { .. }
                | QuiesceState::RecordingQuiesce { .. }
                | QuiesceState::Quiesced { .. },
            ) => {
                return OperatorStatus::WaitingForUpdate(
                    UpdateWait::HandoffFinal,
                );
            }
            QuiesceInfo::Known(
                QuiesceState::Undetermined | QuiesceState::Running,
            )
            | QuiesceInfo::Unknown => (),
        };

        // At this point, we've determined that we're not doing any of the
        // things that we've explicitly broken out a status variant for.  It's
        // possible that we're doing something else.
        if self.has_changes() {
            OperatorStatus::Busy
        } else {
            OperatorStatus::AtRest
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::deployment::CockroachDbClusterVersion;
    use crate::deployment::ReconfiguratorDisruptionPolicy;
    use chrono::Utc;
    use omicron_uuid_kinds::GenericUuid;
    use proptest::prelude::*;
    use std::time::Duration;
    use std::time::Instant;
    use test_strategy::proptest;
    use uuid::Uuid;

    /// Adds a blocked MGS update to a report for a processed step
    ///
    /// Panics if the planner skipped this step.
    fn add_blocked_mgs_update(
        report: &mut PlanningMgsUpdatesStepReport,
        update: BlockedMgsUpdate,
    ) {
        match &mut report.actions {
            MgsUpdatesStepActions::Processed {
                blocked_mgs_updates,
                update_disposition_changes: _,
            } => blocked_mgs_updates.push(update),
            MgsUpdatesStepActions::Skipped { .. } => {
                panic!("cannot add a blocked update to a skipped step")
            }
        }
    }

    /// Adds a sled update disposition change to a report for a processed step
    ///
    /// Panics if the planner skipped this step or if the report already has a
    /// change for the same sled.
    fn add_update_disposition_change(
        report: &mut PlanningMgsUpdatesStepReport,
        change: SledUpdateDispositionChange,
    ) {
        match &mut report.actions {
            MgsUpdatesStepActions::Processed {
                blocked_mgs_updates: _,
                update_disposition_changes,
            } => update_disposition_changes
                .insert_unique(change)
                .expect("sled ids are unique"),
            MgsUpdatesStepActions::Skipped { .. } => panic!(
                "cannot add an update disposition change to a skipped step"
            ),
        }
    }

    // Test that planning reports can be serialized and deserialized.
    #[proptest]
    fn planning_report_json_roundtrip(planning_report: PlanningReport) {
        let json = serde_json::to_string(&planning_report).unwrap();
        let deserialized: PlanningReport = serde_json::from_str(&json).unwrap();
        prop_assert_eq!(
            planning_report,
            deserialized,
            "input and output are equal"
        );
    }

    // When one blueprint both marks a sled for evacuation and brings another
    // sled back into service, the operator status should describe the
    // evacuation, regardless of which sled id sorts first.
    #[test]
    fn evacuation_takes_priority_over_return_to_service() {
        let available_board = Arc::new(BaseboardId {
            part_number: String::from("913-0000019"),
            serial_number: String::from("serial0"),
        });
        let evacuating_board = Arc::new(BaseboardId {
            part_number: String::from("913-0000019"),
            serial_number: String::from("serial1"),
        });

        // Give the sled returning to service the lower sled id so that it
        // comes first when iterating over the changes.
        let evacuating_sled_id =
            SledUuid::from_untyped_uuid(Uuid::from_u128(2));
        let mut report = PlanningMgsUpdatesStepReport::new();
        add_update_disposition_change(
            &mut report,
            SledUpdateDispositionChange {
                sled_id: SledUuid::from_untyped_uuid(Uuid::from_u128(1)),
                baseboard_id: Arc::clone(&available_board),
                kind: BlueprintSledUpdateDispositionKind::Available,
            },
        );
        add_update_disposition_change(
            &mut report,
            SledUpdateDispositionChange {
                sled_id: evacuating_sled_id,
                baseboard_id: Arc::clone(&evacuating_board),
                kind: BlueprintSledUpdateDispositionKind::Evacuating {
                    policy: ReconfiguratorDisruptionPolicy::default(),
                },
            },
        );

        match report.indicates_update_waiting() {
            Some(UpdateWait::SledEvacuation {
                sled_id,
                baseboard_id,
                progress,
            }) => {
                assert_eq!(sled_id, evacuating_sled_id);
                assert_eq!(baseboard_id, *evacuating_board);
                assert!(matches!(progress, SledEvacuationProgress::Starting));
            }
            Some(other) => panic!("unexpected update wait: {other:?}"),
            None => panic!("expected an operator status, found none"),
        }
    }

    // When an MGS update is blocked because a sled hosts zones that are unsafe
    // to shut down, the operator status should report that the system is
    // waiting for the service to recover.  That takes priority over a sled
    // returning to service, but not over a sled evacuation.
    #[test]
    fn unsafe_zones_report_service_recovery() {
        let board = |serial: &str| {
            Arc::new(BaseboardId {
                part_number: String::from("913-0000019"),
                serial_number: String::from(serial),
            })
        };
        let unsafe_zones = UnsafeZones::new(BTreeMap::from([(
            OmicronZoneUuid::from_untyped_uuid(Uuid::from_u128(1)),
            ZoneUnsafeToShutdown::InternalDns {
                total_internal_dns_zones: 3,
                synchronized_count: 2,
            },
        )]));
        let expected_wait = UpdateWait::ServiceRecovery {
            services: BTreeSet::from([ZoneKind::InternalDns]),
        };

        // Check both kinds of updates that can be blocked this way.
        let blocked_reasons = [
            FailedMgsUpdateReason::Sp(FailedSpUpdateReason::UnsafeZoneFound(
                unsafe_zones.clone(),
            )),
            FailedMgsUpdateReason::HostOs(
                FailedHostOsUpdateReason::UnsafeZoneFound(unsafe_zones),
            ),
        ];
        for reason in blocked_reasons {
            let mut report = PlanningMgsUpdatesStepReport::new();
            add_blocked_mgs_update(
                &mut report,
                BlockedMgsUpdate {
                    baseboard_id: board("serial0"),
                    reason: reason.clone(),
                },
            );
            assert_eq!(
                report.indicates_update_waiting(),
                Some(expected_wait.clone()),
                "blocked reason: {reason:?}",
            );

            // A sled returning to service does not change the result.
            add_update_disposition_change(
                &mut report,
                SledUpdateDispositionChange {
                    sled_id: SledUuid::from_untyped_uuid(Uuid::from_u128(1)),
                    baseboard_id: board("serial1"),
                    kind: BlueprintSledUpdateDispositionKind::Available,
                },
            );
            assert_eq!(
                report.indicates_update_waiting(),
                Some(expected_wait.clone()),
                "blocked reason: {reason:?}",
            );

            // A sled evacuation does change the result.
            let evacuating_sled_id =
                SledUuid::from_untyped_uuid(Uuid::from_u128(2));
            add_update_disposition_change(
                &mut report,
                SledUpdateDispositionChange {
                    sled_id: evacuating_sled_id,
                    baseboard_id: board("serial2"),
                    kind: BlueprintSledUpdateDispositionKind::Evacuating {
                        policy: ReconfiguratorDisruptionPolicy::default(),
                    },
                },
            );
            assert_eq!(
                report.indicates_update_waiting(),
                Some(UpdateWait::SledEvacuation {
                    sled_id: evacuating_sled_id,
                    baseboard_id: (*board("serial2")).clone(),
                    progress: SledEvacuationProgress::Starting,
                }),
                "blocked reason: {reason:?}",
            );
        }
    }

    // A planning report that only asks to ensure the CockroachDB
    // `cluster.preserve_downgrade_option` setting is still worth printing, but
    // it does not mean that the system is busy.  Real systems produce a report
    // like this on most planning runs.
    #[test]
    fn operator_status_ignores_cockroachdb_settings() {
        // Start with a report from a system that has nothing to do.  Note that
        // `PlanningReport::new()` alone does not produce such a report because
        // the measurement step's initial state counts as unfinished.
        let mut report = PlanningReport::new();
        report.measurement_updates =
            PlanningMeasurementUpdatesStepReport::MatchesInventory;
        assert!(report.is_empty());
        assert!(!report.has_changes());
        assert_eq!(
            report.operator_status(QuiesceInfo::Unknown),
            OperatorStatus::AtRest
        );

        report.cockroachdb_settings.preserve_downgrade =
            CockroachDbPreserveDowngrade::Set(
                CockroachDbClusterVersion::POLICY,
            );
        assert!(!report.is_empty());
        assert!(!report.has_changes());
        assert_eq!(
            report.operator_status(QuiesceInfo::Unknown),
            OperatorStatus::AtRest
        );
    }

    // The operator status reports a handoff only when the caller knows that
    // Nexus is quiescing.  This uses a report like the one from the planning
    // run that bumps the Nexus generation, after all other zones are updated.
    #[test]
    fn operator_status_during_handoff() {
        let mut report = PlanningReport::new();
        report
            .nexus_generation_bump
            .set_next_generation(NexusGeneration::new().next());

        // Without knowing the quiesce state, the status can't mention the
        // handoff.
        let without_handoff = report.operator_status(QuiesceInfo::Unknown);
        assert_eq!(without_handoff, OperatorStatus::Busy);

        let time_requested = Utc::now();
        let instant = Instant::now();
        let duration = Duration::from_secs(1);
        let cases = [
            (QuiesceState::Undetermined, without_handoff.clone()),
            (QuiesceState::Running, without_handoff.clone()),
            (
                QuiesceState::DrainingSagas {
                    time_requested,
                    time_draining_sagas: instant,
                },
                OperatorStatus::WaitingForUpdate(UpdateWait::HandoffSagas),
            ),
            (
                QuiesceState::DrainingDb {
                    time_requested,
                    time_draining_sagas: instant,
                    duration_draining_sagas: duration,
                    time_draining_db: instant,
                },
                OperatorStatus::WaitingForUpdate(UpdateWait::HandoffFinal),
            ),
            (
                QuiesceState::RecordingQuiesce {
                    time_requested,
                    time_draining_sagas: instant,
                    duration_draining_sagas: duration,
                    duration_draining_db: duration,
                    time_recording_quiesce: instant,
                },
                OperatorStatus::WaitingForUpdate(UpdateWait::HandoffFinal),
            ),
            (
                QuiesceState::Quiesced {
                    time_requested,
                    time_quiesced: time_requested,
                    duration_draining_sagas: duration,
                    duration_draining_db: duration,
                    duration_recording_quiesce: duration,
                    duration_total: duration,
                },
                OperatorStatus::WaitingForUpdate(UpdateWait::HandoffFinal),
            ),
        ];
        for (quiesce_state, expected) in cases {
            assert_eq!(
                report.operator_status(QuiesceInfo::Known(&quiesce_state)),
                expected,
                "quiesce state: {quiesce_state:?}"
            );
        }
    }
}
