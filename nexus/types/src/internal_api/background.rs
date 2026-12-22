// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::deployment::PlanningReport;
use crate::external_api::alert;
use crate::sled_expunge::MgsPowerOffFailure;
use crate::sled_expunge::SledCubbyBaseboard;
use crate::sled_expunge::SledExpungeMgsReadFailure;
use crate::sled_expunge::SledExpungeRequest;
use crate::sled_expunge::SledExpungeRequestStateKind;
use crate::sled_expunge::SledExpungeSpSlotSource;
use crate::sled_expunge::SledExpungeUnidentifiedCubbies;
use chrono::DateTime;
use chrono::Utc;
use gateway_types::component::SpType;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use omicron_common::api::external::ByteCount;
use omicron_generation_kinds::ArtifactConfigGeneration;
use omicron_uuid_kinds::AlertReceiverUuid;
use omicron_uuid_kinds::AlertUuid;
use omicron_uuid_kinds::BlueprintUuid;
use omicron_uuid_kinds::CollectionUuid;
use omicron_uuid_kinds::ProblemUuid;
use omicron_uuid_kinds::PropolisUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SitrepUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::SupportBundleUuid;
use omicron_uuid_kinds::TufRepoUuid;
use omicron_uuid_kinds::WebhookDeliveryUuid;
use semver::Version;
use serde::Deserialize;
use serde::Serialize;
use sled_agent_types::early_networking::SwitchSlot;
use sled_hardware_types::BaseboardId;
use slog::Key;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::Ipv6Addr;
use std::net::SocketAddrV6;
use std::sync::Arc;
use swrite::SWrite;
use swrite::swriteln;
use tufaceous_artifact::ArtifactHash;
use uuid::Uuid;

/// The status of a `capacity_metrics` background task activation.
#[derive(Debug, Serialize, Deserialize)]
pub struct CapacityMetricsStatus {
    /// Number of silo quota samples retrieved.
    pub silo_samples: usize,
    /// Number of project quota samples retrieved.
    pub project_samples: usize,
    /// Number of sled capacity samples retrieved.
    pub sled_samples: usize,
    /// Number of zpool capacity samples retrieved.
    pub zpool_samples: usize,
}

/// The status of a `region_replacement` background task activation
#[derive(Debug, Serialize, Deserialize, Default)]
pub struct RegionReplacementStatus {
    pub requests_created_ok: Vec<String>,
    pub start_invoked_ok: Vec<String>,
    pub requests_completed_ok: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of a `region_replacement_drive` background task activation
#[derive(Serialize, Deserialize, Default)]
pub struct RegionReplacementDriverStatus {
    pub drive_invoked_ok: Vec<String>,
    pub finish_invoked_ok: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of a `lookup_region_port` background task activation
#[derive(Serialize, Deserialize, Default)]
pub struct LookupRegionPortStatus {
    pub found_port_ok: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of a `region_snapshot_replacement_start` background task
/// activation
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct RegionSnapshotReplacementStartStatus {
    pub requests_created_ok: Vec<String>,
    pub start_invoked_ok: Vec<String>,
    pub requests_completed_ok: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of a `region_snapshot_replacement_garbage_collect` background
/// task activation
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct RegionSnapshotReplacementGarbageCollectStatus {
    pub garbage_collect_requested: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of a `region_snapshot_replacement_step` background task
/// activation
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct RegionSnapshotReplacementStepStatus {
    pub step_records_created_ok: Vec<String>,
    pub step_garbage_collect_invoked_ok: Vec<String>,
    pub step_invoked_ok: Vec<String>,
    pub step_set_volume_deleted_ok: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of a `region_snapshot_replacement_finish` background task activation
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct RegionSnapshotReplacementFinishStatus {
    pub finish_invoked_ok: Vec<String>,
    pub errors: Vec<String>,
}

/// The status of an `abandoned_vmm_reaper` background task activation.
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct AbandonedVmmReaperStatus {
    pub vmms_found: usize,
    pub sled_reservations_deleted: usize,
    pub vmms_deleted: usize,
    pub vmms_already_deleted: usize,
    pub errors: Vec<String>,
}

/// VMMs on a single sled
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct VmmsBySled {
    pub sled_id: SledUuid,
    pub vmm_ids: BTreeSet<PropolisUuid>,
}

impl IdOrdItem for VmmsBySled {
    type Key<'a> = SledUuid;

    fn key(&self) -> Self::Key<'_> {
        self.sled_id
    }

    id_upcast!();
}

/// The status of a `vmm_stop_for_update` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum VmmStopForUpdateStatus {
    /// Disabled by configuration (`vmm_stop_for_update.disable`). The task did
    /// nothing.
    Disabled,
    /// The task was enabled and ran, with the details of what it did provided.
    Enabled(VmmStopForUpdateDetails),
}

/// Details of an enabled `vmm_stop_for_update` activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct VmmStopForUpdateDetails {
    /// Number of VMMs stopped in this activation, keyed by the sled they were
    /// running on.
    pub vmms_stopped_by_sled: IdOrdMap<VmmsBySled>,
    /// Number of VMMs that failed to stop in this activation, keyed by the sled
    /// they are running on.
    pub vmms_failed_to_stop_by_sled: IdOrdMap<VmmsBySled>,
    /// Errors encountered during this activation, if any.
    pub error_messages: Vec<String>,
}

/// The status of an `instance_updater` background task activation.
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct InstanceUpdaterStatus {
    /// if `true`, background instance updates have been explicitly disabled.
    pub disabled: bool,

    /// number of instances found with destroyed active VMMs
    pub destroyed_active_vmms: usize,

    /// number of instances found with failed active VMMs
    pub failed_active_vmms: usize,

    /// number of instances found with terminated active migrations
    pub terminated_active_migrations: usize,

    /// number of update sagas started.
    pub sagas_started: usize,

    /// number of sagas completed successfully
    pub sagas_completed: usize,

    /// errors returned by instance update sagas which failed, and the UUID of
    /// the instance which could not be updated.
    pub saga_errors: Vec<(Option<Uuid>, String)>,

    /// errors which occurred while querying the database for instances in need
    /// of updates.
    pub query_errors: Vec<String>,
}

impl InstanceUpdaterStatus {
    pub fn errors(&self) -> usize {
        self.saga_errors.len() + self.query_errors.len()
    }

    pub fn total_instances_found(&self) -> usize {
        self.destroyed_active_vmms
            + self.failed_active_vmms
            + self.terminated_active_migrations
    }
}

/// The status of a `multicast_reconciler` background task activation.
#[derive(Default, Serialize, Deserialize, Debug)]
pub struct MulticastGroupReconcilerStatus {
    /// Whether the multicast reconciler is disabled due to the feature not
    /// being enabled.
    ///
    /// We use disabled here to match other background task status structs.
    pub disabled: bool,
    /// Number of multicast groups transitioned from "Creating" to "Active" state.
    pub groups_created: usize,
    /// Number of multicast groups cleaned up (fully removed after "Deleting").
    pub groups_deleted: usize,
    /// Number of active multicast groups verified on dataplane switches.
    pub groups_verified: usize,
    /// Number of members processed ("Joining"→"Joined", "Left" with
    /// time_deleted→hard-deleted cleanup).
    pub members_processed: usize,
    /// Number of members deleted ("Left" + time_deleted).
    pub members_deleted: usize,
    /// Number of empty groups marked for deletion (implicit deletion).
    pub empty_groups_marked: usize,
    /// Errors that occurred during reconciliation operations.
    pub errors: Vec<String>,
}

impl MulticastGroupReconcilerStatus {
    pub fn total_groups_processed(&self) -> usize {
        self.groups_created + self.groups_deleted + self.groups_verified
    }

    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }
}

/// The status of an `instance_reincarnation` background task activation.
#[derive(Default, Serialize, Deserialize, Debug)]
pub struct InstanceReincarnationStatus {
    /// If `true`, then instance reincarnation has been explicitly disabled by
    /// the config file.
    pub disabled: bool,
    /// Total number of instances in need of reincarnation on this activation.
    /// This is broken down by the reason that the instance needed
    /// reincarnation.
    pub instances_found: BTreeMap<ReincarnationReason, usize>,
    /// UUIDs of instances reincarnated successfully by this activation.
    pub instances_reincarnated: Vec<ReincarnatableInstance>,
    /// UUIDs of instances which changed state before they could be
    /// reincarnated.
    pub changed_state: Vec<ReincarnatableInstance>,
    /// Any errors that occurred while finding instances in need of reincarnation.
    pub errors: Vec<String>,
    /// Errors that occurred while restarting individual instances.
    pub restart_errors: Vec<(ReincarnatableInstance, String)>,
}

impl InstanceReincarnationStatus {
    pub fn total_instances_found(&self) -> usize {
        self.instances_found.values().sum()
    }

    pub fn total_errors(&self) -> usize {
        self.errors.len() + self.restart_errors.len()
    }

    pub fn total_sagas_started(&self) -> usize {
        self.instances_reincarnated.len()
            + self.changed_state.len()
            + self.restart_errors.len()
    }
}

/// Describes a reason why an instance needs reincarnation.
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize, Ord, PartialOrd,
)]
pub enum ReincarnationReason {
    /// The instance is Failed.
    Failed,
    /// A previous instance-start saga for this instance has failed.
    SagaUnwound,
    /// A sled has been evacuated and its instances need to be started again.
    SledEvacuation,
}

impl std::fmt::Display for ReincarnationReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Failed => "instance failed",
            Self::SagaUnwound => "start saga failed",
            Self::SledEvacuation => "sled evacuated",
        })
    }
}

/// An instance eligible for reincarnation
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize, Ord, PartialOrd,
)]
pub struct ReincarnatableInstance {
    /// The instance's UUID
    pub instance_id: Uuid,
    /// Why the instance required reincarnation
    pub reason: ReincarnationReason,
}

impl std::fmt::Display for ReincarnatableInstance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { instance_id, reason } = self;
        write!(f, "{instance_id} ({reason})")
    }
}

/// Describes what happened while attempting to clean up Support Bundles.
#[derive(Debug, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct SupportBundleCleanupReport {
    // Responses from Sled Agents
    pub sled_bundles_deleted_ok: usize,
    pub sled_bundles_deleted_not_found: usize,
    pub sled_bundles_delete_failed: usize,

    // Results from updating our database records
    pub db_destroying_bundles_removed: usize,
    pub db_failing_bundles_updated: usize,
}

/// Identifies what we could or could not store within a support bundle.
///
/// This struct describes facts known by the end of bundle collection: the
/// set of steps that ran and what they produced. Post-collection facts
/// (such as whether the bundle was successfully activated in the database)
/// live on [`SupportBundleActivationReport`], which wraps this struct.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SupportBundleCollectionReport {
    pub bundle: SupportBundleUuid,

    /// All steps taken, alongside their timing information, when collecting the
    /// bundle.
    pub steps: Vec<SupportBundleCollectionStep>,

    /// Set if collection stopped at the bundle's size limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_limit_exceeded: Option<SupportBundleSizeLimitExceeded>,
}

/// Describes a support bundle collection that stopped early because the
/// bundle reached its size limit.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SupportBundleSizeLimitExceeded {
    /// The bundle's size limit.
    pub limit_bytes: ByteCount,
    /// The number of bytes collected into the bundle.
    pub used_bytes: u64,
    /// When the limit was first reached.
    pub exceeded_at: DateTime<Utc>,
    /// Files refused because they would exceed the limit, relative to the
    /// bundle's root, in the order refused.
    pub refused_paths: Vec<String>,
    /// Steps which stopped before finishing.
    pub incomplete_steps: BTreeSet<String>,
    /// Steps which never started because the limit was reached.
    pub skipped_steps: BTreeSet<String>,
}

/// Pairs a [`SupportBundleCollectionReport`] with facts known only after
/// collection finishes, such as whether the bundle was successfully made
/// 'active' in the database.
///
/// This is what the Nexus support-bundle-collector background task emits as
/// its `collection_report`.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SupportBundleActivationReport {
    pub collection: SupportBundleCollectionReport,

    /// True iff the bundle was successfully made 'active' in the database.
    pub activated_in_db_ok: bool,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SupportBundleCollectionStep {
    pub name: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub status: SupportBundleCollectionStepStatus,

    /// Optional structured payload from the step. Steps that have only
    /// pass/fail semantics leave this `None`; steps that can partially
    /// succeed or want to surface counts/errors serialize their detail
    /// struct here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

impl SupportBundleCollectionStep {
    /// Step name constants for the main collection steps.
    ///
    /// These are used both when creating steps and when validating in tests.
    pub const STEP_BUNDLE_ID: &'static str = "bundle id";
    pub const STEP_REASON_FOR_CREATION: &'static str = "reason for creation";
    pub const STEP_RECONFIGURATOR_STATE: &'static str = "reconfigurator state";
    pub const STEP_EREPORTS: &'static str = "ereports";
    pub const STEP_SLED_CUBBY_INFO: &'static str = "sled cubby info";
    pub const STEP_SPAWN_SP_DUMPS: &'static str =
        "spawn steps to query all SP dumps";
    pub const STEP_SPAWN_SP_COMPONENTS: &'static str =
        "spawn steps to query all SP components";
    pub const STEP_SPAWN_SLEDS: &'static str = "spawn steps to query all sleds";
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum SupportBundleCollectionStepStatus {
    Ok,
    Skipped,
    /// The step stopped before finishing, because the bundle reached its
    /// size limit or was cancelled.
    Stopped,
    Failed(String),
}

impl std::fmt::Display for SupportBundleCollectionStepStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        use SupportBundleCollectionStepStatus::*;
        match self {
            Ok => write!(f, "ok"),
            Skipped => write!(f, "skipped"),
            Stopped => write!(f, "stopped"),
            Failed(why) => write!(f, "failed: {why}"),
        }
    }
}

#[derive(Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct SupportBundleEreportStatus {
    /// The total number of ereports found that match the requested filters.
    ///
    /// This may be greater than `n_collected` if some ereports were malformed.
    pub n_found: usize,
    /// The total number of ereports added to the bundle.
    ///
    /// This may be non-zero even if some errors occurred.
    pub n_collected: usize,
    /// Any errors which occurred while collecting ereports. Some errors may be
    /// fatal and result in the termination of ereport collection, while others
    /// may only indicate a failure to collect a particular ereport.
    pub errors: Vec<String>,
}

impl SupportBundleCollectionReport {
    pub fn new(bundle: SupportBundleUuid) -> Self {
        Self { bundle, steps: vec![], size_limit_exceeded: None }
    }
}

/// The status of a `tuf_artifact_replication` background task activation
#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct TufArtifactReplicationStatus {
    pub generation: ArtifactConfigGeneration,
    pub last_run_counters: TufArtifactReplicationCounters,
    pub lifetime_counters: TufArtifactReplicationCounters,
    pub request_debug_ringbuf: Arc<VecDeque<TufArtifactReplicationRequest>>,
    pub local_repos: usize,
}

impl TufArtifactReplicationStatus {
    pub fn last_run_ok(&self) -> bool {
        self.last_run_counters.list_err == 0
            && self.last_run_counters.put_err == 0
            && self.last_run_counters.copy_err == 0
    }
}

#[derive(
    Debug,
    Default,
    Clone,
    Copy,
    Serialize,
    Deserialize,
    PartialEq,
    derive_more::AddAssign,
)]
pub struct TufArtifactReplicationCounters {
    pub put_config_ok: usize,
    pub put_config_err: usize,
    pub list_ok: usize,
    pub list_err: usize,
    pub put_ok: usize,
    pub put_err: usize,
    pub copy_ok: usize,
    pub copy_err: usize,
}

impl TufArtifactReplicationCounters {
    pub fn inc(&mut self, request: &TufArtifactReplicationRequest) {
        match (&request.operation, &request.error) {
            (TufArtifactReplicationOperation::PutConfig { .. }, Some(_)) => {
                self.put_config_err += 1
            }
            (TufArtifactReplicationOperation::PutConfig { .. }, None) => {
                self.put_config_ok += 1
            }
            (TufArtifactReplicationOperation::List, Some(_)) => {
                self.list_err += 1
            }
            (TufArtifactReplicationOperation::List, None) => self.list_ok += 1,
            (TufArtifactReplicationOperation::Put { .. }, Some(_)) => {
                self.put_err += 1
            }
            (TufArtifactReplicationOperation::Put { .. }, None) => {
                self.put_ok += 1
            }
            (TufArtifactReplicationOperation::Copy { .. }, Some(_)) => {
                self.copy_err += 1
            }
            (TufArtifactReplicationOperation::Copy { .. }, None) => {
                self.copy_ok += 1
            }
        }
    }

    pub fn ok(&self) -> usize {
        self.put_config_ok
            .saturating_add(self.list_ok)
            .saturating_add(self.put_ok)
            .saturating_add(self.copy_ok)
    }

    pub fn err(&self) -> usize {
        self.put_config_err
            .saturating_add(self.list_err)
            .saturating_add(self.put_err)
            .saturating_add(self.copy_err)
    }

    pub fn sum(&self) -> usize {
        self.ok().saturating_add(self.err())
    }
}

#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord,
)]
pub struct TufArtifactReplicationRequest {
    pub time: DateTime<Utc>,
    pub target_sled: SledUuid,
    #[serde(flatten)]
    pub operation: TufArtifactReplicationOperation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord,
)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum TufArtifactReplicationOperation {
    PutConfig { generation: ArtifactConfigGeneration },
    List,
    Put { hash: ArtifactHash },
    Copy { hash: ArtifactHash, source_sled: SledUuid },
}

/// High-level status of the TUF repo pruner background task.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum TufRepoPrunerStatus {
    /// The TUF repo pruner is disabled.
    Disabled {
        /// The reason why the pruner is disabled.
        reason: String,
    },
    /// The TUF repo pruner is enabled and ran successfully.
    Enabled(TufRepoPrunerDetails),
}

/// Details about a TUF repo pruner run when the task is enabled.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TufRepoPrunerDetails {
    // Input
    /// how many recent releases we're configured to keep
    pub nkeep_recent_releases: u8,
    /// how many recent uploads we're configured to keep
    pub nkeep_recent_uploads: u8,

    // Output
    /// repos that we're keeping because they're a recent target release
    pub repos_keep_target_release: IdOrdMap<TufRepoInfo>,
    /// repos that we're keeping because they were recently uploaded
    pub repos_keep_recent_uploads: IdOrdMap<TufRepoInfo>,
    /// repo that we're pruning
    pub repo_prune: Option<TufRepoInfo>,
    /// other repos that were eligible for pruning
    pub other_repos_eligible_to_prune: IdOrdMap<TufRepoInfo>,
    /// runtime warnings while attempting to prune repos
    pub warnings: Vec<String>,
}

impl std::fmt::Display for TufRepoPrunerDetails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn print_collection(c: &IdOrdMap<TufRepoInfo>) -> String {
            if c.is_empty() {
                return String::from("none\n");
            }

            let mut rv = String::from("\n");
            for repo in c {
                swriteln!(
                    rv,
                    "        {} ({}, created {})",
                    repo.id,
                    repo.system_version,
                    repo.time_created,
                );
            }

            rv
        }

        // This is indented appropriately for use in `omdb`.
        writeln!(f, "    configuration:")?;
        writeln!(
            f,
            "        nkeep_recent_releases: {}",
            self.nkeep_recent_releases
        )?;
        writeln!(
            f,
            "        nkeep_recent_uploads:  {}",
            self.nkeep_recent_releases
        )?;

        write!(f, "    repo pruned:")?;
        if let Some(pruned) = &self.repo_prune {
            writeln!(
                f,
                " {} ({}, created {})",
                pruned.id, pruned.system_version, pruned.time_created
            )?;
        } else {
            writeln!(f, " none")?;
        }

        write!(
            f,
            "    repos kept because they're recent target releases: {}",
            print_collection(&self.repos_keep_target_release)
        )?;

        write!(
            f,
            "    repos kept because they're recent uploads: {}",
            print_collection(&self.repos_keep_recent_uploads)
        )?;

        write!(
            f,
            "    other repos eligible for pruning: {}",
            print_collection(&self.other_repos_eligible_to_prune)
        )?;

        Ok(())
    }
}

impl std::fmt::Display for TufRepoPrunerStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TufRepoPrunerStatus::Disabled { reason } => {
                writeln!(f, "    status: disabled")?;
                writeln!(f, "    reason: {}", reason)?;
                Ok(())
            }
            TufRepoPrunerStatus::Enabled(details) => {
                writeln!(f, "    status: enabled")?;
                details.fmt(f)
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TufRepoInfo {
    pub id: TufRepoUuid,
    pub system_version: Version,
    pub time_created: DateTime<Utc>,
}

impl IdOrdItem for TufRepoInfo {
    type Key<'a> = &'a TufRepoUuid;

    fn key(&self) -> Self::Key<'_> {
        &self.id
    }

    id_upcast!();
}

/// The status of a `blueprint_rendezvous` background task activation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlueprintRendezvousStatus {
    /// ID of the target blueprint during this activation.
    pub blueprint_id: BlueprintUuid,
    /// Outcome of reconciling sled availability from the blueprint.
    pub sled_blueprint_availability: SledBlueprintAvailabilityRendezvousOutcome,
    /// Outcome of reconciling the dataset rendezvous tables from the blueprint
    /// and inventory.
    pub datasets: DatasetRendezvousOutcome,
}

/// Outcome of reconciling `rendezvous_bp_sled_availability`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SledBlueprintAvailabilityRendezvousOutcome {
    /// Reconciliation ran to completion.
    Reconciled(SledBlueprintAvailabilityRendezvousStats),
    /// Reconciliation failed partway through; rows written before the
    /// failure stay written.
    Error(String),
}

/// Outcome of reconciling the rendezvous dataset tables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatasetRendezvousOutcome {
    /// No inventory collection has been loaded yet, so dataset reconciliation
    /// was skipped. (It needs inventory to confirm a dataset exists before
    /// making it available to other subsystems.)
    NoInventoryCollection,
    /// Reconciliation ran to completion against `inventory_collection_id`.
    Reconciled {
        inventory_collection_id: CollectionUuid,
        stats: DatasetRendezvousStats,
    },
    /// Reconciliation against `inventory_collection_id` failed partway through.
    /// The rows written before the failure stay written.
    Error { inventory_collection_id: CollectionUuid, error: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetRendezvousStats {
    pub debug_dataset: DatasetsRendezvousStats,
    pub crucible_dataset: CrucibleDatasetsRendezvousStats,
    pub local_storage_dataset: DatasetsRendezvousStats,
    pub local_storage_unencrypted_dataset: DatasetsRendezvousStats,
}

/// Stats for a sled availability rendezvous run.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
pub struct SledBlueprintAvailabilityRendezvousStats {
    /// Number of sleds recorded as available for provisioning.
    ///
    /// This can be a fresh row or an update at a newer generation; the
    /// availability value itself may be unchanged.
    pub num_marked_available: usize,

    /// Number of sleds recorded as unavailable for provisioning.
    ///
    /// This can be a fresh row or an update at a newer generation; the
    /// availability value itself may be unchanged.
    pub num_marked_unavailable: usize,

    /// Number of sleds whose row was left as-is.
    ///
    /// This can be for any of the following reasons:
    ///
    /// * The blueprint's update generation wasn't newer.
    /// * The row is already in a terminal state (while the blueprint still
    ///   lists the sled as active).
    /// * A concurrent Nexus won the write.
    pub num_unchanged: usize,

    /// Number of active sleds whose stored row and blueprint entry together
    /// violate the generation invariant (equal generation but different
    /// availability, indicating a planner bug). These rows are left untouched.
    pub num_invariant_violations: usize,

    /// Number of sleds newly moved to the terminal `decommissioned` state.
    pub num_decommissioned: usize,

    /// Number of decommissioned sleds in the blueprint whose row was already a
    /// tombstone (possibly written by a concurrent Nexus during this pass).
    pub num_already_decommissioned: usize,

    /// Number of active rows for sleds the target blueprint doesn't mention.
    /// These are left untouched.
    ///
    /// This can only happen if this Nexus is acting on a stale blueprint that
    /// predates a sled another Nexus already recorded.
    pub num_not_in_blueprint: usize,

    /// Number of decommissioned rows for sleds the target blueprint doesn't
    /// mention. These are terminal tombstones and are left untouched.
    ///
    /// Today the blueprint never prunes decommissioned sleds, so this is
    /// expected to be zero; once it does, this becomes the steady state for
    /// every pruned sled.
    pub num_decommissioned_not_in_blueprint: usize,
}

impl slog::KV for SledBlueprintAvailabilityRendezvousStats {
    fn serialize(
        &self,
        _record: &slog::Record,
        serializer: &mut dyn slog::Serializer,
    ) -> slog::Result {
        let Self {
            num_marked_available,
            num_marked_unavailable,
            num_unchanged,
            num_invariant_violations,
            num_decommissioned,
            num_already_decommissioned,
            num_not_in_blueprint,
            num_decommissioned_not_in_blueprint,
        } = *self;
        serializer
            .emit_usize("num_marked_available".into(), num_marked_available)?;
        serializer.emit_usize(
            "num_marked_unavailable".into(),
            num_marked_unavailable,
        )?;
        serializer.emit_usize("num_unchanged".into(), num_unchanged)?;
        serializer.emit_usize(
            "num_invariant_violations".into(),
            num_invariant_violations,
        )?;
        serializer
            .emit_usize("num_decommissioned".into(), num_decommissioned)?;
        serializer.emit_usize(
            "num_already_decommissioned".into(),
            num_already_decommissioned,
        )?;
        serializer
            .emit_usize("num_not_in_blueprint".into(), num_not_in_blueprint)?;
        serializer.emit_usize(
            "num_decommissioned_not_in_blueprint".into(),
            num_decommissioned_not_in_blueprint,
        )?;
        Ok(())
    }
}

/// Stats for the rendezvous table that stores Crucible datasets
///
/// These were created before reconfigurator so there are less fields than other
/// reconfigurator managed rendezvous tables.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
pub struct CrucibleDatasetsRendezvousStats {
    /// Number of new datasets recorded.
    ///
    /// This is a count of in-service datasets that were also present in
    /// inventory and newly-inserted into the associated table.
    pub num_inserted: usize,
    /// Number of datasets that would have been inserted, except records for
    /// them already existed.
    pub num_already_exist: usize,
    /// Number of datasets that the current blueprint says are in-service, but
    /// we did not attempt to insert them because they're not present in the
    /// latest inventory collection.
    pub num_not_in_inventory: usize,
}

impl slog::KV for CrucibleDatasetsRendezvousStats {
    fn serialize(
        &self,
        _record: &slog::Record,
        serializer: &mut dyn slog::Serializer,
    ) -> slog::Result {
        let Self { num_inserted, num_already_exist, num_not_in_inventory } =
            *self;
        serializer.emit_usize("num_inserted".into(), num_inserted)?;
        serializer.emit_usize("num_already_exist".into(), num_already_exist)?;
        serializer
            .emit_usize("num_not_in_inventory".into(), num_not_in_inventory)?;
        Ok(())
    }
}

/// Stats for rendezvous tables
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
pub struct DatasetsRendezvousStats {
    /// Number of new datasets recorded.
    ///
    /// This is a count of in-service datasets that were also present in
    /// inventory and newly-inserted into their table.
    pub num_inserted: usize,

    /// Number of datasets that would have been inserted, except records for
    /// them already existed.
    pub num_already_exist: usize,

    /// Number of datasets that the current blueprint says are in-service, but
    /// we did not attempt to insert them because they're not present in the
    /// latest inventory collection.
    pub num_not_in_inventory: usize,

    /// Number of datasets that we tombstoned based on their disposition in the
    /// current blueprint being expunged.
    pub num_tombstoned: usize,

    /// Number of datasets that we would have tombstoned, except they were
    /// already tombstoned or deleted.
    pub num_already_tombstoned: usize,
}

impl slog::KV for DatasetsRendezvousStats {
    fn serialize(
        &self,
        _record: &slog::Record,
        serializer: &mut dyn slog::Serializer,
    ) -> slog::Result {
        let Self {
            num_inserted,
            num_already_exist,
            num_not_in_inventory,
            num_tombstoned,
            num_already_tombstoned,
        } = *self;
        serializer.emit_usize("num_inserted".into(), num_inserted)?;
        serializer.emit_usize("num_already_exist".into(), num_already_exist)?;
        serializer
            .emit_usize("num_not_in_inventory".into(), num_not_in_inventory)?;
        serializer.emit_usize("num_tombstoned".into(), num_tombstoned)?;
        serializer.emit_usize(
            "num_already_tombstoned".into(),
            num_already_tombstoned,
        )?;
        Ok(())
    }
}

/// The status of an `inventory_load` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum InventoryLoadStatus {
    /// An error occurred.
    Error(String),

    /// We have no collections.
    NoCollections,

    /// We've loaded the most recent collection as of `time_loaded`.
    Loaded {
        collection_id: CollectionUuid,
        time_started: DateTime<Utc>,
        time_loaded: DateTime<Utc>,
    },
}

/// Most recent results from this Nexus's `blueprint_planner` background task
///
/// The task publishes this over a watch channel so that other parts of Nexus
/// (e.g., the update status endpoint) can report what the system is doing.
#[derive(Clone, Debug)]
pub enum BlueprintPlannerLatest {
    /// the planner has not run since this Nexus started
    NotYetRun { time_created: DateTime<Utc> },
    /// the most recent planner activation succeeded
    Succeeded {
        time_planned: DateTime<Utc>,

        /// id of the target blueprint after this planning run
        ///
        /// If the planner made a new blueprint the target, this is that
        /// blueprint.  If the planner produced a blueprint that was equivalent
        /// to the current target blueprint, then this is the current target
        /// blueprint id.  In both cases, this represents the latest target
        /// blueprint as of this planning run.
        blueprint_id: BlueprintUuid,

        /// planning report from the last planner run
        ///
        /// Intuitively, this goes with blueprint `blueprint_id`, but that's not
        /// strictly true.  This is always the report from the blueprint that
        /// the planner generated.  If that blueprint differed from its parent
        /// (the target blueprint when the planner started), then `blueprint_id`
        /// is the id of the new blueprint and this report is indeed the report
        /// from generating that blueprint.  However, if the planner generated a
        /// blueprint that was equivalent to the target blueprint, then
        /// `blueprint_id` refers to that target blueprint but this planning
        /// report refers to the second, equivalent blueprint.  The assumption
        /// is that it's equivalent for most purposes because the blueprints
        /// themselves are equivalent.
        report: Arc<PlanningReport>,
    },
    /// the most recent planner activation did not produce a usable plan
    Failed { time_planned: DateTime<Utc>, reason: PlannerFailure },
}

/// Why a planner activation did not produce a usable plan
#[derive(Clone, Debug, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(derive(strum::EnumIter))]
pub enum PlannerFailure {
    /// automatic blueprint planning is disabled
    Disabled,
    /// the reconfigurator config has not been loaded yet
    ConfigNotYetLoaded,
    /// the system has reached its limit on the number of blueprints
    LimitReached { limit: u64 },
    /// some other error occurred
    Error(String),
}

impl BlueprintPlannerLatest {
    /// Returns a value for a planner that has not yet run
    pub fn not_yet_run() -> BlueprintPlannerLatest {
        BlueprintPlannerLatest::NotYetRun { time_created: Utc::now() }
    }

    /// Returns when this value was last updated
    ///
    /// This is when the planner activation described by this value started or,
    /// if the planner has not yet run, when this value was created.
    pub fn time_updated(&self) -> DateTime<Utc> {
        match self {
            BlueprintPlannerLatest::NotYetRun { time_created } => *time_created,
            BlueprintPlannerLatest::Succeeded { time_planned, .. }
            | BlueprintPlannerLatest::Failed { time_planned, .. } => {
                *time_planned
            }
        }
    }

    /// Updates this value to reflect the outcome of a planner activation
    ///
    /// `time_planned` is when the activation started.
    pub fn record_activation(
        &mut self,
        time_planned: DateTime<Utc>,
        status: &BlueprintPlannerStatus,
    ) {
        *self = match status {
            BlueprintPlannerStatus::Disabled => {
                BlueprintPlannerLatest::Failed {
                    time_planned,
                    reason: PlannerFailure::Disabled,
                }
            }
            BlueprintPlannerStatus::ConfigNotYetLoaded => {
                BlueprintPlannerLatest::Failed {
                    time_planned,
                    reason: PlannerFailure::ConfigNotYetLoaded,
                }
            }
            BlueprintPlannerStatus::Error(error) => {
                BlueprintPlannerLatest::Failed {
                    time_planned,
                    reason: PlannerFailure::Error(error.clone()),
                }
            }
            // In this case, the planner produced a report, but the blueprint
            // it describes did not become the target and no other planner will
            // make progress either.  The report would describe changes that are
            // not actually happening.
            BlueprintPlannerStatus::LimitReached { limit, report: _ } => {
                BlueprintPlannerLatest::Failed {
                    time_planned,
                    reason: PlannerFailure::LimitReached { limit: *limit },
                }
            }
            // Another Nexus made a different blueprint the target before we
            // could make ours the target.  Our report may not describe what
            // the system is actually doing, so we keep whatever we had before.
            // That may be a step behind, but it's not incorrect, and it will
            // be replaced as soon as the planner runs again from the new
            // target (which should happen within seconds, since a new target
            // activates the planner).
            BlueprintPlannerStatus::LostRace { .. } => return,
            BlueprintPlannerStatus::Unchanged {
                parent_blueprint_id: blueprint_id,
                report,
                ..
            }
            | BlueprintPlannerStatus::Targeted {
                blueprint_id, report, ..
            } => BlueprintPlannerLatest::Succeeded {
                time_planned,
                blueprint_id: *blueprint_id,
                report: Arc::clone(report),
            },
        };
    }
}

/// The status of a `blueprint_planner` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum BlueprintPlannerStatus {
    /// Automatic blueprint planning has been explicitly disabled
    /// by the config file.
    Disabled,

    /// The reconfigurator config has not been loaded yet, so the planner did
    /// not run.
    ///
    /// This is expected briefly after Nexus starts up.
    ConfigNotYetLoaded,

    /// The blueprint limit was reached, so automatic blueprint planning was
    /// disabled.
    ///
    /// `report` contains what was planned.
    LimitReached { limit: u64, report: Arc<PlanningReport> },

    /// An error occurred during planning or blueprint insertion.
    Error(String),

    /// Planning produced a blueprint identital to the current target,
    /// so we threw it away and did nothing.
    Unchanged {
        parent_blueprint_id: BlueprintUuid,
        report: Arc<PlanningReport>,
        blueprint_count: u64,
        limit: u64,
    },

    /// Planning produced a new blueprint, but another Nexus made a different
    /// blueprint the target first, so we deleted ours.
    ///
    /// This is expected when multiple Nexus instances plan concurrently.  If
    /// we failed to make the new blueprint the target for any other reason,
    /// the status is `Error` instead.
    LostRace {
        parent_blueprint_id: BlueprintUuid,
        report: Arc<PlanningReport>,
        blueprint_count: u64,
        limit: u64,
    },

    /// Planing succeeded, and we saved and made the new blueprint the
    /// current target.
    Targeted {
        parent_blueprint_id: BlueprintUuid,
        blueprint_id: BlueprintUuid,
        report: Arc<PlanningReport>,
        blueprint_count: u64,
        limit: u64,
    },
}

/// High-level status of the blueprint pruner background task.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum BlueprintPrunerStatus {
    /// The blueprint pruner is disabled.
    Disabled {
        /// The reason why the pruner is disabled.
        reason: String,
    },
    /// The blueprint pruner is enabled and ran successfully.
    Enabled(BlueprintPrunerDetails),
}

impl std::fmt::Display for BlueprintPrunerStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BlueprintPrunerStatus::Disabled { reason } => {
                writeln!(f, "    status: disabled")?;
                writeln!(f, "    reason: {}", reason)?;
                Ok(())
            }
            BlueprintPrunerStatus::Enabled(details) => {
                writeln!(f, "    status: enabled")?;
                details.fmt(f)
            }
        }
    }
}

/// The status of a `blueprint_pruner` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BlueprintPrunerDetails {
    /// count of blueprints that were kept by policy
    ///
    /// More may be kept because of an error or because the maximum number
    /// deleted per activation was hit.
    pub nkept_by_policy: usize,
    /// blueprints deleted
    pub deleted: Vec<DeletedBlueprint>,
    /// count of `bp_target` rows that were determined to be removable
    pub ntargets_removable: usize,
    /// count of `bp_target` rows deleted
    pub ntargets_deleted: usize,
    /// errors encountered while pruning
    ///
    /// Note that errors may have been encountered while some blueprints and
    /// `bp_target` rows were also deleted.
    pub errors: Vec<String>,
}

impl std::fmt::Display for BlueprintPrunerDetails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "    blueprints kept by policy: {}", self.nkept_by_policy)?;
        writeln!(
            f,
            "    bp_target rows that can be deleted: {}",
            self.ntargets_removable
        )?;
        writeln!(f, "    bp_target rows deleted: {}", self.ntargets_deleted)?;
        writeln!(f, "    blueprints deleted: {}", self.deleted.len())?;
        for b in &self.deleted {
            writeln!(
                f,
                "        {} (made target at {})",
                b.id,
                humantime::format_rfc3339_millis(b.time_made_target.into())
            )?;
        }
        writeln!(f, "    errors: {}", self.errors.len())?;
        for w in &self.errors {
            writeln!(f, "        {}", w)?;
        }
        Ok(())
    }
}

impl slog::KV for BlueprintPrunerDetails {
    fn serialize(
        &self,
        _record: &slog::Record,
        serializer: &mut dyn slog::Serializer,
    ) -> slog::Result {
        let Self {
            nkept_by_policy,
            deleted,
            ntargets_removable,
            ntargets_deleted,
            errors,
        } = self;

        serializer
            .emit_usize(Key::from("nkept_by_policy"), *nkept_by_policy)?;
        serializer
            .emit_usize(Key::from("ntargets_removable"), *ntargets_removable)?;
        serializer
            .emit_usize(Key::from("ntargets_deleted"), *ntargets_deleted)?;
        // slog does not support nested values out-of-the-box so we settle for
        // just the counts for now.
        serializer.emit_usize(Key::from("ndeleted"), deleted.len())?;
        serializer.emit_usize(Key::from("nerrors"), errors.len())?;
        Ok(())
    }
}

/// Describes a blueprint that was deleted by the pruner task
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DeletedBlueprint {
    pub id: BlueprintUuid,
    pub time_made_target: DateTime<Utc>,
}

/// The status of a `alert_dispatcher` background task activation.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct AlertDispatcherStatus {
    pub globs_reprocessed: BTreeMap<AlertReceiverUuid, ReprocessedGlobs>,

    pub glob_version: semver::Version,

    /// The alerts dispatched on this activation.
    pub dispatched: Vec<AlertDispatched>,

    /// Alerts  which did not have receivers.
    pub no_receivers: Vec<AlertUuid>,

    /// Any errors that occurred during activation.
    pub errors: Vec<String>,
}

type ReprocessedGlobs = BTreeMap<String, Result<AlertGlobStatus, String>>;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum AlertGlobStatus {
    AlreadyReprocessed,
    Reprocessed {
        created: usize,
        deleted: usize,
        prev_version: Option<semver::Version>,
    },
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct AlertDispatched {
    pub alert_id: AlertUuid,
    pub subscribed: usize,
    pub dispatched: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookDeliveratorStatus {
    pub by_rx: BTreeMap<AlertReceiverUuid, WebhookRxDeliveryStatus>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WebhookRxDeliveryStatus {
    pub ready: usize,
    pub delivered_ok: usize,
    pub already_delivered: usize,
    pub in_progress: usize,
    pub failed_deliveries: Vec<WebhookDeliveryFailure>,
    pub delivery_errors: BTreeMap<WebhookDeliveryUuid, String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookDeliveryFailure {
    pub delivery_id: WebhookDeliveryUuid,
    pub alert_id: AlertUuid,
    pub attempt: usize,
    pub result: alert::WebhookDeliveryAttemptResult,
    pub response_status: Option<u16>,
    pub response_duration: Option<chrono::TimeDelta>,
}

/// The status of a `read_only_region_replacement_start` background task
/// activation
#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct ReadOnlyRegionReplacementStartStatus {
    pub requests_created_ok: Vec<String>,
    pub errors: Vec<String>,
}

#[derive(Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct SpEreportIngesterStatus {
    /// If `true`, then ereport ingestion has been explicitly disabled by
    /// the config file.
    pub disabled: bool,
    pub sps: Vec<SpEreporterStatus>,
    /// Total number of present SPs discovered via ignition.
    pub sps_found: usize,
    pub sps_not_present: usize,
    pub errors: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct SpEreporterStatus {
    pub sp_type: SpType,
    pub slot: u16,
    pub ignition_type: gateway_types::ignition::SpIgnitionSystemType,
    #[serde(flatten)]
    pub status: EreporterStatus,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct EreporterStatus {
    /// the UUID of the rack in which this thing lives.
    pub rack_id: RackUuid,
    /// total number of ereports received from this reporter
    pub ereports_received: usize,
    /// number of new ereports ingested from this reporter (this may be less
    /// than `ereports_received` if some ereports were collected by another
    /// Nexus)
    pub new_ereports: usize,
    /// total number of HTTP requests sent.
    pub requests: usize,
    pub errors: Vec<String>,
}

/// The status of a `fm_config_loader` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum FmConfigLoadStatus {
    /// An error occurred querying the database.
    Error(String),

    /// The latest config override in the database could not be converted to
    /// the domain type. The previously loaded config (or the default, if no
    /// config was previously loaded) is still in effect.
    LatestConfigInvalid {
        /// What's wrong with it?
        error: String,
        fallback: CurrentFmConfig,
    },

    /// A fault management configuration was loaded (as of `time_loaded`).
    Loaded(CurrentFmConfig),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CurrentFmConfig {
    /// The current configuration.
    pub config: crate::fm::FmConfigView,
    /// The time at which the current config was loaded.
    pub time_loaded: DateTime<Utc>,
    /// Whether the config was updated in this activation.
    pub updated: bool,
}

/// The status of a `fm_sitrep_loader` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum SitrepLoadStatus {
    /// An error occurred.
    Error(String),

    /// There is no current sitrep.
    NoSitrep,

    /// We've loaded the most recent sitrep as of `time_loaded`.
    Loaded { version: crate::fm::SitrepVersion, time_loaded: DateTime<Utc> },
}

/// The status of a `fm_sitrep_gc` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SitrepGcStatus {
    /// If `true`, then sitrep garbage collection has been explicitly disabled
    /// by the config file.
    #[serde(default)]
    pub disabled: bool,
    pub orphaned_sitreps_deleted: usize,
    pub sitrep_metadata_batches: usize,
    pub batch_size: u32,
    /// Per-child-table statistics, keyed by table name.
    pub child_tables: BTreeMap<String, fm_sitrep_gc::ChildTableGcStats>,
    pub errors: Vec<String>,
}

pub mod fm_sitrep_gc {
    use super::*;

    /// Per-child-table GC statistics, used by [`SitrepGcStatus`].
    #[derive(
        Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq,
    )]
    pub struct ChildTableGcStats {
        pub rows_deleted: usize,
        pub batches: usize,
    }
}

/// The status of a `fm_sitrep_history_pruner` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum SitrepHistoryPrunerStatus {
    /// The FM config has not yet been loaded from the database, so the pruning
    /// task is waiting for the config to be available.
    WaitingForConfig,
    /// The pruning task has activated normally.
    Activated {
        /// The configuration values used for this pruning pass.
        cfg: crate::fm::FmConfig,
        /// The maximum number of history table entries deleted per query.
        batch_size: u32,
        /// Tracks how many sitreps were deleted during this activation.
        pruned: fm_sitrep_history_pruner::SitrepsPruned,
        /// The outcome of this activation (i.e. why it ended, and the last
        /// observed history table count).
        outcome: fm_sitrep_history_pruner::Outcome,
    },
}

pub mod fm_sitrep_history_pruner {
    use super::*;

    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub struct SitrepsPruned {
        /// The number of batched delete queries executed by this activation.
        pub batches: usize,
        /// The total number of history table entries deleted by this
        /// activation, across all batches.
        pub total: usize,
        /// The range of sitrep versions deleted by this activation
        /// (oldest..=newest), if any were deleted.
        pub versions: Option<std::ops::RangeInclusive<u32>>,
    }

    /// Describes how a `fm_sitrep_history_pruner` activation ended.
    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub enum Outcome {
        /// The history table was already within the limit (with `count`
        /// entries), so nothing was deleted.
        NotPruned { count: u64 },
        /// Entries were pruned from the history table, which is now within
        /// the limit (with `count` entries remaining). The details of what
        /// was pruned are recorded in [`SitrepsPruned`].
        Pruned { count: u64 },
        /// A pruning query failed. Any batches that completed before the
        /// error still happened, and are recorded in
        /// [`SitrepsPruned`].
        Error(String),
    }
}

/// The status of a `fm_analysis` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct FmAnalysisStatus {
    pub parent_sitrep_id: Option<SitrepUuid>,
    pub inv_collection_id: Option<CollectionUuid>,
    /// Ereport classes that *this* Nexus's diagnosis engine consumes
    /// (per `nexus_fm::diagnosis::known_ereport_classes`). Recorded here so
    /// an operator interpreting the activation outcome can see what the
    /// loader was configured to surface — e.g. whether `RanAnalysis`
    /// produced no new ereports because the set is empty vs. because
    /// nothing matched.
    pub known_classes: Vec<String>,
    pub outcome: fm_analysis::Outcome,
    /// Errors encountered during analysis which did *not* prevent the analysis
    /// step from completing.
    pub warnings: Vec<String>,
}

pub mod fm_analysis {
    use super::*;
    use crate::fm::FmConfigSource;
    use iddqd::{IdOrdItem, IdOrdMap};
    use std::num::{NonZeroU32, NonZeroU64};
    use std::time::Duration;

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub struct PreparationStatus {
        /// The total duration of this preparation phase.
        pub total_duration: Duration,
        /// The status of each preparation step that ran during this preparation
        /// phase.
        #[serde(default)]
        pub steps: IdOrdMap<PreparationStepStatus>,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
    pub struct PreparationStepStatus {
        pub name: String,
        /// How long each input-loading step took to complete, whether it
        /// succeeded or failed.
        ///
        /// Steps run concurrently, so these durations overlap, and their sum
        /// may exceed the wall-clock time spent preparing inputs.
        pub duration: Duration,
        /// Errors encountered during the preparation step which did *not*
        /// prevent preparation from completing successfully.
        pub warnings: Vec<String>,
    }

    impl IdOrdItem for PreparationStepStatus {
        type Key<'a> = &'a str;

        fn key(&self) -> Self::Key<'_> {
            &self.name
        }

        iddqd::id_upcast!();
    }

    impl std::fmt::Display for PreparationStatus {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let Self { total_duration, steps } = self;
            let name_width =
                steps.iter().map(|step| step.name.len()).max().unwrap_or(0);
            if steps.iter().any(|step| !step.warnings.is_empty()) {
                writeln!(
                    f,
                    "/!\\ non-fatal errors preparing analysis inputs:"
                )?;
                for step in steps {
                    for warning in &step.warnings {
                        writeln!(f, "      > {}: {warning}", step.name)?;
                    }
                }
            }
            writeln!(
                f,
                "    input preparation took {}ms",
                total_duration.as_millis()
            )?;
            for PreparationStepStatus { name, duration, warnings: _ } in steps {
                writeln!(
                    f,
                    "      {name}:{:pad$}{}ms",
                    "",
                    duration.as_millis(),
                    pad = name_width - name.len() + 1,
                )?;
            }
            Ok(())
        }
    }

    /// Describes why preparing analysis inputs failed.
    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub enum PreparationFailure {
        /// One or more input-loading steps failed. Each failed step is
        /// recorded with its error; steps which succeeded are absent.
        StepsFailed(BTreeMap<String, String>),
        /// Every input-loading step succeeded, but the loaded inputs could
        /// not be assembled into analysis inputs.
        InvalidInputs(String),
    }

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    #[allow(clippy::large_enum_variant)]
    pub enum Outcome {
        /// The task is disabled by config.
        Disabled(FmConfigSource),

        /// Fault management analysis was not performed, as the fault
        /// management configuration has not yet been loaded from the
        /// database.
        WaitingForConfig,

        /// Fault management analysis was not performed, as no inventory
        /// collection has been loaded.
        WaitingForInventory,

        /// Fault management analysis was not performed, as the currently-loaded
        /// inventory collection was collected prior to the earliest newer start
        /// time indicated by the current sitrep.
        WaitingForNewerInventory(crate::fm::InventoryStale),

        /// Preparing analysis input failed.
        PreparationError {
            /// Warnings and timings from any input-loading steps which ran.
            prep_status: PreparationStatus,
            failure: PreparationFailure,
        },

        /// Preparation succeeded and analysis was performed.
        RanAnalysis {
            prep_status: PreparationStatus,
            analysis_status: AnalysisStatus,
        },
    }

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub struct AnalysisStatus {
        pub start_time: DateTime<Utc>,
        pub end_time: DateTime<Utc>,
        pub outcome: AnalysisOutcome,
        pub capacity: Option<SitrepCapacity>,
    }

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub struct SitrepCapacity {
        pub count: u64,
        pub limit: NonZeroU32,
    }

    impl SitrepCapacity {
        // NOTE(eliza): this _could_ be implemented as a float to get a couple
        // decimal places, but I don't really think we need to be that precise,
        // and matching on ranges nicely is cute...
        pub fn usage_percent(&self) -> u64 {
            self.count.saturating_mul(100) / NonZeroU64::from(self.limit)
        }
    }

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub enum AnalysisOutcome {
        /// An error occurred during analysis.
        Error(String),

        /// Analysis produced a sitrep identical to the current sitrep,
        /// so we threw it away and did nothing.
        Unchanged,

        /// Analysis produced a new sitrep, but the sitrep limit has been
        /// reached, so it was not written to the database.
        LimitReached { limit: NonZeroU32 },

        /// Analysis produced a new sitrep, but we failed to make it
        /// the current sitrep.
        CommitFailed { sitrep_id: SitrepUuid, error: String },

        /// Analysis produced a new sitrep, but the parent sitrep was out of
        /// date, so it was not committed.
        NotCommitted { sitrep_id: SitrepUuid },

        /// Analysis produced a new sitrep, which was saved and made the current
        /// sitrep.
        Committed { sitrep_id: SitrepUuid },
    }
}

/// The status of a `fm_rendezvous` background task activation.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct FmRendezvousStatus {
    pub sitrep_id: Option<SitrepUuid>,
    pub problems:
        fm_rendezvous::OpStatus<Arc<fm_rendezvous::ProblemRendezvousStatus>>,
    pub alerts: fm_rendezvous::OpStatus<fm_rendezvous::AlertCreationStatus>,
    pub support_bundles:
        fm_rendezvous::OpStatus<fm_rendezvous::SupportBundleCreationStatus>,
    pub ereport_marking:
        fm_rendezvous::OpStatus<fm_rendezvous::EreportMarkingStatus>,
    pub alert_marker_gc: fm_rendezvous::OpStatus<fm_rendezvous::MarkerGcStatus>,
    pub support_bundle_marker_gc:
        fm_rendezvous::OpStatus<fm_rendezvous::MarkerGcStatus>,
    pub problem_marker_gc:
        fm_rendezvous::OpStatus<fm_rendezvous::MarkerGcStatus>,
}

impl FmRendezvousStatus {
    /// Returns `true` if any operation in this activation observed that the
    /// task's sitrep is older than the current sitrep in the database.
    pub fn stale_sitrep_detected(&self) -> bool {
        // Destructured exhaustively so that adding an op to this struct fails
        // to compile until it is explicitly handled here.
        let Self {
            sitrep_id: _,
            problems,
            alerts,
            support_bundles,
            ereport_marking,
            alert_marker_gc,
            support_bundle_marker_gc,
            problem_marker_gc,
        } = self;
        problems.is_stale_sitrep()
            || alerts.is_stale_sitrep()
            || support_bundles.is_stale_sitrep()
            || ereport_marking.is_stale_sitrep()
            || alert_marker_gc.is_stale_sitrep()
            || support_bundle_marker_gc.is_stale_sitrep()
            || problem_marker_gc.is_stale_sitrep()
    }
}

pub mod fm_rendezvous {
    use super::*;
    use omicron_generation_kinds::ProblemRevNum;

    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub enum OpStatus<T> {
        /// The operation was not started (typically because no current sitrep
        /// was loaded).
        #[default]
        Skipped,
        /// The operation was started. See [`ExecutedOpStatus::result`] for
        /// whether it ran to completion, and [`ExecutedOpStatus::errors`] for
        /// failures of individual items.
        Executed(ExecutedOpStatus<T>),
    }

    impl<T> OpStatus<T> {
        /// Returns `true` if this operation was aborted due to discovering that
        /// the sitrep it was executing was out of date.
        pub fn is_stale_sitrep(&self) -> bool {
            match self {
                OpStatus::Skipped => false,
                OpStatus::Executed(status) => {
                    status.result == OpResult::StaleSitrep
                }
            }
        }
    }

    impl<T> From<ExecutedOpStatus<T>> for OpStatus<T> {
        fn from(status: ExecutedOpStatus<T>) -> Self {
            OpStatus::Executed(status)
        }
    }

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub struct ExecutedOpStatus<T> {
        /// When the operation's task started executing it.
        pub start: DateTime<Utc>,
        /// When the operation finished, either by completing or by stopping
        /// early on a stale sitrep.
        pub end: DateTime<Utc>,
        pub result: OpResult,
        pub details: T,

        /// Errors that occurred during this operation.
        ///
        /// An error here does not indicate that the entire operation was
        /// stopped. These errors may be specific to one or more individual
        /// resources created by this operation.
        pub errors: Vec<String>,
    }

    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub enum OpResult {
        /// The operation ran to completion without encountering a stale sitrep.
        ///
        /// Some individual tasks within the operation may have failed. Check
        /// the `errors` field to determine if any errors occurred.
        Completed,
        /// The operation stopped early because a `SitrepGuardedInsert`
        /// determined that the rendezvous task's sitrep is older than the
        /// current sitrep in the database. Any work remaining at the time this
        /// was observed was skipped. A subsequent activation with a
        /// fresher sitrep will perform the remaining work.
        StaleSitrep,
    }

    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub struct AlertCreationStatus {
        /// The total number of alerts requested by the current sitrep.
        pub total_alerts_requested: usize,
        /// The total number of alerts which were *first* requested in the current sitrep.
        pub current_sitrep_alerts_requested: usize,
        /// The number of alerts created by this activation.
        pub alerts_created: usize,
        /// The number of alerts that were already created by an earlier
        /// activation (the `SitrepGuardedInsert` short-circuited on the
        /// `rendezvous_alert_created` marker).
        pub alerts_already_existed: usize,
        /// The number of requested alerts not created because they are linked
        /// to one or more active problems at revisions that have not yet been
        /// published.
        ///
        /// This happens when the problem rendezvous operation created or
        /// fetched the problem, but could not publish the linked revision. This
        /// includes problems that have not been published at all (i.e. problems
        /// where the current revision is zero). Subsequent activations will
        /// retry revisions, and the alerts will be retried along with them.
        pub waiting_for_unpublished_revisions: usize,

        /// The number of requested alerts not created because this activation
        /// *could not determine* whether the revision of one or more active
        /// problems at which the alert was linked has been published.
        ///
        /// This happens when the problem rendezvous operation either failed to
        /// create or fetch the problem, or stopped early because its sitrep was
        /// stale and did not ensure that the problem's revisions has been
        /// published. See the problem rendezvous operation's errors for more
        /// details.
        ///
        /// Note that these revisions may well have been published by an
        /// earlier activation, and the alerts may also have already been
        /// created. This activation, however, did not do anything with them.
        pub waiting_for_unknown_problems: usize,
    }

    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub struct ProblemRendezvousStatus {
        /// The number of problems in the current sitrep.
        pub total_problems_requested: usize,
        /// Of those, the number which were *first* requested in the current
        /// sitrep (rather than carried forward from an ancestor).
        pub current_sitrep_problems_requested: usize,
        /// What this activation did for each problem it got to.
        ///
        /// If the activation stopped early because its sitrep was stale, the
        /// problems it didn't get to aren't in here.
        pub problems: IdOrdMap<ProblemStatus>,
    }

    /// What one activation of FM rendezvous did for one problem.
    #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub struct ProblemStatus {
        pub problem_id: ProblemUuid,
        /// The current state of the problem record, as determined by the
        /// activation's attempt to create or look it up.
        pub record: ProblemRecord,
        /// If `Some`, an error was encountered while ensuring that this problem
        /// is up to date with the sitrep.
        ///
        /// If this is `None`, the problem was updated successfully to its
        /// latest requested revision. If this is `Some`, some work requested
        /// for this problem may still have completed successfully before the
        /// error was encountered. Other fields in this problem's status
        /// indicate whether rendezvous succeeded partially.
        pub ensure_error: Option<String>,
        /// The latest revision of the problem in the sitrep.
        pub latest_revision: ProblemRevNum,
        /// The number of revisions this activation created.
        pub revisions_created: usize,
        /// The number of revisions this activation made current.
        pub revisions_made_current: usize,
        /// The number of alert links this activation created.
        pub alert_links_created: usize,
        /// The number of support bundle links this activation created.
        pub support_bundle_links_created: usize,
        /// Any records requested for revisions of this problem that don't exist
        /// in the sitrep. This implies a bug in the FM analysis task.
        pub records_for_missing_revisions: Vec<String>,
    }

    impl ProblemStatus {
        pub fn new(problem_id: ProblemUuid) -> Self {
            Self {
                problem_id,
                record: ProblemRecord::Unknown,
                latest_revision: ProblemRevNum::ZERO,
                revisions_created: 0,
                revisions_made_current: 0,
                alert_links_created: 0,
                support_bundle_links_created: 0,
                records_for_missing_revisions: Vec::new(),
                ensure_error: None,
            }
        }
    }

    impl IdOrdItem for ProblemStatus {
        type Key<'a> = &'a ProblemUuid;
        fn key(&self) -> Self::Key<'_> {
            &self.problem_id
        }

        id_upcast!();
    }

    /// The state of the externally visible problem record as understood
    /// by this activation.
    ///
    /// The `current_revision` field in the `Created` and `AlreadyCreated`
    /// variants contains the most recent revision number made current when this
    /// activation finished work related to the problem. This may be less than
    /// the problem's highest requested revision number in the sitrep, if some
    /// revisions were not created and made current successfully.
    #[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
    pub enum ProblemRecord {
        /// This activation created the problem record.
        Created { current_revision: ProblemRevNum },
        /// An earlier activation (or another Nexus) created the problem
        /// record, and this activation fetched it.
        AlreadyCreated { current_revision: ProblemRevNum },
        /// The problem has been deleted, so we stopped creating records for
        /// it.
        Deleted,
        /// This activation doesn't know the problem record's current
        /// revision, because an error occurred while creating or fetching
        /// the record. See the errors for this activation for more details.
        Unknown,
    }

    impl ProblemRecord {
        /// Returns the problem's current revision, if it is known.
        pub fn current_revision(&self) -> Option<ProblemRevNum> {
            match *self {
                Self::Created { current_revision }
                | Self::AlreadyCreated { current_revision } => {
                    Some(current_revision)
                }
                Self::Deleted | Self::Unknown => None,
            }
        }

        /// Returns `true` if this activation was able to ensure that the
        /// problem record itself has been *published*.
        ///
        /// A problem is considered published if it has been visible in the
        /// external API at some point. This is the case if either the problem
        /// record exists and has a non-zero current revision which also exists,
        /// or if the problem record was previously published and has since been
        /// deleted. If a problem has been published, any other external API
        /// objects which depend on it may be created.
        ///
        /// A *revision* of a problem is published once the problem's current
        /// revision number is at least that revision's number, and a problem is
        /// published once any of its revisions is published. This is the case
        /// if either the problem record exists and has a non-zero current
        /// revision, or if the problem record was previously published and has
        /// since been deleted. If this function returns `true`, it indicates
        /// that the problem record itself is published, but a given later
        /// revision may not have been published yet.
        ///
        /// If this returns `false`, either the problem record has been created
        /// but has not been published yet (its current revision is zero), or,
        /// if the record is [`ProblemRecord::Unknown`], this activation was
        /// unable to ensure the record exists.
        pub fn has_been_published(&self) -> bool {
            match *self {
                Self::Deleted => true,
                Self::Created { current_revision }
                | Self::AlreadyCreated { current_revision } => {
                    current_revision > ProblemRevNum::ZERO
                }
                Self::Unknown => false,
            }
        }
    }

    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub struct SupportBundleCreationStatus {
        /// The number of support bundle requests in the current sitrep.
        pub total_bundles_requested: usize,
        /// Of those, the number which were *first* requested in the current
        /// sitrep (rather than carried forward from an ancestor).
        pub current_sitrep_bundles_requested: usize,
        /// The number of support bundles created by this activation.
        pub bundles_created: usize,
        /// The number of support bundles that were already created by an
        /// earlier activation (the `SitrepGuardedInsert` short-circuited on
        /// the `rendezvous_support_bundle_created` marker).
        pub bundles_already_existed: usize,
    }

    /// Per-activation statistics for a `rendezvous_*_created` marker-table
    /// GC sweep.
    ///
    /// Used for both `rendezvous_alert_created` and
    /// `rendezvous_support_bundle_created` since the shape is identical.
    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub struct MarkerGcStatus {
        /// Number of marker rows deleted by this activation's sweep.
        pub rows_deleted: usize,
        /// Number of pages the sweep executed.
        pub batches: usize,
    }

    #[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
    pub struct EreportMarkingStatus {
        pub batch_size: usize,
        pub batches: usize,
        /// The total number of ereports included in the current sitrep.
        pub total_ereports_in_sitrep: usize,
        /// The number of ereports that were not already marked as seen.
        pub ereports_not_marked_in_sitrep: usize,
        /// Ereports marked as seen during this activation.
        ///
        /// The difference between `ereports_not_already_marked` and
        /// `ereports_marked_seen` is the number of ereports that were already
        /// marked as seen by other activations of this task since the ereports were
        /// loaded from the database.
        pub ereports_marked_seen: usize,
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProbeError {
    /// ID of the sled we failed to send a probe to.
    pub sled_id: SledUuid,
    /// IP address of the sled we failed to send a probe to.
    pub sled_ip: Ipv6Addr,
    /// Error message describing the failure.
    pub error: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProbeDistributorStatus {
    /// Count of successfully sent probes to each sled.
    pub probes_by_sled: HashMap<SledUuid, usize>,
    /// Errors when sending a probe.
    pub errors: Vec<ProbeError>,
}

#[derive(Serialize, Deserialize)]
pub enum TrustQuorumManagerStatus {
    PerRackStatus { statuses: Vec<String>, errors: Vec<String> },
    Error(String),
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum AttachedSubnetManagerStatus {
    /// An error occurred while querying the database to fetch attached subnets,
    /// so nothing was sent to Dendrite or Sled Agents.
    DatabaseError {
        /// The error that occurred.
        error: String,
    },
    /// Querying the database the fetch attached subnets succeeded, and the task
    /// then attempted to make requests to Dendrite and Sled Agents.
    Listed {
        /// Details about attached subnets sent to Dendrite instances, or an
        /// error if dpd clients could not be looked up.
        ///
        /// Even in the `Ok` case, there could be errors; see
        /// [`DendriteSubnetDetails::errors`].
        #[serde(with = "omicron_common::snake_case_result")]
        dendrite: Result<HashMap<SwitchSlot, DendriteSubnetDetails>, String>,
        /// Details about attached subnets sent to sleds.
        sled: HashMap<SledUuid, SledSubnetDetails>,
    },
}

/// Details about attached subnets sent to a single Dendrite instance.
#[derive(Default, Deserialize, Serialize)]
pub struct DendriteSubnetDetails {
    /// Number of new subnets added.
    pub n_subnets_added: usize,
    /// Number of existing subnets removed.
    pub n_subnets_removed: usize,
    /// Total number of subnets on the instance after the operation is
    /// completed.
    pub n_total_subnets: usize,
    /// Errors encountered when sending attached subnets.
    pub errors: Vec<String>,
}

/// Details about attached subnets sent to a single sled.
#[derive(Default, Deserialize, Serialize)]
pub struct SledSubnetDetails {
    /// Total number of subnets, across all instances on the sled.
    pub n_subnets: usize,
    /// Errors encountered when sending attached subnets.
    pub errors: Vec<String>,
}

/// The status of an `audit_log_timeout_incomplete` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AuditLogTimeoutIncompleteStatus {
    /// Number of audit log entries timed out in this activation.
    pub timed_out: usize,
    /// The cutoff time used: entries started before this were eligible.
    pub cutoff: DateTime<Utc>,
    /// Configured max rows to time out in this activation.
    pub max_timed_out_per_activation: u32,
    /// Error encountered during this activation, if any.
    pub error: Option<String>,
}

/// The status of an `audit_log_cleanup` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AuditLogCleanupStatus {
    /// Number of completed audit log entries deleted in this activation.
    pub rows_deleted: usize,
    /// The cutoff time used: completed entries older than this were eligible.
    pub cutoff: DateTime<Utc>,
    /// Configured max rows to delete in this activation.
    pub max_deleted_per_activation: u32,
    /// Error encountered during this activation, if any.
    pub error: Option<String>,
}

/// The status of a `vmm_mark_stop_for_update` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum VmmMarkStopForUpdateStatus {
    /// Disabled by configuration (`vmm_mark_stop_for_update.disable`). The task
    /// did nothing, and in particular did not trigger `vmm_stop_for_update`.
    Disabled,
    /// The task was enabled and ran, with the details of what it did provided.
    Enabled(VmmMarkStopForUpdateDetails),
}

/// Details of an enabled `vmm_mark_stop_for_update` activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct VmmMarkStopForUpdateDetails {
    /// Number of VMMs that were marked as needing to be stopped for update in
    /// this activation.
    pub vmms_marked: usize,
    /// The number of batches that marked at least one VMM in this activation.
    pub batches: usize,
    /// The maximum number of VMMs marked per batch.
    pub batch_size: u32,
    /// Error encountered during this activation, if any.
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SwitchPortPopulatorStatusKind {
    /// A previous activation of this task had already populated the ports for
    /// this switch.
    PreviouslyPopulated,

    /// We successfully populated the ports of this switch.
    Populated { num_ports: usize },
}

/// The status of a `populate_switch_ports` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SwitchPortPopulatorStatus {
    /// Result of populating switch 0's ports, if any.
    pub switch0: Result<SwitchPortPopulatorStatusKind, String>,
    /// Result of populating switch 1's ports, if any.
    pub switch1: Result<SwitchPortPopulatorStatusKind, String>,
}

/// The status of a `sync_switch_configuration` background task activation.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct SwitchPortSettingsManagerStatus {
    /// Racks skipped because a complete bootstore network config could not be
    /// built from their switch port settings.
    pub incomplete_bootstore_configs: Vec<IncompleteBootstoreConfigReport>,
}

/// A rack that `sync_switch_configuration` skipped because its bootstore network
/// config could not be built completely.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct IncompleteBootstoreConfigReport {
    /// The rack that was skipped.
    pub rack_id: RackUuid,
    /// The list of problems encountered.
    pub problems: Vec<String>,
}

/// The status of a `session_cleanup` background task activation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SessionCleanupStatus {
    /// Number of sessions deleted in this activation.
    pub deleted: usize,
    /// The cutoff time used: sessions created before this were eligible.
    pub cutoff: DateTime<Utc>,
    /// The per-activation delete limit.
    pub limit: u32,
    /// Errors encountered during this activation.
    pub error: Option<String>,
}

/// Status of the background task pushing service firewall rules.
#[derive(Default, Deserialize, Serialize)]
pub struct ServiceFirewallRuleStatus {
    /// An error encountered looking firewall rules up in the database.
    pub lookup_error: Option<String>,
    /// Errors encountered pushing the set of rules to each sled.
    pub sled_push_errors: Option<BTreeMap<SledUuid, String>>,
}

/// Status of the `PhysicalDiskAdoption` background task
#[derive(Debug, Default, Deserialize, Serialize)]
pub struct PhysicalDiskAdoptionStatus {
    /// The number of physical disks added during this activation
    pub disks_added: usize,

    /// Errors encountered during this activation
    pub errors: Vec<String>,
}

/// Status of the sled expunge background task.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SledExpungeStatus {
    /// There was an error listing unfinished expunge requests, so no actions
    /// were performed.
    ListError { error: String },
    /// Expunge requests were successfully listed.
    Listed {
        /// Information about the requests.
        requests: IdOrdMap<SledExpungeRequestStatus>,
        /// Information about MGS discovery in this activation.
        mgs_discovery: SledExpungeMgsDiscovery,
    },
}

/// Information about MGS discovery in one activation of the sled expunge
/// background task.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SledExpungeMgsDiscovery {
    /// MGS was not required during this activation, so there was no discovery.
    NotDone,
    Failed {
        error: String,
    },
    Discovered {
        rack_id_unknown: IdOrdMap<SledExpungeMgsFailure>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SledExpungeMgsFailure {
    pub mgs: SocketAddrV6,
    pub error: String,
}

impl IdOrdItem for SledExpungeMgsFailure {
    type Key<'a> = SocketAddrV6;

    fn key(&self) -> Self::Key<'_> {
        self.mgs
    }

    id_upcast!();
}

/// Status of a single sled expunge request in the sled expunge background task.
///
/// Part of [`SledExpungeStatus::Listed`].
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SledExpungeRequestStatus {
    pub request_id: SledExpungeRequestUuid,
    pub sled_id: SledUuid,
    pub baseboard_id: BaseboardId,
    /// The initial state of the request.
    pub state_before: SledExpungeRequestStateKind,
    /// What the activation did with the request.
    ///
    /// To obtain the state after the activity, use
    /// [`SledExpungeRequestActivity::state_after`].
    pub activity: SledExpungeRequestActivity,
    /// What the power-off step decided and did in this activation, if it
    /// ran.
    pub power_check: Option<SledExpungePowerCheck>,
}

impl SledExpungeRequestStatus {
    /// Builds a [`SledExpungeRequestStatus`] from the given request and
    /// activity.
    pub fn new(
        request: &SledExpungeRequest,
        activity: SledExpungeRequestActivity,
    ) -> Self {
        Self {
            request_id: request.id,
            sled_id: request.sled_id,
            baseboard_id: request.baseboard_id.clone(),
            state_before: request.state.kind(),
            activity,
            power_check: None,
        }
    }
}

impl IdOrdItem for SledExpungeRequestStatus {
    type Key<'a> = SledExpungeRequestUuid;

    fn key(&self) -> Self::Key<'_> {
        self.request_id
    }

    id_upcast!();
}

/// For the sled expunge background task, what the power-off step decided and
/// did for one request.
///
/// This is internal detail for omdb, so unlike `last_error` it may carry MGS
/// addresses and MGS error text.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum SledExpungePowerCheck {
    PoweredDown {
        slot: u16,
        provenance: SledExpungeCubbyProvenance,
        success: MgsPowerOffSuccess,
    },
    Absent {
        check_reason: SledExpungeRackCheckReason,
        absence: SledExpungeRackAbsence,
    },
    Waiting {
        wait: SledExpungePowerOffWait,
    },
}

/// For the sled expunge background task's power-off step, how the cubby that
/// the power-off request was sent to was chosen.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SledExpungeCubbyProvenance {
    /// This is the request's recorded cubby.
    Recorded { source: SledExpungeSpSlotSource },
    /// The sled was not found at creation, but was later found in this cubby
    /// through a rack-wide scan.
    FoundAfterAbsent {
        /// Details about MGS instances that failed during the rack-wide scan.
        scan_read_failures: IdOrdMap<SledExpungeMgsReadFailure>,
    },
    /// The sled wasn't in `recorded_slot`, so a rack-wide check was performed.
    /// As a result of it, it was found in this cubby instead.
    Relocated {
        recorded_slot: u16,
        scan_read_failures: IdOrdMap<SledExpungeMgsReadFailure>,
    },
}

/// For the sled expunge background task's power-off step, how one MGS's
/// attempt to power off the sled succeeded.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct MgsPowerOffSuccess {
    pub mgs: SocketAddrV6,
    pub kind: MgsPowerOffSuccessKind,
    /// Prior failed attempts from other MGSes.
    pub prior_failures: IdOrdMap<SledExpungeMgsPowerOffFailure>,
}

/// For the sled expunge background task's power-off step, whether the sled was
/// already off or was explicitly powered off.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MgsPowerOffSuccessKind {
    /// The sled was found powered on, so it was successfully powered off via
    /// Ignition.
    PoweredOff,
    /// The sled was already in A2, so it wasn't explicitly powered off.
    AlreadyOff,
}

/// The evidence behind a decision that a sled can't be running in any cubby in
/// the rack.
///
/// This is the result of a rack-wide scan in which every sled cubby that
/// Ignition showed as powered on:
///
/// * had its baseboard read; and
/// * contained a baseboard other than the one being expunged.
///
/// Together, these imply that the sled we're trying to expunge isn't running in
/// any cubby in the rack.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SledExpungeRackAbsence {
    /// The MGS instance from which the Ignition list was obtained.
    pub mgs: SocketAddrV6,
    /// Failures querying the Ignition list from other MGS instances.
    pub prior_failures: IdOrdMap<SledExpungeMgsFailure>,
    /// Other baseboards found in powered cubbies.
    pub other_baseboards: IdOrdMap<SledCubbyBaseboard>,
}

/// For the sled expunge background task's power-off step, the reason it is
/// still waiting.
///
/// These are rendered as an operator-facing `last_error` string.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SledExpungePowerOffWait {
    NoMgs,
    NotPoweredOff {
        slot: u16,
        provenance: SledExpungeCubbyProvenance,
        failed_attempts: IdOrdMap<SledExpungeMgsPowerOffFailure>,
    },
    /// The list of Ignition targets was unavailable, so we couldn't determine
    /// that the sled isn't currently running.
    IgnitionUnavailable {
        check_reason: SledExpungeRackCheckReason,
        failed_attempts: IdOrdMap<SledExpungeMgsFailure>,
    },
    /// One or more powered cubbies could not be unidentified.
    CubbiesUnidentified {
        check_reason: SledExpungeRackCheckReason,
        cubbies: SledExpungeUnidentifiedCubbies,
    },
}

/// The reason why a rack-wide scan to look for a baseboard ran.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SledExpungeRackCheckReason {
    /// The cubby was not found at the time the sled expunge request was
    /// created.
    AbsentAtCreation,
    /// The baseboard was not seen in the recorded cubby.
    ///
    /// This can happen because:
    ///
    /// * There is a different baseboard in the cubby.
    /// * The SP is unreachable (for example, the sled was already powered off
    ///   through Ignition by a different Nexus.)
    /// * The request to MGS failed.
    NotSeenInRecordedCubby {
        slot: u16,
        source: SledExpungeSpSlotSource,
        failed_attempts: IdOrdMap<SledExpungeMgsPowerOffFailure>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SledExpungeMgsPowerOffFailure {
    pub mgs: SocketAddrV6,
    pub failure: MgsPowerOffFailure,
}

impl IdOrdItem for SledExpungeMgsPowerOffFailure {
    type Key<'a> = SocketAddrV6;

    fn key(&self) -> Self::Key<'_> {
        self.mgs
    }

    id_upcast!();
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SledExpungeTaskOperation {
    DispatchingListedRequest,
    CheckingTrustQuorum,
    FindingMgs,
    ReReadingRequest,
    SendingPowerOff,
    CheckingRack,
    RecordingSpSlot,
    AdvancingToPoweringOff,
    AdvancingToExpunging,
    Completing,
    SettingLastError,
    Aborting,
    RecordingInvariantViolation,
}

impl SledExpungeTaskOperation {
    pub fn description(&self) -> &'static str {
        match self {
            Self::DispatchingListedRequest => {
                "sorting the listed requests by state"
            }
            Self::CheckingTrustQuorum => {
                "checking the trust quorum removal status"
            }
            Self::FindingMgs => "finding the rack's management gateways",
            Self::ReReadingRequest => {
                "re-reading the request before powering off"
            }
            Self::SendingPowerOff => "sending the power-off",
            Self::CheckingRack => "checking the whole rack for the sled",
            Self::RecordingSpSlot => "recording the sled's cubby",
            Self::AdvancingToPoweringOff => "advancing to powering_off",
            Self::AdvancingToExpunging => "advancing to expunging",
            Self::Completing => "completing the request",
            Self::SettingLastError => "setting last_error",
            Self::Aborting => "aborting the request",
            Self::RecordingInvariantViolation => {
                "recording an invariant violation"
            }
        }
    }
}

/// A description of what (if anything) was done to a particular
/// sled expunge request in a given activation of the sled expunge
/// background task.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SledExpungeRequestActivity {
    /// The Trust Quorum removal is still in the Preparing state.
    RemovalPreparing,
    /// The Trust Quorum removal is stuck.
    RemovalStuck { last_error: String },
    /// The request is in `powering_off`, and the sled could not be powered off
    /// during this activation.
    PowerOffWaiting,
    /// The power-off pass took longer than the task's per-request timeout.
    PowerOffTimedOut {
        /// The operation the task was in when it timed out.
        operation: SledExpungeTaskOperation,
    },
    /// The activation expunged the sled and completed the expunge request.
    ///
    /// This moves the state machine to `Done`, a terminal state.
    Completed,
    /// Trust Quorum removal was aborted, and as a result the expunge request
    /// was aborted.
    ///
    /// `Aborted` is a terminal state.
    Aborted { reason: String },
    /// An invariant violation occurred, and as a result the expunge request
    /// was unsuccessful.
    ///
    /// `InvariantViolation` is a terminal state.
    ///
    /// This can only happen due to a programming error, a backdoor database
    /// write, or the sled being expunged outside the request.
    InvariantViolation { reason: String },
    /// The task lost a CAS race, as a result of which it stopped working on
    /// the request.
    Stale {
        /// The state the request is in after the other writer won the CAS
        /// race.
        current_state: SledExpungeRequestStateKind,
    },
    /// An error (such as a database error) occurred.
    ///
    /// This is not a terminal state. The request will be retried on the next
    /// activation.
    OperationFailed { error: String },
}

impl SledExpungeRequestActivity {
    /// Returns the state a request ended up in after an activation.
    pub fn state_after(
        &self,
        listed: SledExpungeRequestStateKind,
    ) -> SledExpungeStateAfter {
        match self {
            Self::RemovalPreparing | Self::RemovalStuck { .. } => {
                SledExpungeStateAfter::Known(listed)
            }
            Self::PowerOffWaiting => SledExpungeStateAfter::Known(
                SledExpungeRequestStateKind::PoweringOff,
            ),
            Self::Completed => {
                SledExpungeStateAfter::Known(SledExpungeRequestStateKind::Done)
            }
            Self::Aborted { .. } => SledExpungeStateAfter::Known(
                SledExpungeRequestStateKind::Aborted,
            ),
            Self::InvariantViolation { .. } => SledExpungeStateAfter::Known(
                SledExpungeRequestStateKind::InvariantViolation,
            ),
            Self::Stale { current_state } => {
                SledExpungeStateAfter::MovedConcurrently(*current_state)
            }
            Self::PowerOffTimedOut { .. } | Self::OperationFailed { .. } => {
                SledExpungeStateAfter::Unknown
            }
        }
    }
}

/// The state a request ended up in after an activation.
///
/// Returned by [`SledExpungeRequestActivity::state_after`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SledExpungeStateAfter {
    /// The request ended up in a known state.
    Known(SledExpungeRequestStateKind),
    /// Another Nexus instance updated the state concurrently.
    MovedConcurrently(SledExpungeRequestStateKind),
    /// The state is unknown because of a database error or similar.
    Unknown,
}

#[cfg(test)]
mod test {
    use super::BlueprintPlannerLatest;
    use super::BlueprintPlannerStatus;
    use super::PlannerFailure;
    use super::TufRepoInfo;
    use super::TufRepoPrunerDetails;
    use super::TufRepoPrunerStatus;
    use crate::deployment::OperatorStatus;
    use crate::deployment::PlanningReport;
    use crate::deployment::QuiesceInfo;
    use crate::deployment::UnknownReason;
    use crate::internal_api::background::BlueprintPrunerDetails;
    use crate::internal_api::background::BlueprintPrunerStatus;
    use crate::internal_api::background::DeletedBlueprint;
    use crate::internal_api::background::fm_analysis::PreparationStatus;
    use crate::internal_api::background::fm_analysis::PreparationStepStatus;
    use chrono::DateTime;
    use chrono::Utc;
    use expectorate::assert_contents;
    use iddqd::IdOrdMap;
    use omicron_uuid_kinds::BlueprintUuid;
    use std::sync::Arc;
    use std::time::Duration;

    // Before the planner runs, the operator status says why it is unknown.
    #[test]
    fn test_planner_latest_not_yet_run() {
        let time = Utc::now();
        let latest = BlueprintPlannerLatest::NotYetRun { time_created: time };
        assert_eq!(latest.time_updated(), time);
        assert_eq!(
            OperatorStatus::from_planner(&latest, QuiesceInfo::Unknown),
            OperatorStatus::Unknown(UnknownReason::PlannerNotYetRun)
        );
    }

    // Failed activations are recorded with their reason, and the operator
    // status reports that reason.
    #[test]
    fn test_planner_latest_failed() {
        let cases = [
            (
                BlueprintPlannerStatus::ConfigNotYetLoaded,
                PlannerFailure::ConfigNotYetLoaded,
            ),
            (BlueprintPlannerStatus::Disabled, PlannerFailure::Disabled),
            (
                BlueprintPlannerStatus::Error(String::from("boom")),
                PlannerFailure::Error(String::from("boom")),
            ),
            (
                BlueprintPlannerStatus::LimitReached {
                    limit: 10,
                    report: Arc::new(PlanningReport::new()),
                },
                PlannerFailure::LimitReached { limit: 10 },
            ),
        ];
        for (status, expected_reason) in cases {
            let time = Utc::now();
            let latest = recorded(time, &status);
            match &latest {
                BlueprintPlannerLatest::Failed { time_planned, reason } => {
                    assert_eq!(*time_planned, time, "after {status:?}");
                    assert_eq!(*reason, expected_reason, "after {status:?}");
                }
                other => panic!("unexpected state after {status:?}: {other:?}"),
            }
            assert_eq!(latest.time_updated(), time);
            assert_eq!(
                OperatorStatus::from_planner(&latest, QuiesceInfo::Unknown),
                OperatorStatus::Unknown(UnknownReason::PlannerFailed(
                    expected_reason
                ))
            );
        }
    }

    // Successful activations keep their report, and the operator status
    // comes from it.
    #[test]
    fn test_planner_latest_succeeded() {
        let report = Arc::new(PlanningReport::new());
        // For `Targeted`, the planned blueprint is the new target.  For
        // `Unchanged`, it's the parent.
        let targeted_id = BlueprintUuid::new_v4();
        let unchanged_id = BlueprintUuid::new_v4();
        let cases = [
            (
                BlueprintPlannerStatus::Targeted {
                    parent_blueprint_id: BlueprintUuid::new_v4(),
                    blueprint_id: targeted_id,
                    report: Arc::clone(&report),
                    blueprint_count: 1,
                    limit: 10,
                },
                targeted_id,
            ),
            (
                BlueprintPlannerStatus::Unchanged {
                    parent_blueprint_id: unchanged_id,
                    report: Arc::clone(&report),
                    blueprint_count: 1,
                    limit: 10,
                },
                unchanged_id,
            ),
        ];
        for (status, expected_blueprint_id) in cases {
            let time = Utc::now();
            let latest = recorded(time, &status);
            let BlueprintPlannerLatest::Succeeded {
                time_planned,
                blueprint_id,
                report: latest_report,
            } = &latest
            else {
                panic!("unexpected state after {status:?}: {latest:?}");
            };
            assert_eq!(*time_planned, time, "after {status:?}");
            assert_eq!(
                *blueprint_id, expected_blueprint_id,
                "after {status:?}"
            );
            assert!(Arc::ptr_eq(latest_report, &report), "after {status:?}");
            assert_eq!(latest.time_updated(), time);
            assert_eq!(
                OperatorStatus::from_planner(&latest, QuiesceInfo::Unknown),
                report.operator_status(QuiesceInfo::Unknown),
                "after {status:?}",
            );
        }
    }

    // When another Nexus wins the race to set the target, we keep whatever we
    // had before.
    #[test]
    fn test_planner_latest_lost_race() {
        let lost_race = BlueprintPlannerStatus::LostRace {
            parent_blueprint_id: BlueprintUuid::new_v4(),
            report: Arc::new(PlanningReport::new()),
            blueprint_count: 1,
            limit: 10,
        };

        let time0 = Utc::now();
        let mut latest =
            BlueprintPlannerLatest::NotYetRun { time_created: time0 };
        latest.record_activation(Utc::now(), &lost_race);
        assert!(
            matches!(
                latest,
                BlueprintPlannerLatest::NotYetRun { time_created }
                    if time_created == time0
            ),
            "{latest:?}"
        );

        let time1 = Utc::now();
        let mut latest = recorded(
            time1,
            &BlueprintPlannerStatus::Error(String::from("boom")),
        );
        latest.record_activation(Utc::now(), &lost_race);
        assert!(
            matches!(
                &latest,
                BlueprintPlannerLatest::Failed {
                    time_planned,
                    reason: PlannerFailure::Error(error),
                } if *time_planned == time1 && error == "boom"
            ),
            "{latest:?}"
        );

        let report1 = Arc::new(PlanningReport::new());
        let time1 = Utc::now();
        let mut latest = recorded(
            time1,
            &BlueprintPlannerStatus::Unchanged {
                parent_blueprint_id: BlueprintUuid::new_v4(),
                report: Arc::clone(&report1),
                blueprint_count: 1,
                limit: 10,
            },
        );
        latest.record_activation(Utc::now(), &lost_race);
        assert!(
            matches!(
                &latest,
                BlueprintPlannerLatest::Succeeded {
                    time_planned,
                    report,
                    ..
                } if *time_planned == time1 && Arc::ptr_eq(report, &report1)
            ),
            "{latest:?}"
        );
    }

    /// Returns the value that results from recording `status` (at time `time`)
    /// starting from `NotYetRun`
    fn recorded(
        time: DateTime<Utc>,
        status: &BlueprintPlannerStatus,
    ) -> BlueprintPlannerLatest {
        let mut latest = BlueprintPlannerLatest::not_yet_run();
        latest.record_activation(time, status);
        latest
    }

    #[test]
    fn test_display_tuf_repo_pruner_status_enabled() {
        let repo1 = TufRepoInfo {
            id: "4e8a87a0-3102-4014-99d3-e1bf486685bd".parse().unwrap(),
            system_version: "1.2.3".parse().unwrap(),
            time_created: "2025-09-29T01:23:45Z".parse().unwrap(),
        };
        let repo2 = TufRepoInfo {
            id: "867e42ae-ed72-4dc3-abcd-508b875c9601".parse().unwrap(),
            system_version: "4.5.6".parse().unwrap(),
            time_created: "2025-09-29T02:34:56Z".parse().unwrap(),
        };
        let repo_map: IdOrdMap<_> = std::iter::once(repo1.clone()).collect();

        let details = TufRepoPrunerDetails {
            nkeep_recent_releases: 1,
            nkeep_recent_uploads: 2,
            repos_keep_target_release: repo_map,
            repos_keep_recent_uploads: IdOrdMap::new(),
            repo_prune: Some(repo1.clone()),
            other_repos_eligible_to_prune: [repo1.clone(), repo2.clone()]
                .into_iter()
                .collect(),
            warnings: vec![String::from("fake-oh problem-oh")],
        };
        let status = TufRepoPrunerStatus::Enabled(details);

        assert_contents(
            "output/tuf_repo_pruner_status_enabled.out",
            &status.to_string(),
        );
    }

    #[test]
    fn test_display_tuf_repo_pruner_status_disabled() {
        let status = TufRepoPrunerStatus::Disabled {
            reason: "disabled in this test".to_string(),
        };

        assert_contents(
            "output/tuf_repo_pruner_status_disabled.out",
            &status.to_string(),
        );
    }

    #[test]
    fn test_display_blueprint_pruner_status_enabled() {
        let blueprint1 = DeletedBlueprint {
            id: "4e8a87a0-3102-4014-99d3-e1bf486685bd".parse().unwrap(),
            time_made_target: "2025-09-30T01:23:45Z".parse().unwrap(),
        };
        let blueprint2 = DeletedBlueprint {
            id: "867e42ae-ed72-4dc3-abcd-508b875c9601".parse().unwrap(),
            time_made_target: "2025-09-30T02:34:56Z".parse().unwrap(),
        };

        let details = BlueprintPrunerDetails {
            deleted: vec![blueprint1, blueprint2],
            ntargets_deleted: 17,
            ntargets_removable: 18,
            nkept_by_policy: 12,
            errors: vec![String::from("fake-oh problem-oh")],
        };
        let status = BlueprintPrunerStatus::Enabled(details);

        assert_contents(
            "output/blueprint_pruner_status_enabled.out",
            &status.to_string(),
        );
    }

    #[test]
    fn test_display_blueprint_pruner_status_disabled() {
        let status = BlueprintPrunerStatus::Disabled {
            reason: "disabled in this test".to_string(),
        };

        assert_contents(
            "output/blueprint_pruner_status_disabled.out",
            &status.to_string(),
        );
    }

    fn fm_preparation_step(
        name: impl ToString,
        millis: u64,
        warnings: &[&str],
    ) -> PreparationStepStatus {
        PreparationStepStatus {
            name: name.to_string(),
            duration: Duration::from_millis(millis),
            warnings: warnings.iter().map(|w| w.to_string()).collect(),
        }
    }

    #[test]
    fn test_display_fm_preparation_status_with_warnings() {
        let status = PreparationStatus {
            total_duration: Duration::from_millis(125),
            steps: [
                fm_preparation_step(
                    "ereports",
                    120,
                    &["ereport 1 is invalid", "ereport 2 is also invalid"],
                ),
                fm_preparation_step("in_service_disks", 8, &[]),
                fm_preparation_step(
                    "silo_certificates",
                    3,
                    &["certificate 1 cannot be served"],
                ),
            ]
            .into_iter()
            .collect(),
        };

        assert_contents(
            "output/fm_preparation_status_with_warnings.out",
            &status.to_string(),
        );
    }

    #[test]
    fn test_display_fm_preparation_status_no_warnings() {
        let status = PreparationStatus {
            total_duration: Duration::from_millis(42),
            steps: ["ereports", "in_service_disks", "silo_certificates"]
                .iter()
                .map(|step| fm_preparation_step(step, 5, &[]))
                .collect(),
        };

        assert_contents(
            "output/fm_preparation_status_no_warnings.out",
            &status.to_string(),
        );
    }
}
