// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! omdb commands that query or update specific Nexus instances

mod fm_config;
mod quiesce;
mod reconfigurator_config;
mod update_status;

use crate::Omdb;
use crate::check_allow_destructive::DestructiveOperationToken;
use crate::db::DbUrlOptions;
use crate::helpers::CONNECTION_OPTIONS_HEADING;
use crate::helpers::ConfirmationPrompt;
use crate::helpers::SledCubbyDisplay;
use crate::helpers::const_max_len;
use crate::helpers::display_option_blank;
use crate::helpers::should_colorize;
use anyhow::Context as _;
use anyhow::bail;
use camino::Utf8PathBuf;
use chrono::DateTime;
use chrono::SecondsFormat;
use chrono::Utc;
use clap::Args;
use clap::ColorChoice;
use clap::Subcommand;
use clap::ValueEnum;
use fm_config::FmConfigArgs;
use fm_config::cmd_nexus_fm_config;
use futures::StreamExt;
use futures::TryStreamExt;
use http::StatusCode;
use internal_dns_types::names::ServiceName;
use itertools::Itertools;
use nexus_db_lookup::LookupPath;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_inventory::now_db_precision;
use nexus_lockstep_client::types::ActivationReason;
use nexus_lockstep_client::types::BackgroundTask;
use nexus_lockstep_client::types::BackgroundTasksActivateRequest;
use nexus_lockstep_client::types::CurrentStatus;
use nexus_lockstep_client::types::LastResult;
use nexus_lockstep_client::types::PhysicalDiskPath;
use nexus_lockstep_client::types::SagaState;
use nexus_lockstep_client::types::SledSelector;
use nexus_saga_recovery::LastPass;
use nexus_saga_recovery::LastPassSuccess;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::ClickhouseMode;
use nexus_types::deployment::ClickhousePolicy;
use nexus_types::deployment::OximeterReadMode;
use nexus_types::deployment::OximeterReadPolicy;
use nexus_types::fm;
use nexus_types::internal_api::background::AbandonedVmmReaperStatus;
use nexus_types::internal_api::background::AttachedSubnetManagerStatus;
use nexus_types::internal_api::background::AuditLogCleanupStatus;
use nexus_types::internal_api::background::AuditLogTimeoutIncompleteStatus;
use nexus_types::internal_api::background::BlueprintPlannerStatus;
use nexus_types::internal_api::background::BlueprintPrunerStatus;
use nexus_types::internal_api::background::BlueprintRendezvousStatus;
use nexus_types::internal_api::background::CapacityMetricsStatus;
use nexus_types::internal_api::background::DatasetRendezvousOutcome;
use nexus_types::internal_api::background::DatasetRendezvousStats;
use nexus_types::internal_api::background::DatasetsRendezvousStats;
use nexus_types::internal_api::background::DendriteSubnetDetails;
use nexus_types::internal_api::background::EreporterStatus;
use nexus_types::internal_api::background::FmAnalysisStatus;
use nexus_types::internal_api::background::FmConfigLoadStatus;
use nexus_types::internal_api::background::FmRendezvousStatus;
use nexus_types::internal_api::background::IncompleteBootstoreConfigReport;
use nexus_types::internal_api::background::InstanceReincarnationStatus;
use nexus_types::internal_api::background::InstanceUpdaterStatus;
use nexus_types::internal_api::background::InventoryLoadStatus;
use nexus_types::internal_api::background::LookupRegionPortStatus;
use nexus_types::internal_api::background::MgsPowerOffSuccess;
use nexus_types::internal_api::background::MgsPowerOffSuccessKind;
use nexus_types::internal_api::background::PhysicalDiskAdoptionStatus;
use nexus_types::internal_api::background::ProbeDistributorStatus;
use nexus_types::internal_api::background::ReadOnlyRegionReplacementStartStatus;
use nexus_types::internal_api::background::RegionReplacementDriverStatus;
use nexus_types::internal_api::background::RegionReplacementStatus;
use nexus_types::internal_api::background::RegionSnapshotReplacementFinishStatus;
use nexus_types::internal_api::background::RegionSnapshotReplacementGarbageCollectStatus;
use nexus_types::internal_api::background::RegionSnapshotReplacementStartStatus;
use nexus_types::internal_api::background::RegionSnapshotReplacementStepStatus;
use nexus_types::internal_api::background::ServiceFirewallRuleStatus;
use nexus_types::internal_api::background::SessionCleanupStatus;
use nexus_types::internal_api::background::SitrepGcStatus;
use nexus_types::internal_api::background::SitrepLoadStatus;
use nexus_types::internal_api::background::SledBlueprintAvailabilityRendezvousOutcome;
use nexus_types::internal_api::background::SledBlueprintAvailabilityRendezvousStats;
use nexus_types::internal_api::background::SledExpungeCubbyProvenance;
use nexus_types::internal_api::background::SledExpungeMgsDiscovery;
use nexus_types::internal_api::background::SledExpungePowerCheck;
use nexus_types::internal_api::background::SledExpungePowerOffWait;
use nexus_types::internal_api::background::SledExpungeRackCheckReason;
use nexus_types::internal_api::background::SledExpungeRequestActivity;
use nexus_types::internal_api::background::SledExpungeStateAfter;
use nexus_types::internal_api::background::SledExpungeStatus;
use nexus_types::internal_api::background::SledSubnetDetails;
use nexus_types::internal_api::background::SupportBundleActivationReport;
use nexus_types::internal_api::background::SupportBundleCleanupReport;
use nexus_types::internal_api::background::SupportBundleCollectionStepStatus;
use nexus_types::internal_api::background::SwitchPortPopulatorStatus;
use nexus_types::internal_api::background::SwitchPortPopulatorStatusKind;
use nexus_types::internal_api::background::SwitchPortSettingsManagerStatus;
use nexus_types::internal_api::background::TrustQuorumManagerStatus;
use nexus_types::internal_api::background::TufArtifactReplicationCounters;
use nexus_types::internal_api::background::TufArtifactReplicationRequest;
use nexus_types::internal_api::background::TufArtifactReplicationStatus;
use nexus_types::internal_api::background::TufRepoPrunerStatus;
use nexus_types::internal_api::background::VmmMarkStopForUpdateDetails;
use nexus_types::internal_api::background::VmmMarkStopForUpdateStatus;
use nexus_types::internal_api::background::WebhookRxDeliveryStatus;
use nexus_types::internal_api::background::fm_rendezvous;
use nexus_types::sled_expunge::RackScanCubbyUnidentifiedReason;
use omicron_uuid_kinds::BlueprintUuid;
use omicron_uuid_kinds::CollectionUuid;
use omicron_uuid_kinds::DemoSagaUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::ParseError;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::SupportBundleUuid;
use oxide_update_engine_display::LineDisplay;
use oxide_update_engine_display::LineDisplayStyles;
use oxide_update_engine_display::ProgressRatioDisplay;
use oxide_update_engine_types::buffer::EventBuffer;
use oxide_update_engine_types::buffer::ExecutionStatus;
use oxide_update_engine_types::buffer::ExecutionTerminalInfo;
use oxide_update_engine_types::buffer::TerminalKind;
use oxide_update_engine_types::events::EventReport;
use oxide_update_engine_types::events::StepOutcome;
use oxide_update_engine_types::spec::GenericSpec;
use oxide_update_engine_types::spec::SerializableError;
use quiesce::QuiesceArgs;
use quiesce::cmd_nexus_quiesce;
use reconfigurator_config::ReconfiguratorConfigArgs;
use reconfigurator_config::cmd_nexus_reconfigurator_config;
use serde::Deserialize;
use sled_agent_types::disk::DiskIdentity;
use sled_hardware_types::BaseboardId;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::fs::OpenOptions;
use std::num::ParseIntError;
use std::os::unix::fs::PermissionsExt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use support_bundle_viewer::LocalFileAccess;
use support_bundle_viewer::SupportBundleAccessor;
use tabled::Tabled;
use tabled::settings::Padding;
use tabled::settings::object::Columns;
use tokio::io::AsyncWriteExt;
use tokio::sync::OnceCell;
use trust_quorum_types::types::Epoch;
use update_status::cmd_nexus_update_status;
use uuid::Uuid;

/// Arguments to the "omdb nexus" subcommand
#[derive(Debug, Args)]
pub struct NexusArgs {
    /// URL of the Nexus internal lockstep API
    #[clap(
        long,
        env = "OMDB_NEXUS_URL",
        global = true,
        help_heading = CONNECTION_OPTIONS_HEADING,
    )]
    nexus_internal_url: Option<String>,

    #[command(subcommand)]
    command: NexusCommands,
}

/// Subcommands for the "omdb nexus" subcommand
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
enum NexusCommands {
    /// print information about background tasks
    BackgroundTasks(BackgroundTasksArgs),
    /// interact with blueprints
    Blueprints(BlueprintsArgs),
    /// interact with clickhouse policy
    ClickhousePolicy(ClickhousePolicyArgs),
    /// fetch an omdb binary associated with an active Nexus
    FetchOmdb(FetchOmdbArgs),
    /// print information about pending MGS updates
    MgsUpdates,
    /// interact with oximeter read policy
    OximeterReadPolicy(OximeterReadPolicyArgs),
    /// view or modify the quiesce status
    Quiesce(QuiesceArgs),
    /// interact with reconfigurator config
    ReconfiguratorConfig(ReconfiguratorConfigArgs),
    /// view sagas, create and complete demo sagas
    Sagas(SagasArgs),
    /// interact with sleds
    Sleds(SledsArgs),
    /// interact with support bundles
    #[command(visible_alias = "sb")]
    SupportBundles(SupportBundleArgs),
    /// interact with the trust quorum
    TrustQuorum(TrustQuorumArgs),
    /// show running artifact versions
    UpdateStatus(UpdateStatusArgs),
    /// view or modify fault management config
    FmConfig(FmConfigArgs),
}

#[derive(Debug, Args)]
struct BackgroundTasksArgs {
    #[command(subcommand)]
    command: BackgroundTasksCommands,
}

#[derive(Debug, Subcommand)]
enum BackgroundTasksCommands {
    /// Show documentation about background tasks
    Doc,
    /// Print a summary of the status of all background tasks
    List,
    /// Print human-readable summary of the status of each background task
    Show(BackgroundTasksShowArgs),
    /// Print an event report for a background task if available.
    PrintReport(BackgroundTasksPrintReportArgs),
    /// Activate one or more background tasks
    Activate(BackgroundTasksActivateArgs),
}

#[derive(Debug, Args)]
struct BackgroundTasksShowArgs {
    /// Names of background tasks to show (default: all)
    ///
    /// You can use any background task name here or one of the special strings
    /// "all", "dns_external", or "dns_internal".
    #[clap(value_name = "TASK_NAME")]
    tasks: Vec<String>,

    /// Do not display information about whether a task is currently executing.
    ///
    /// Useful for test output stability.
    #[clap(long)]
    no_executing_info: bool,
}

#[derive(Debug, Args)]
struct BackgroundTasksPrintReportArgs {
    /// The name of the background task to print a report for.
    #[clap(value_name = "TASK_NAME")]
    task: String,
}

#[derive(Debug, Args)]
struct BackgroundTasksActivateArgs {
    /// Name of the background tasks to activate
    #[clap(value_name = "TASK_NAME", required = true)]
    tasks: Vec<String>,
}

#[derive(Debug, Args)]
struct BlueprintsArgs {
    #[command(subcommand)]
    command: BlueprintsCommands,
}

#[derive(Debug, Subcommand)]
enum BlueprintsCommands {
    /// List all blueprints
    List,
    /// Show a blueprint
    Show(BlueprintIdArgs),
    /// Diff two blueprints
    Diff(BlueprintDiffArgs),
    /// Delete a blueprint
    Delete(BlueprintIdArgs),
    /// Interact with the current target blueprint
    Target(BlueprintsTargetArgs),
    /// Generate a new blueprint
    Regenerate,
    /// Import a blueprint
    Import(BlueprintImportArgs),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum BlueprintIdOrCurrentTarget {
    CurrentTarget,
    BlueprintId(BlueprintUuid),
}

impl FromStr for BlueprintIdOrCurrentTarget {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if matches!(s, "current-target" | "current" | "target") {
            Ok(Self::CurrentTarget)
        } else {
            let id = s.parse()?;
            Ok(Self::BlueprintId(id))
        }
    }
}

impl BlueprintIdOrCurrentTarget {
    pub(crate) async fn resolve_to_id_via_db(
        &self,
        opctx: &OpContext,
        datastore: &DataStore,
    ) -> anyhow::Result<BlueprintUuid> {
        match self {
            BlueprintIdOrCurrentTarget::CurrentTarget => {
                let target = datastore
                    .blueprint_target_get_current(opctx)
                    .await
                    .context("failed to get current target")?;
                Ok(target.target_id)
            }
            BlueprintIdOrCurrentTarget::BlueprintId(id) => Ok(*id),
        }
    }

    async fn resolve_to_id_via_nexus(
        &self,
        client: &nexus_lockstep_client::Client,
    ) -> anyhow::Result<BlueprintUuid> {
        match self {
            Self::CurrentTarget => {
                let target = client
                    .blueprint_target_view()
                    .await
                    .context("getting current blueprint target")?;
                Ok(target.target_id)
            }
            Self::BlueprintId(id) => Ok(*id),
        }
    }

    async fn resolve_to_blueprint(
        &self,
        client: &nexus_lockstep_client::Client,
    ) -> anyhow::Result<Blueprint> {
        let id = self.resolve_to_id_via_nexus(client).await?;
        let response = client
            .blueprint_view(id.as_untyped_uuid())
            .await
            .with_context(|| {
                let suffix = match self {
                    BlueprintIdOrCurrentTarget::CurrentTarget => {
                        " (current target)"
                    }
                    BlueprintIdOrCurrentTarget::BlueprintId(_) => "",
                };
                format!("fetching blueprint {id}{suffix}")
            })?;
        Ok(response.into_inner())
    }
}

#[derive(Debug, Clone, Copy, Args)]
struct BlueprintIdArgs {
    /// id of blueprint (or `target` for the current target)
    blueprint_id: BlueprintIdOrCurrentTarget,
}

#[derive(Debug, Args)]
struct BlueprintDiffArgs {
    /// id of first blueprint (or `target` for the current target)
    blueprint1_id: BlueprintIdOrCurrentTarget,
    /// id of second blueprint (or `target` for the current target, or omitted
    /// to use the parent of the first blueprint)
    blueprint2_id: Option<BlueprintIdOrCurrentTarget>,
    /// Exit with 1 if there were differences, 0 if no differences.
    #[arg(long, default_value_t = false)]
    exit_code: bool,
}

#[derive(Debug, Args)]
struct CollectionIdArgs {
    /// id of an inventory collection
    collection_id: CollectionUuid,
}

#[derive(Debug, Args)]
struct BlueprintsTargetArgs {
    #[command(subcommand)]
    command: BlueprintTargetCommands,
}

#[derive(Debug, Subcommand)]
enum BlueprintTargetCommands {
    /// Show the current target blueprint
    Show,
    /// Change the current target blueprint
    Set(BlueprintTargetSetArgs),
    /// Enable the current target blueprint
    ///
    /// Fails if the specified blueprint id is not the current target
    Enable(BlueprintIdArgs),
    /// Disable the current target blueprint
    ///
    /// Fails if the specified blueprint id is not the current target
    Disable(BlueprintIdArgs),
}

#[derive(Debug, Args)]
struct BlueprintTargetSetArgs {
    /// id of blueprint to make target
    blueprint_id: BlueprintUuid,
    /// whether this blueprint should be enabled
    enabled: BlueprintTargetSetEnabled,
    /// if specified, diff against the current target and wait for confirmation
    /// before proceeding
    #[clap(long)]
    diff: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum BlueprintTargetSetEnabled {
    /// set the new current target as enabled
    Enabled,
    /// set the new current target as disabled
    Disabled,
    /// use the enabled setting from the parent blueprint
    Inherit,
}

#[derive(Debug, Args)]
struct BlueprintImportArgs {
    /// path to a file containing a JSON-serialized blueprint
    input: Utf8PathBuf,
}

#[derive(Debug, Args)]
struct ClickhousePolicyArgs {
    #[command(subcommand)]
    command: ClickhousePolicyCommands,
}

#[derive(Debug, Subcommand)]
enum ClickhousePolicyCommands {
    /// Get the current policy
    Get,
    /// Set the new policy
    Set(ClickhousePolicySetArgs),
}

#[derive(Debug, Args)]
struct ClickhousePolicySetArgs {
    mode: ClickhousePolicyMode,

    /// The number of servers in a clickhouse cluster
    #[arg(long, default_value_t = 3)]
    target_servers: u8,
    /// The number of keepers in a clickhouse cluster
    #[arg(long, default_value_t = 5)]
    target_keepers: u8,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ClickhousePolicyMode {
    /// Run only a single node clickhouse instance
    SingleNodeOnly,
    // Run only a clickhouse cluster
    ClusterOnly,
    // Run both single-node and clustered clickhouse deployments
    Both,
}

#[derive(Debug, Args)]
struct FetchOmdbArgs {
    /// output path to write the fetched omdb
    output: Utf8PathBuf,
}

#[derive(Debug, Args)]
struct OximeterReadPolicyArgs {
    #[command(subcommand)]
    command: OximeterReadPolicyCommands,
}

#[derive(Debug, Subcommand)]
enum OximeterReadPolicyCommands {
    /// Get the current policy
    Get,
    /// Set the new policy
    Set(OximeterReadPolicySetArgs),
}

#[derive(Debug, Args)]
struct OximeterReadPolicySetArgs {
    mode: OximeterReadPolicyMode,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum OximeterReadPolicyMode {
    /// Read from the clickhouse single node
    SingleNode,
    /// Read from the clickhouse cluster
    Cluster,
}

#[derive(Debug, Args)]
struct SagasArgs {
    #[command(subcommand)]
    command: SagasCommands,
}

#[derive(Debug, Subcommand)]
enum SagasCommands {
    /// List sagas run by this Nexus
    ///
    /// Note that this is reporting in-memory state about sagas run by *this*
    /// Nexus instance.  You'll get different answers if you ask different Nexus
    /// instances.
    List,

    /// Create a "demo" saga
    ///
    /// This saga will wait until it's explicitly completed using the
    /// "demo-complete" subcommand.
    DemoCreate,

    /// Complete a demo saga started with "demo-create".
    DemoComplete(DemoSagaIdArgs),
}

#[derive(Debug, Args)]
struct DemoSagaIdArgs {
    demo_saga_id: DemoSagaUuid,
}

#[derive(Debug, Args)]
struct SledsArgs {
    #[command(subcommand)]
    command: SledsCommands,
}

#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum SledsCommands {
    /// List all uninitialized sleds
    ListUninitialized,
    /// Expunge a sled (DANGEROUS)
    Expunge(SledExpungeArgs),
    /// Expunge a disk (DANGEROUS)
    ExpungeDisk(DiskExpungeArgs),
}

#[derive(Debug, Args)]
struct SledAddArgs {
    /// sled's serial number
    serial: String,
    /// sled's part number
    part: String,
}

#[derive(Debug, Args)]
struct SledExpungeArgs {
    // expunge is _extremely_ dangerous, so we also require a database
    // connection to perform some safety checks
    #[clap(flatten)]
    db_url_opts: DbUrlOptions,

    /// sled ID
    sled_id: SledUuid,
}

#[derive(Debug, Args)]
struct DiskExpungeArgs {
    // expunge is _extremely_ dangerous, so we also require a database
    // connection to perform some safety checks
    #[clap(flatten)]
    db_url_opts: DbUrlOptions,

    /// Physical disk ID
    physical_disk_id: PhysicalDiskUuid,
}

#[derive(Debug, Args)]
struct SupportBundleArgs {
    #[command(subcommand)]
    command: SupportBundleCommands,
}

#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum SupportBundleCommands {
    /// List all support bundles
    List,
    /// Create a new support bundle
    Create,
    /// Delete a support bundle
    Delete(SupportBundleDeleteArgs),
    /// Download an entire support bundle
    Download(SupportBundleDownloadArgs),
    /// Download the index of a support bundle
    ///
    /// This is a "list of files", from which individual files can be accessed
    GetIndex(SupportBundleIndexArgs),
    /// Download a single file within a support bundle
    GetFile(SupportBundleFileArgs),
    /// Creates a dashboard for viewing the contents of a support bundle
    Inspect(SupportBundleInspectArgs),
}

#[derive(Debug, Args)]
struct TrustQuorumArgs {
    #[command(subcommand)]
    command: TrustQuorumCommands,
}

#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum TrustQuorumCommands {
    GetConfig(TrustQuorumConfigArgs),
    LrtqUpgrade,
    RemoveSled(TrustQuorumRemoveSledArgs),
}

#[derive(Debug, Clone, Copy, Args)]
struct TrustQuorumConfigArgs {
    rack_id: RackUuid,
    epoch: TrustQuorumEpochOrLatest,
}

#[derive(Debug, Args)]
struct TrustQuorumRemoveSledArgs {
    // remove is _extremely_ dangerous, so we also require a database
    // connection to perform some safety checks. These are only possible when
    // removing by sled ID; a sled identified by baseboard may have no database
    // record at all.
    #[clap(flatten)]
    db_url_opts: DbUrlOptions,

    /// ID of the rack to remove the sled from
    rack_id: RackUuid,

    /// ID of the sled to remove
    #[clap(
        long,
        conflicts_with_all = ["part_number", "serial_number"],
        required_unless_present_any = ["part_number", "serial_number"],
    )]
    sled_id: Option<SledUuid>,

    /// part number of the sled to remove, for a sled with no database record
    #[clap(long, requires = "serial_number")]
    part_number: Option<String>,

    /// serial number of the sled to remove, for a sled with no database record
    #[clap(long, requires = "part_number")]
    serial_number: Option<String>,
}

impl TrustQuorumRemoveSledArgs {
    fn baseboard_id(&self) -> Option<BaseboardId> {
        let part_number = self.part_number.clone()?;
        let serial_number = self.serial_number.clone()?;
        Some(BaseboardId { part_number, serial_number })
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum TrustQuorumEpochOrLatest {
    Latest,
    Epoch(Epoch),
}

impl FromStr for TrustQuorumEpochOrLatest {
    type Err = ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if matches!(s, "latest" | "current") {
            Ok(Self::Latest)
        } else {
            let i: u64 = s.parse()?;
            Ok(Self::Epoch(Epoch(i)))
        }
    }
}

#[derive(Debug, Args)]
struct SupportBundleDeleteArgs {
    id: SupportBundleUuid,
}

#[derive(Debug, Args)]
struct SupportBundleDownloadArgs {
    id: SupportBundleUuid,

    /// Optional output path where the file should be written,
    /// instead of stdout.
    #[arg(short, long)]
    output: Option<Utf8PathBuf>,

    /// If "true" and using an output path, resumes downloading.
    ///
    /// This assumes the contents of "output" are already valid, and resumes
    /// downloading at the end of the file.
    #[arg(short, long, default_value_t = false)]
    resume: bool,
}

#[derive(Debug, Args)]
struct SupportBundleIndexArgs {
    id: SupportBundleUuid,
}

#[derive(Debug, Args)]
struct SupportBundleFileArgs {
    id: SupportBundleUuid,
    path: Utf8PathBuf,
    /// Optional output path where the file should be written,
    /// instead of stdout.
    #[arg(short, long)]
    output: Option<Utf8PathBuf>,
}

#[derive(Debug, Args)]
struct SupportBundleInspectArgs {
    /// A specific bundle to inspect.
    ///
    /// If none is supplied, the latest active bundle is used.
    /// Mutually exclusive with "path".
    #[arg(short, long)]
    id: Option<SupportBundleUuid>,

    /// A local bundle file to inspect.
    ///
    /// If none is supplied, the latest active bundle is used.
    /// Mutually exclusive with "id".
    #[arg(short, long)]
    path: Option<Utf8PathBuf>,
}

#[derive(Debug, Args)]
struct UpdateStatusArgs {
    /// Show full details of all updateable components.
    #[arg(long)]
    details: bool,
}

impl NexusArgs {
    /// Run a `omdb nexus` subcommand.
    pub(crate) async fn run_cmd(
        &self,
        omdb: &Omdb,
        log: &slog::Logger,
    ) -> Result<(), anyhow::Error> {
        let nexus_url = match &self.nexus_internal_url {
            Some(cli_or_env_url) => cli_or_env_url.clone(),
            None => {
                eprintln!(
                    "note: Nexus URL not specified.  Will pick one from DNS."
                );
                let addr = omdb
                    .dns_lookup_one(log.clone(), ServiceName::NexusLockstep)
                    .await?;
                format!("http://{}", addr)
            }
        };
        eprintln!("note: using Nexus URL {}", nexus_url);
        let client =
            nexus_lockstep_client::Client::new(&nexus_url, log.clone())
                .expect("Nexus lockstep client");

        match &self.command {
            NexusCommands::BackgroundTasks(BackgroundTasksArgs {
                command: BackgroundTasksCommands::Doc,
            }) => cmd_nexus_background_tasks_doc(&client).await,
            NexusCommands::BackgroundTasks(BackgroundTasksArgs {
                command: BackgroundTasksCommands::List,
            }) => cmd_nexus_background_tasks_list(&client).await,
            NexusCommands::BackgroundTasks(BackgroundTasksArgs {
                command: BackgroundTasksCommands::Show(args),
            }) => cmd_nexus_background_tasks_show(&client, args).await,
            NexusCommands::BackgroundTasks(BackgroundTasksArgs {
                command: BackgroundTasksCommands::PrintReport(args),
            }) => {
                cmd_nexus_background_tasks_print_report(
                    &client,
                    args,
                    omdb.output.color,
                )
                .await
            }
            NexusCommands::BackgroundTasks(BackgroundTasksArgs {
                command: BackgroundTasksCommands::Activate(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_background_tasks_activate(&client, args, token).await
            }

            NexusCommands::Blueprints(BlueprintsArgs {
                command: BlueprintsCommands::List,
            }) => cmd_nexus_blueprints_list(&client).await,
            NexusCommands::Blueprints(BlueprintsArgs {
                command: BlueprintsCommands::Show(args),
            }) => cmd_nexus_blueprints_show(&client, args).await,
            NexusCommands::Blueprints(BlueprintsArgs {
                command: BlueprintsCommands::Diff(args),
            }) => cmd_nexus_blueprints_diff(&client, args).await,
            NexusCommands::Blueprints(BlueprintsArgs {
                command: BlueprintsCommands::Delete(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_blueprints_delete(&client, args, token).await
            }
            NexusCommands::Blueprints(BlueprintsArgs {
                command:
                    BlueprintsCommands::Target(BlueprintsTargetArgs {
                        command: BlueprintTargetCommands::Show,
                    }),
            }) => cmd_nexus_blueprints_target_show(&client).await,
            NexusCommands::Blueprints(BlueprintsArgs {
                command:
                    BlueprintsCommands::Target(BlueprintsTargetArgs {
                        command: BlueprintTargetCommands::Set(args),
                    }),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_blueprints_target_set(&client, args, token).await
            }
            NexusCommands::Blueprints(BlueprintsArgs {
                command:
                    BlueprintsCommands::Target(BlueprintsTargetArgs {
                        command: BlueprintTargetCommands::Enable(args),
                    }),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_blueprints_target_set_enabled(
                    &client, args, true, token,
                )
                .await
            }
            NexusCommands::Blueprints(BlueprintsArgs {
                command:
                    BlueprintsCommands::Target(BlueprintsTargetArgs {
                        command: BlueprintTargetCommands::Disable(args),
                    }),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_blueprints_target_set_enabled(
                    &client, args, false, token,
                )
                .await
            }
            NexusCommands::Blueprints(BlueprintsArgs {
                command: BlueprintsCommands::Regenerate,
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_blueprints_regenerate(&client, token).await
            }
            NexusCommands::Blueprints(BlueprintsArgs {
                command: BlueprintsCommands::Import(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_blueprints_import(&client, token, args).await
            }

            NexusCommands::ClickhousePolicy(ClickhousePolicyArgs {
                command,
            }) => match command {
                ClickhousePolicyCommands::Get => {
                    cmd_nexus_clickhouse_policy_get(&client).await
                }
                ClickhousePolicyCommands::Set(args) => {
                    let token = omdb.check_allow_destructive()?;
                    cmd_nexus_clickhouse_policy_set(&client, args, token).await
                }
            },

            NexusCommands::FetchOmdb(args) => {
                cmd_nexus_fetch_omdb(&client, args).await
            }

            NexusCommands::MgsUpdates => cmd_nexus_mgs_updates(&client).await,

            NexusCommands::OximeterReadPolicy(OximeterReadPolicyArgs {
                command,
            }) => match command {
                OximeterReadPolicyCommands::Get => {
                    cmd_nexus_oximeter_read_policy_get(&client).await
                }
                OximeterReadPolicyCommands::Set(args) => {
                    let token = omdb.check_allow_destructive()?;
                    cmd_nexus_oximeter_read_policy_set(&client, args, token)
                        .await
                }
            },

            NexusCommands::Quiesce(args) => {
                cmd_nexus_quiesce(&omdb, &client, args).await
            }

            NexusCommands::ReconfiguratorConfig(args) => {
                cmd_nexus_reconfigurator_config(&omdb, &client, args).await
            }

            NexusCommands::Sagas(SagasArgs { command }) => {
                if self.nexus_internal_url.is_none() {
                    eprintln!(
                        "{}",
                        textwrap::wrap(
                            "WARNING: A Nexus instance was selected from DNS \
                            because a specific one was not specified.  But \
                            the `omdb nexus sagas` commands usually only make \
                            sense when targeting a specific Nexus instance.",
                            80
                        )
                        .join("\n")
                    );
                }
                match command {
                    SagasCommands::List => cmd_nexus_sagas_list(&client).await,
                    SagasCommands::DemoCreate => {
                        let token = omdb.check_allow_destructive()?;
                        cmd_nexus_sagas_demo_create(&client, token).await
                    }
                    SagasCommands::DemoComplete(args) => {
                        let token = omdb.check_allow_destructive()?;
                        cmd_nexus_sagas_demo_complete(&client, args, token)
                            .await
                    }
                }
            }

            NexusCommands::Sleds(SledsArgs {
                command: SledsCommands::ListUninitialized,
            }) => cmd_nexus_sleds_list_uninitialized(&client).await,
            NexusCommands::Sleds(SledsArgs {
                command: SledsCommands::Expunge(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_sled_expunge(&client, args, omdb, log, token).await
            }
            NexusCommands::Sleds(SledsArgs {
                command: SledsCommands::ExpungeDisk(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_sled_expunge_disk(&client, args, omdb, log, token)
                    .await
            }
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::List,
            }) => cmd_nexus_support_bundles_list(&client).await,
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::Create,
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_support_bundles_create(&client, token).await
            }
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::Delete(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_support_bundles_delete(&client, args, token).await
            }
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::Download(args),
            }) => cmd_nexus_support_bundles_download(&client, args).await,
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::GetIndex(args),
            }) => cmd_nexus_support_bundles_get_index(&client, args).await,
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::GetFile(args),
            }) => cmd_nexus_support_bundles_get_file(&client, args).await,
            NexusCommands::SupportBundles(SupportBundleArgs {
                command: SupportBundleCommands::Inspect(args),
            }) => cmd_nexus_support_bundles_inspect(&client, args).await,
            NexusCommands::TrustQuorum(TrustQuorumArgs {
                command: TrustQuorumCommands::GetConfig(args),
            }) => cmd_nexus_trust_quorum_get_config(&client, args).await,
            NexusCommands::TrustQuorum(TrustQuorumArgs {
                command: TrustQuorumCommands::LrtqUpgrade,
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_trust_quorum_lrtq_upgrade(&client, token).await
            }
            NexusCommands::TrustQuorum(TrustQuorumArgs {
                command: TrustQuorumCommands::RemoveSled(args),
            }) => {
                let token = omdb.check_allow_destructive()?;
                cmd_nexus_trust_quorum_remove_sled(
                    &client, args, omdb, log, token,
                )
                .await
            }
            NexusCommands::UpdateStatus(args) => {
                cmd_nexus_update_status(&client, args).await
            }
            NexusCommands::FmConfig(args) => {
                cmd_nexus_fm_config(omdb, &client, args).await
            }
        }
    }
}

/// Runs `omdb nexus background-tasks doc`
async fn cmd_nexus_background_tasks_doc(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let response =
        client.bgtask_list().await.context("listing background tasks")?;
    let tasks = response.into_inner();
    let tasks: BTreeMap<_, _> = tasks.into_iter().collect();
    for (_, bgtask) in &tasks {
        println!("task: {:?}", bgtask.name);
        println!(
            "{}",
            textwrap::fill(
                &bgtask.description,
                &textwrap::Options::new(80)
                    .initial_indent("    ")
                    .subsequent_indent("    ")
            )
        );

        println!("\n");
    }

    Ok(())
}

/// Runs `omdb nexus background-tasks list`
async fn cmd_nexus_background_tasks_list(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let response =
        client.bgtask_list().await.context("listing background tasks")?;
    // Convert the HashMap to a BTreeMap because we want the keys in sorted
    // order.
    let tasks = response.into_inner().into_iter().collect::<BTreeMap<_, _>>();
    let table_rows = tasks.values().map(BackgroundTaskStatusRow::from);
    let table = tabled::Table::new(table_rows)
        .with(tabled::settings::Style::empty())
        .with(tabled::settings::Padding::new(0, 1, 0, 0))
        .to_string();
    println!("{}", table);
    Ok(())
}

/// Runs `omdb nexus background-tasks show`
async fn cmd_nexus_background_tasks_show(
    client: &nexus_lockstep_client::Client,
    args: &BackgroundTasksShowArgs,
) -> Result<(), anyhow::Error> {
    let response =
        client.bgtask_list().await.context("listing background tasks")?;
    // Convert the HashMap to a BTreeMap because we want the keys in sorted
    // order.
    let mut tasks =
        response.into_inner().into_iter().collect::<BTreeMap<_, _>>();

    // Now, pick out the tasks that the user selected.
    //
    // The set of user tasks may include:
    //
    // - nothing at all, in which case we include all tasks
    // - individual task names
    // - certain groups that we recognize, like "dns_external" for all the tasks
    //   related to external DNS propagation.  "all" means "all tasks".
    let selected_set: BTreeSet<_> =
        args.tasks.iter().map(AsRef::as_ref).collect();
    let selected_all = selected_set.is_empty() || selected_set.contains("all");
    if !selected_all {
        for s in &selected_set {
            if !tasks.contains_key(*s)
                && *s != "all"
                && *s != "dns_external"
                && *s != "dns_internal"
            {
                bail!(
                    "unknown task name: {:?} (known task names: all, \
                    dns_external, dns_internal, {})",
                    s,
                    tasks.keys().join(", ")
                );
            }
        }

        tasks.retain(|k, _| {
            selected_set.contains(k.as_str())
                || selected_set.contains("all")
                || (selected_set.contains("dns_external")
                    && k.starts_with("dns_")
                    && k.ends_with("_external"))
                || (selected_set.contains("dns_internal")
                    && k.starts_with("dns_")
                    && k.ends_with("_internal"))
        });
    }

    let opts = BackgroundTasksPrintOpts {
        show_executing_info: !args.no_executing_info,
    };

    // Some tasks should be grouped and printed together in a certain order,
    // even though their names aren't alphabetical.  Notably, the DNS tasks
    // logically go from config -> servers -> propagation, so we want to print
    // them in that order.  So we pick these out first and then print anything
    // else that we find in alphabetical order.
    for name in [
        "dns_config_internal",
        "dns_servers_internal",
        "dns_propagation_internal",
        "dns_config_external",
        "dns_servers_external",
        "dns_propagation_external",
        "nat_garbage_collector",
        "blueprint_loader",
        "blueprint_executor",
    ] {
        if let Some(bgtask) = tasks.remove(name) {
            print_task(&bgtask, &opts);
        } else if selected_all {
            eprintln!("warning: expected to find background task {:?}", name);
        }
    }

    for (_, bgtask) in &tasks {
        print_task(bgtask, &opts);
    }

    Ok(())
}

/// Runs `omdb nexus background-tasks print-report`
async fn cmd_nexus_background_tasks_print_report(
    client: &nexus_lockstep_client::Client,
    args: &BackgroundTasksPrintReportArgs,
    color: ColorChoice,
) -> Result<(), anyhow::Error> {
    let response = client
        .bgtask_view(&args.task)
        .await
        .context("fetching background task")?;
    let task = response.into_inner();
    match task.last {
        LastResult::NeverCompleted => {
            bail!("task {:?} has never completed", args.task);
        }
        LastResult::Completed(last) => {
            // Clone the details so the original details are preserved for the
            // error below.
            let event_buffer = extract_event_buffer(&mut last.details.clone())
                .with_context(|| {
                    format!(
                        "error extracting `event_report` from task details \
                         -- found {:?}",
                        last.details
                    )
                })?;
            let Some(event_buffer) = event_buffer else {
                bail!("task {:?} has no event report", args.task);
            };

            let mut line_display = LineDisplay::new(std::io::stdout());
            line_display.set_start_time(last.start_time);
            if should_colorize(color, supports_color::Stream::Stdout) {
                line_display.set_styles(LineDisplayStyles::colorized());
            }

            line_display.write_event_buffer(&event_buffer)?;
        }
    }

    Ok(())
}

/// Runs `omdb nexus background-tasks activate`
async fn cmd_nexus_background_tasks_activate(
    client: &nexus_lockstep_client::Client,
    args: &BackgroundTasksActivateArgs,
    // This isn't quite "destructive" in the sense that of it being potentially
    // dangerous, but it does modify the system rather than being a read-only
    // view on it.
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let body =
        BackgroundTasksActivateRequest { bgtask_names: args.tasks.clone() };
    client
        .bgtask_activate(&body)
        .await
        .context("error activating background tasks")?;

    eprintln!("activated background tasks: {}", args.tasks.join(", "));
    Ok(())
}

#[derive(Clone, Debug)]
struct BackgroundTasksPrintOpts {
    show_executing_info: bool,
}

fn print_task(bgtask: &BackgroundTask, opts: &BackgroundTasksPrintOpts) {
    println!("task: {:?}", bgtask.name);
    println!(
        "  configured period: every {}",
        humantime::format_duration(bgtask.period.clone().into())
    );
    if opts.show_executing_info {
        print!("  currently executing: ");
        match &bgtask.current {
            CurrentStatus::Idle => println!("no"),
            CurrentStatus::Running(current) => {
                let elapsed = std::time::SystemTime::from(current.start_time)
                    .elapsed()
                    .map(|s| format!("{:.3}ms", s.as_millis()))
                    .unwrap_or_else(|error| format!("(unknown: {:#})", error));
                print!(
                    "iter {}, triggered by {}\n",
                    current.iteration,
                    reason_str(&current.reason)
                );
                print!(
                    "    started at {}, running for {}\n",
                    humantime::format_rfc3339_millis(current.start_time.into()),
                    elapsed,
                );
            }
        }
    }

    print!("  last completed activation: ");
    match &bgtask.last {
        LastResult::NeverCompleted => print!("never\n"),
        LastResult::Completed(last) => {
            print!(
                "iter {}, triggered by {}\n",
                last.iteration,
                reason_str(&last.reason)
            );
            print_run_time(last.start_time, last.elapsed.clone().into(), 4)
        }
    };

    // Print extra task-specific information.  This data is particularly
    // unstable -- it gets exposed by background tasks as unstructured
    // (schemaless) data.  We make a best effort to interpret it.
    if let LastResult::Completed(completed) = &bgtask.last {
        print_task_details(&bgtask, &completed.details);
    }
}

fn print_run_time(start_time: DateTime<Utc>, elapsed: Duration, indent: usize) {
    print!(
        "{:>indent$}started at {} ({}s ago) and ran for {:.3}ms\n",
        "",
        humantime::format_rfc3339_millis(start_time.into()),
        (Utc::now() - start_time).num_seconds(),
        elapsed.as_millis(),
    );
}

fn print_start_end_time(
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    indent: usize,
) {
    if let Ok(elapsed) = end.signed_duration_since(start).to_std() {
        print_run_time(start, elapsed, indent);
    } else {
        println!(
            "{:indent$}started at: {} (end time {} less than start time, \
            which seems weird?)",
            "",
            humantime::format_rfc3339_millis(start.into()),
            humantime::format_rfc3339_millis(end.into()),
        );
    }
}

/// Interprets the unstable, schemaless output from each particular background
/// task and print a human-readable summary
///
/// Each activation of a background task produces an arbitrary JSON value that
/// gets passed to us here.  The task can put whatever status it wants here --
/// it's solely for debugging.  This function decodes these values and prints
/// them out.
///
/// As implied by not having a schema, the specific values are currently
/// undocumented and unstable (subject to change).  That does make this code
/// both ugly and brittle.  It's not a fatal error to fail to parse these, but
/// we do warn the user if that happens.
fn print_task_details(bgtask: &BackgroundTask, details: &serde_json::Value) {
    // All tasks might produce an "error" property.  If we find one, print that
    // out and stop.
    #[derive(Deserialize)]
    struct TaskError {
        error: String,
    }
    if let Ok(found_error) =
        serde_json::from_value::<TaskError>(details.clone())
    {
        println!("    last completion reported error: {}", found_error.error);
        println!("");
        return;
    }

    // The rest is task-specific, keyed by the name.
    let name = &bgtask.name;
    match name.as_str() {
        "abandoned_vmm_reaper" => {
            print_task_abandoned_vmm_reaper(details);
        }
        "vmm_stop_for_update" => {
            print_task_vmm_stop_for_update(details);
        }
        "attached_subnet_manager" => {
            print_task_attached_subnet_manager_status(details);
        }
        "audit_log_cleanup" => {
            print_task_audit_log_cleanup(details);
        }
        "audit_log_timeout_incomplete" => {
            print_task_audit_log_timeout_incomplete(details);
        }
        "blueprint_planner" => {
            print_task_blueprint_planner(details);
        }
        "blueprint_executor" => {
            print_task_blueprint_executor(details);
        }
        "blueprint_loader" => {
            print_task_blueprint_loader(details);
        }
        "blueprint_rendezvous" => {
            print_task_blueprint_rendezvous(details);
        }
        "blueprint_pruner" => {
            print_task_blueprint_pruner(details);
        }
        "dns_config_external" | "dns_config_internal" => {
            print_task_dns_config(details);
        }
        "dns_servers_external" | "dns_servers_internal" => {
            print_task_dns_servers(details);
        }
        "dns_propagation_internal" | "dns_propagation_external" => {
            print_task_dns_propagation(details);
        }
        "external_endpoints" => {
            print_task_external_endpoints(details);
        }
        "instance_reincarnation" => {
            print_task_instance_reincarnation(details);
        }
        "instance_updater" => {
            print_task_instance_updater(details);
        }
        "instance_watcher" => {
            print_task_instance_watcher(details);
        }
        "capacity_metrics" => {
            print_task_capacity_metrics(details);
        }
        "inventory_collection" => {
            print_task_inventory_collection(details);
        }
        "inventory_loader" => {
            print_task_inventory_load(details);
        }
        "lookup_region_port" => {
            print_task_lookup_region_port(details);
        }
        "phantom_disks" => {
            print_task_phantom_disks(details);
        }
        "physical_disk_adoption" => {
            print_task_physical_disk_adoption(details);
        }
        "probe_distributor" => {
            print_task_probe_distributor(details);
        }
        "read_only_region_replacement_start" => {
            print_task_read_only_region_replacement_start(details);
        }
        "reconfigurator_config_watcher" => {
            print_task_reconfigurator_config_watcher(details);
        }
        "region_replacement" => {
            print_task_region_replacement(details);
        }
        "region_replacement_driver" => {
            print_task_region_replacement_driver(details);
        }
        "region_snapshot_replacement_finish" => {
            print_task_region_snapshot_replacement_finish(details);
        }
        "region_snapshot_replacement_garbage_collection" => {
            print_task_region_snapshot_replacement_garbage_collection(details);
        }
        "region_snapshot_replacement_start" => {
            print_task_region_snapshot_replacement_start(details);
        }
        "region_snapshot_replacement_step" => {
            print_task_region_snapshot_replacement_step(details);
        }
        "saga_recovery" => {
            print_task_saga_recovery(details);
        }
        "service_firewall_rule_propagation" => {
            print_task_service_firewall_rule_propagation(details);
        }
        "session_cleanup" => {
            print_task_session_cleanup(details);
        }
        "sled_expunge" => {
            print_task_sled_expunge(details);
        }
        "sp_ereport_ingester" => {
            print_task_sp_ereport_ingester(details);
        }
        "support_bundle_collector" => {
            print_task_support_bundle_collector(details);
        }
        "tuf_artifact_replication" => {
            print_task_tuf_artifact_replication(details);
        }
        "tuf_repo_pruner" => {
            print_task_tuf_repo_pruner(details);
        }
        "alert_dispatcher" => {
            print_task_alert_dispatcher(details);
        }
        "webhook_deliverator" => {
            print_task_webhook_deliverator(details);
        }
        "fm_analysis" => {
            print_task_fm_analysis(details);
        }
        "fm_config_loader" => {
            print_task_fm_config_loader(details);
        }
        "fm_sitrep_loader" => {
            print_task_fm_sitrep_loader(details);
        }
        "fm_sitrep_gc" => {
            print_task_fm_sitrep_gc(details);
        }
        "fm_sitrep_history_pruner" => {
            print_task_fm_sitrep_history_pruner(details);
        }
        "fm_rendezvous" => {
            print_task_fm_rendezvous(details);
        }
        "trust_quorum_manager" => {
            print_task_trust_quorum_manager(details);
        }
        "populate_switch_ports" => {
            print_task_populate_switch_ports(details);
        }
        "switch_port_config_manager" => {
            print_task_switch_port_settings_manager(details);
        }
        "vmm_mark_stop_for_update" => {
            print_task_vmm_mark_stop_for_update(details);
        }
        _ => {
            println!(
                "warning: unknown background task: {:?} \
                (don't know how to interpret details: {:?})",
                name, details
            );
        }
    }

    println!("");
}

fn print_task_abandoned_vmm_reaper(details: &serde_json::Value) {
    match serde_json::from_value::<AbandonedVmmReaperStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(AbandonedVmmReaperStatus {
            vmms_found,
            vmms_deleted,
            vmms_already_deleted,
            sled_reservations_deleted,
            errors,
        }) => {
            if !errors.is_empty() {
                println!(
                    "    task did not complete successfully! ({} errors)",
                    errors.len()
                );
                for error in errors {
                    println!("    > {error}");
                }
            }

            const VMMS_FOUND: &'static str = "total abandoned VMMs found:";
            const VMMS_DELETED: &'static str = "  VMM records deleted:";
            const VMMS_ALREADY_DELETED: &'static str =
                "  VMMs already deleted by another Nexus:";
            const SLED_RESERVATIONS_DELETED: &'static str =
                "sled resource reservations deleted:";
            // To align the number column, figure out the length of the
            // longest line of text and add one (so that there's a space).
            //
            // Yes, I *could* just count the number of characters in each
            // line myself, but why do something by hand when you could make
            // the computer do it for you? And, this way, if we change the
            // text, we won't need to figure it out again.
            const WIDTH: usize = const_max_len(&[
                VMMS_FOUND,
                VMMS_DELETED,
                VMMS_ALREADY_DELETED,
                SLED_RESERVATIONS_DELETED,
            ]) + 1;
            const NUM_WIDTH: usize = 3;

            println!("    {VMMS_FOUND:<WIDTH$}{vmms_found:>NUM_WIDTH$}");
            println!("    {VMMS_DELETED:<WIDTH$}{vmms_deleted:>NUM_WIDTH$}");
            println!(
                "    {VMMS_ALREADY_DELETED:<WIDTH$}{:>NUM_WIDTH$}",
                vmms_already_deleted
            );
            println!(
                "    {SLED_RESERVATIONS_DELETED:<WIDTH$}{:>NUM_WIDTH$}",
                sled_reservations_deleted,
            );
        }
    };
}

fn print_task_vmm_stop_for_update(details: &serde_json::Value) {
    use nexus_types::internal_api::background::VmmStopForUpdateDetails;
    use nexus_types::internal_api::background::VmmStopForUpdateStatus;

    match serde_json::from_value::<VmmStopForUpdateStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(VmmStopForUpdateStatus::Disabled) => {
            println!("    task explicitly disabled by config!");
        }
        Ok(VmmStopForUpdateStatus::Enabled(VmmStopForUpdateDetails {
            vmms_stopped_by_sled,
            vmms_failed_to_stop_by_sled,
            error_messages,
        })) => {
            let total: usize =
                vmms_stopped_by_sled.iter().map(|s| s.vmm_ids.len()).sum();
            println!("    VMMs stopped for sled evacuation: {total} total");
            for sled in vmms_stopped_by_sled {
                println!(
                    "      sled_id={} n_stopped={}",
                    sled.sled_id,
                    sled.vmm_ids.len()
                );
            }
            if !vmms_failed_to_stop_by_sled.is_empty() {
                let total_failed: usize = vmms_failed_to_stop_by_sled
                    .iter()
                    .map(|s| s.vmm_ids.len())
                    .sum();
                println!("    VMMs that failed to stop: {total_failed} total");
                for sled in vmms_failed_to_stop_by_sled {
                    println!(
                        "      sled_id={} n_failed_to_stop={}",
                        sled.sled_id,
                        sled.vmm_ids.len()
                    );
                    for vmm in sled.vmm_ids {
                        println!("        vmm_id={}", vmm);
                    }
                }
            }

            if !error_messages.is_empty() {
                let total_err = error_messages.len();
                println!("    Error messages: {total_err} total");
                for error in error_messages {
                    println!("      {error}");
                }
            }
        }
    };
}

fn print_task_blueprint_planner(details: &serde_json::Value) {
    let status =
        match serde_json::from_value::<BlueprintPlannerStatus>(details.clone())
        {
            Ok(status) => status,
            Err(error) => {
                eprintln!(
                    "warning: failed to interpret task details: {:?}: {:?}",
                    error, details
                );
                return;
            }
        };
    match status {
        BlueprintPlannerStatus::Disabled => {
            println!("    blueprint planning explicitly disabled by config!");
        }
        BlueprintPlannerStatus::ConfigNotYetLoaded => {
            println!(
                "    blueprint planning skipped because the reconfigurator \
                 config has not been loaded yet"
            );
        }
        BlueprintPlannerStatus::LimitReached { limit, report } => {
            println!(
                "    blueprint auto-planning disabled because \
                 current blueprint count >= limit ({limit}); planning report \
                 contains what would have been stored had the limit not been \
                 reached",
            );
            println!("{report}");
        }
        BlueprintPlannerStatus::Error(error) => {
            println!("    task did not complete successfully: {error}");
        }
        BlueprintPlannerStatus::Unchanged {
            parent_blueprint_id,
            report,
            blueprint_count,
            limit,
        } => {
            println!("    plan unchanged from parent {parent_blueprint_id}");
            println!(
                "    note: {}/{} blueprints in database",
                blueprint_count, limit
            );
            println!("{report}");
        }
        BlueprintPlannerStatus::LostRace {
            parent_blueprint_id,
            report,
            blueprint_count,
            limit,
        } => {
            println!(
                "    planned new blueprint from parent {parent_blueprint_id}, \
                     but another Nexus changed the target first"
            );
            println!(
                "    note: {}/{} blueprints in database",
                blueprint_count, limit
            );
            println!("{report}");
        }
        BlueprintPlannerStatus::Targeted {
            parent_blueprint_id: _,
            blueprint_id,
            report,
            blueprint_count,
            limit,
        } => {
            println!(
                "    planned new blueprint {blueprint_id}, \
                     and made it the current target"
            );
            println!(
                "    note: {}/{} blueprints in database",
                blueprint_count, limit,
            );
            println!("{report}");
        }
    }
}

fn print_task_blueprint_executor(details: &serde_json::Value) {
    let mut value = details.clone();
    // Extract and remove the event report. (If we don't do this, the
    // `Debug` output can be quite large.)
    //
    // TODO: show more of the event buffer.
    let event_buffer = extract_event_buffer(&mut value);

    #[derive(Deserialize)]
    struct BlueprintExecutorStatus {
        target_id: Uuid,
        enabled: bool,
        execution_error: Option<SerializableError>,
    }

    match serde_json::from_value::<BlueprintExecutorStatus>(value) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            // TODO: switch the other outputs to tabled as well.
            let mut builder = tabled::builder::Builder::default();
            builder.push_record([
                "target blueprint:".to_string(),
                status.target_id.to_string(),
            ]);
            builder.push_record([
                "execution:".to_string(),
                if status.enabled {
                    "enabled".to_string()
                } else {
                    "disabled".to_string()
                },
            ]);

            push_event_buffer_summary(event_buffer, &mut builder);

            match status.execution_error {
                Some(error) => {
                    builder
                        .push_record(["error:".to_string(), error.to_string()]);

                    for source in error.sources() {
                        builder.push_record([
                            "  caused by:".to_string(),
                            source.to_string(),
                        ]);
                    }
                }
                None => {
                    builder.push_record([
                        "error:".to_string(),
                        "(none)".to_string(),
                    ]);
                }
            }

            let mut table = builder.build();
            bgtask_apply_kv_style(&mut table);
            println!("{}", table);
        }
    }
}

fn print_task_blueprint_loader(details: &serde_json::Value) {
    #[derive(Deserialize)]
    struct BlueprintLoaderStatus {
        target_id: Uuid,
        time_created: DateTime<Utc>,
        status: String,
        enabled: bool,
    }

    match serde_json::from_value::<BlueprintLoaderStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            println!("    target blueprint: {}", status.target_id);
            println!(
                "    execution:        {}",
                if status.enabled { "enabled" } else { "disabled" }
            );
            println!(
                "    created at:       {}",
                humantime::format_rfc3339_millis(status.time_created.into())
            );
            println!("    status:           {}", status.status);
        }
    }
}

fn print_datasets_rendezvous_stats(
    stats: &DatasetsRendezvousStats,
    dataset_name: &'static str,
) {
    let DatasetsRendezvousStats {
        num_inserted,
        num_already_exist,
        num_not_in_inventory,
        num_tombstoned,
        num_already_tombstoned,
    } = stats;

    println!("    {dataset_name} rendezvous counts:");
    println!("        num_inserted:           {num_inserted}");
    println!("        num_already_exist:      {num_already_exist}");
    println!("        num_not_in_inventory:   {num_not_in_inventory}");
    println!("        num_tombstoned:         {num_tombstoned}");
    println!("        num_already_tombstoned: {num_already_tombstoned}");
}

fn print_task_blueprint_rendezvous(details: &serde_json::Value) {
    match serde_json::from_value::<BlueprintRendezvousStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            let BlueprintRendezvousStatus {
                blueprint_id,
                sled_blueprint_availability,
                datasets,
            } = status;
            println!("    target blueprint:     {blueprint_id}");

            match datasets {
                DatasetRendezvousOutcome::NoInventoryCollection => {
                    println!(
                        "    inventory collection: none loaded yet; dataset \
                         reconciliation skipped"
                    );
                }
                DatasetRendezvousOutcome::Error {
                    inventory_collection_id,
                    error,
                } => {
                    println!(
                        "    inventory collection: {inventory_collection_id}"
                    );
                    println!("    dataset reconciliation failed: {error}");
                }
                DatasetRendezvousOutcome::Reconciled {
                    inventory_collection_id,
                    stats,
                } => {
                    println!(
                        "    inventory collection: {inventory_collection_id}"
                    );
                    print_dataset_rendezvous_stats(&stats);
                }
            }

            match sled_blueprint_availability {
                SledBlueprintAvailabilityRendezvousOutcome::Error(error) => {
                    println!(
                        "    sled_blueprint_availability reconciliation \
                         failed: {error}"
                    );
                }
                SledBlueprintAvailabilityRendezvousOutcome::Reconciled(
                    stats,
                ) => {
                    print_sled_blueprint_availability_rendezvous_stats(&stats);
                }
            }
        }
    }
}

fn print_task_blueprint_pruner(details: &serde_json::Value) {
    match serde_json::from_value::<BlueprintPrunerStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {}: {:?}",
            InlineErrorChain::new(&error),
            details
        ),
        Ok(status) => {
            print!("{}", status);
        }
    }
}

fn print_dataset_rendezvous_stats(stats: &DatasetRendezvousStats) {
    let DatasetRendezvousStats {
        debug_dataset,
        crucible_dataset,
        local_storage_dataset,
        local_storage_unencrypted_dataset,
    } = stats;

    print_datasets_rendezvous_stats(debug_dataset, "debug_dataset");

    // crucible datasets have a different number of rendezvous stats
    println!("    crucible_dataset rendezvous counts:");
    println!("        num_inserted:         {}", crucible_dataset.num_inserted);
    println!(
        "        num_already_exist:    {}",
        crucible_dataset.num_already_exist
    );
    println!(
        "        num_not_in_inventory: {}",
        crucible_dataset.num_not_in_inventory
    );

    print_datasets_rendezvous_stats(
        local_storage_dataset,
        "local_storage_dataset",
    );

    print_datasets_rendezvous_stats(
        local_storage_unencrypted_dataset,
        "local_storage_unencrypted_dataset",
    );
}

fn print_sled_blueprint_availability_rendezvous_stats(
    stats: &SledBlueprintAvailabilityRendezvousStats,
) {
    let SledBlueprintAvailabilityRendezvousStats {
        num_marked_available,
        num_marked_unavailable,
        num_unchanged,
        num_invariant_violations,
        num_decommissioned,
        num_already_decommissioned,
        num_not_in_blueprint,
        num_decommissioned_not_in_blueprint,
    } = stats;

    println!("    sled_blueprint_availability rendezvous counts:");
    println!(
        "        num_marked_available:                {num_marked_available}"
    );
    println!(
        "        num_marked_unavailable:              \
         {num_marked_unavailable}"
    );
    println!("        num_unchanged:                       {num_unchanged}");
    println!(
        "        num_invariant_violations:            \
         {num_invariant_violations}"
    );
    println!(
        "        num_decommissioned:                  {num_decommissioned}"
    );
    println!(
        "        num_already_decommissioned:          \
         {num_already_decommissioned}"
    );
    println!(
        "        num_not_in_blueprint:                {num_not_in_blueprint}"
    );
    println!(
        "        num_decommissioned_not_in_blueprint: \
         {num_decommissioned_not_in_blueprint}"
    );
}

fn print_task_dns_config(details: &serde_json::Value) {
    // The "dns_config" tasks emit the generation number of the config that
    // they read.
    #[derive(Deserialize)]
    struct DnsConfigSuccess {
        generation: usize,
    }

    match serde_json::from_value::<DnsConfigSuccess>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(found_dns_config) => println!(
            "    last generation found: {}",
            found_dns_config.generation
        ),
    };
}

fn print_task_dns_servers(details: &serde_json::Value) {
    // The "dns_servers" tasks emit the list of servers that were found.
    #[derive(Deserialize)]
    struct DnsServersSuccess {
        addresses: Vec<String>,
    }

    match serde_json::from_value::<DnsServersSuccess>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(found_dns_servers) => {
            println!(
                "    servers found: {}\n",
                found_dns_servers.addresses.len(),
            );

            if !found_dns_servers.addresses.is_empty() {
                #[derive(Tabled)]
                #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
                struct ServerRow<'a> {
                    dns_server_addr: &'a str,
                }

                let mut addrs = found_dns_servers.addresses;
                addrs.sort();
                let rows = addrs
                    .iter()
                    .map(|dns_server_addr| ServerRow { dns_server_addr });
                let table = tabled::Table::new(rows)
                    .with(tabled::settings::Style::empty())
                    .with(tabled::settings::Padding::new(0, 1, 0, 0))
                    .to_string();
                println!("{}", textwrap::indent(&table.to_string(), "      "));
            }
        }
    }
}

fn print_task_dns_propagation(details: &serde_json::Value) {
    // The "dns_propagation" tasks emit a mapping of (dns server address) to
    // (result of propagation attempt).  There's no data in the success
    // variant.  On error, there's an error message.
    #[derive(Deserialize)]
    struct DnsPropSuccess {
        generation: usize,
        server_results: BTreeMap<String, Result<(), String>>,
    }

    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct DnsPropRow<'a> {
        dns_server_addr: &'a str,
        last_result: &'static str,
    }

    match serde_json::from_value::<DnsPropSuccess>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(details) => {
            println!(
                "    attempt to propagate generation: {}\n",
                details.generation
            );
            let server_results = &details.server_results;

            if !server_results.is_empty() {
                let rows =
                    server_results.iter().map(|(addr, result)| DnsPropRow {
                        dns_server_addr: addr,
                        last_result: match result {
                            Ok(_) => "success",
                            Err(_) => "error (see below)",
                        },
                    });

                let table = tabled::Table::new(rows)
                    .with(tabled::settings::Style::empty())
                    .with(tabled::settings::Padding::new(0, 1, 0, 0))
                    .to_string();
                println!("{}", textwrap::indent(&table.to_string(), "      "));
            }

            println!("");
            for (addr, error) in server_results.iter().filter_map(
                |(addr, result)| match result {
                    Ok(_) => None,
                    Err(error) => Some((addr, error)),
                },
            ) {
                println!("    error: server {}: {}", addr, error);
            }
        }
    };
}

fn print_task_external_endpoints(details: &serde_json::Value) {
    // The "external_endpoints" task emits somewhat complex data.
    // This corresponds to the `ExternalEndpoints` type in Nexus.
    #[derive(Deserialize)]
    struct EndpointsFound {
        /// mapping of DNS names on which we serve the API to "endpoint"
        by_dns_name: BTreeMap<String, Endpoint>,
        /// an endpoint used when we cannot figure out the DNS name of an
        /// incoming request
        default_endpoint: Option<Endpoint>,
        /// pending problems related to DNS/TLS configuration
        warnings: Vec<String>,
    }

    #[derive(Deserialize)]
    struct Endpoint {
        /// the silo id whose endpoint this is
        silo_id: Uuid,
        /// TLS certificates that could be used for this endpoint
        /// (digests only)
        tls_certs: Vec<String>,
    }

    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct EndpointRow<'a> {
        #[tabled(rename = " ")]
        is_default: char,
        silo_id: Uuid,
        dns_name: &'a str,
    }

    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct TlsCertRow<'a> {
        dns_name: &'a str,
        digest: &'a str,
    }

    match serde_json::from_value::<EndpointsFound>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(details) => {
            println!(
                "    external API endpoints: {} \
                ('*' below marks default)\n",
                details.by_dns_name.len()
            );
            let endpoint_rows =
                details.by_dns_name.iter().map(|(dns_name, endpoint)| {
                    let is_default = match &details.default_endpoint {
                        Some(e) if e.silo_id == endpoint.silo_id => '*',
                        _ => ' ',
                    };

                    EndpointRow {
                        silo_id: endpoint.silo_id,
                        is_default,
                        dns_name,
                    }
                });
            let table = tabled::Table::new(endpoint_rows)
                .with(tabled::settings::Style::empty())
                .with(tabled::settings::Padding::new(0, 1, 0, 0))
                .to_string();
            println!("{}\n", textwrap::indent(&table.to_string(), "        "));

            let tls_cert_rows: Vec<TlsCertRow> = details
                .by_dns_name
                .iter()
                .flat_map(|(dns_name, endpoint)| {
                    endpoint
                        .tls_certs
                        .iter()
                        .map(|digest| TlsCertRow { dns_name, digest })
                })
                .collect();

            println!("    warnings: {}", details.warnings.len());
            for w in &details.warnings {
                println!("        warning: {}", w);
            }

            println!("");
            println!("    TLS certificates: {}", tls_cert_rows.len());
            if !tls_cert_rows.is_empty() {
                let table = tabled::Table::new(tls_cert_rows)
                    .with(tabled::settings::Style::empty())
                    .with(tabled::settings::Padding::new(0, 1, 0, 0))
                    .to_string();
                println!(
                    "{}",
                    textwrap::indent(&table.to_string(), "        ")
                );
            }
        }
    }
}

fn print_task_instance_reincarnation(details: &serde_json::Value) {
    match serde_json::from_value::<InstanceReincarnationStatus>(details.clone())
    {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            const FOUND: &'static str = "instances eligible for reincarnation:";
            const REINCARNATED: &'static str =
                "instances reincarnated successfully:";
            const CHANGED_STATE: &'static str =
                "instances which changed state before they could reincarnate:";
            const ERRORS: &'static str =
                "instances which failed to reincarnate:";
            const WIDTH: usize =
                const_max_len(&[FOUND, REINCARNATED, CHANGED_STATE, ERRORS]);
            if status.disabled {
                println!(
                    "    instance reincarnation explicitly disabled \
                     by config!"
                );
                return;
            }

            if !status.errors.is_empty() {
                println!(
                    "    errors occurred while finding instances to \
                      reincarnate:"
                );
                for error in &status.errors {
                    println!("    > {error}")
                }
            }

            let n_restart_errors = status.restart_errors.len();
            let n_restarted = status.instances_reincarnated.len();
            let n_changed_state = status.changed_state.len();
            println!(
                "    {FOUND:<WIDTH$} {:>3}",
                status.total_instances_found()
            );
            for (reason, count) in &status.instances_found {
                let reason = format!("  {reason} instances:");
                println!("    {reason:<WIDTH$} {count:>3}",);
            }
            println!("    {REINCARNATED:<WIDTH$} {n_restarted:>3}");
            println!("    {CHANGED_STATE:<WIDTH$} {n_changed_state:>3}",);
            println!("    {ERRORS:<WIDTH$} {n_restart_errors:>3}");

            if n_restart_errors > 0 {
                println!(
                    "    errors occurred while restarting the following \
                     instances:"
                );
                for (id, error) in status.restart_errors {
                    println!("    > {id}: {error}");
                }
            }

            if n_restarted > 0 {
                println!("    the following instances have reincarnated:");
                for id in status.instances_reincarnated {
                    println!("    > {id}")
                }
            }

            if n_changed_state > 0 {
                println!(
                    "    the following instances states changed before \
                     they could be reincarnated:"
                );
                for id in status.changed_state {
                    println!("    > {id}")
                }
            }
        }
    }
}

fn print_task_instance_updater(details: &serde_json::Value) {
    let status = match serde_json::from_value::<InstanceUpdaterStatus>(
        details.clone(),
    ) {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details,
            );
            return;
        }
        Ok(status) => status,
    };
    let errors = status.errors();
    let instances_found = status.total_instances_found();
    let InstanceUpdaterStatus {
        disabled,
        destroyed_active_vmms,
        failed_active_vmms,
        terminated_active_migrations,
        sagas_started,
        sagas_completed,
        saga_errors,
        query_errors,
    } = status;

    if disabled {
        println!("    task explicitly disabled by config!")
    }

    const FOUND: &'static str = "instances in need of updates:";
    const DESTROYED: &'static str = "  instances with Destroyed active VMMs:";
    const FAILED: &'static str = "  instances with Failed active VMMs:";
    const MIGRATIONS: &'static str = "  instances with terminated migrations:";
    const SAGAS_STARTED: &'static str = "update sagas started:";
    const SAGAS_COMPLETED: &'static str =
        "  update sagas completed successfully:";
    const SAGA_ERRORS: &'static str = "  update sagas failed:";
    const QUERY_ERRORS: &'static str = "  errors finding instances to update:";
    const WIDTH: usize = const_max_len(&[
        FOUND,
        DESTROYED,
        FAILED,
        MIGRATIONS,
        SAGAS_STARTED,
        SAGA_ERRORS,
        QUERY_ERRORS,
    ]) + 1;
    const NUM_WIDTH: usize = 3;
    if errors > 0 {
        println!("    task did not complete successfully! ({errors} errors)");
        println!(
            "      {QUERY_ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
            query_errors.len()
        );
        for error in query_errors {
            println!("     > {error}");
        }
        println!(
            "      {SAGA_ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
            saga_errors.len()
        );
        for (instance_id, error) in &saga_errors {
            match instance_id {
                Some(id) => println!("      > {id}: {error}"),
                None => println!("      > {error}"),
            }
        }
    }

    println!("    {FOUND:<WIDTH$}{instances_found:>NUM_WIDTH$}");
    println!("    {DESTROYED:<WIDTH$}{destroyed_active_vmms:>NUM_WIDTH$}",);
    println!("    {FAILED:<WIDTH$}{failed_active_vmms:>NUM_WIDTH$}");
    println!(
        "    {MIGRATIONS:<WIDTH$}{:>NUM_WIDTH$}",
        terminated_active_migrations,
    );
    println!("    {SAGAS_STARTED:<WIDTH$}{sagas_started:>NUM_WIDTH$}");
    println!("    {SAGAS_COMPLETED:<WIDTH$}{sagas_completed:>NUM_WIDTH$}",);
    println!("    {SAGA_ERRORS:<WIDTH$}{:>NUM_WIDTH$}", saga_errors.len());
}

fn print_task_capacity_metrics(details: &serde_json::Value) {
    match serde_json::from_value::<CapacityMetricsStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {error:?}: {details:?}",
        ),
        Ok(status) => {
            println!("    silo samples: {}", status.silo_samples);
            println!("    project samples: {}", status.project_samples);
            println!("    sled samples: {}", status.sled_samples);
            println!("    zpool samples: {}", status.zpool_samples);
        }
    }
}

fn print_task_instance_watcher(details: &serde_json::Value) {
    #[derive(Deserialize)]
    struct TaskSuccess {
        /// total number of instances checked
        total_instances: usize,

        /// number of stale instance metrics that were deleted
        pruned_instances: usize,

        /// update sagas queued due to instance updates.
        update_sagas_queued: usize,

        /// instance states from completed checks.
        ///
        /// this is a mapping of stringified instance states to the number
        /// of instances in that state. these stringified states correspond
        /// to the `state` field recorded by the instance watcher's
        /// `virtual_machine:check` timeseries with the `healthy` field set
        /// to `true`. any changes to the instance state type which cause it
        /// to print differently will be counted as a distinct state.
        instance_states: BTreeMap<String, usize>,

        /// instance check failures.
        ///
        /// this is a mapping of stringified instance check failure reasons
        /// to the number of instances with checks that failed for that
        /// reason. these stringified  failure reasons correspond to the
        /// `state` field recorded by the instance watcher's
        /// `virtual_machine:check` timeseries with the `healthy` field set
        /// to `false`. any changes to the instance state type which cause
        /// it to print differently will be counted as a distinct failure
        /// reason.
        failed_checks: BTreeMap<String, usize>,

        /// instance checks that could not be completed successfully.
        ///
        /// this is a mapping of stringified instance check errors
        /// to the number of instance checks that were not completed due to
        /// that error. these stringified errors correspond to the `reason `
        /// field recorded by the instance watcher's
        /// `virtual_machine:incomplete_check` timeseries. any changes to
        /// the check error type which cause it to print
        /// differently will be counted as a distinct check error.
        incomplete_checks: BTreeMap<String, usize>,
    }

    match serde_json::from_value::<TaskSuccess>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(TaskSuccess {
            total_instances,
            update_sagas_queued,
            pruned_instances,
            instance_states,
            failed_checks,
            incomplete_checks,
        }) => {
            let total_successes: usize = instance_states.values().sum();
            let total_failures: usize = failed_checks.values().sum();
            let total_incomplete: usize = incomplete_checks.values().sum();
            println!("    total instances checked: {total_instances}",);
            println!(
                "    checks completed: {}",
                total_successes + total_failures
            );
            println!("       successful checks: {total_successes}",);
            for (state, count) in &instance_states {
                println!("       -> {count} instances {state}")
            }
            println!("       update sagas queued: {update_sagas_queued}");
            println!("       failed checks: {total_failures}");
            for (failure, count) in &failed_checks {
                println!("       -> {count} {failure}")
            }
            println!(
                "    checks that could not be completed: {total_incomplete}",
            );
            for (error, count) in &incomplete_checks {
                println!("       -> {count} {error} errors")
            }
            println!("    stale instance metrics pruned: {pruned_instances}");
        }
    };
}

fn print_task_inventory_collection(details: &serde_json::Value) {
    #[derive(Deserialize)]
    struct InventorySuccess {
        collection_id: Uuid,
        time_started: DateTime<Utc>,
        time_done: DateTime<Utc>,
    }

    match serde_json::from_value::<InventorySuccess>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(found_inventory) => {
            println!(
                "    last collection id:      {}",
                found_inventory.collection_id
            );
            println!(
                "    last collection started: {}",
                found_inventory
                    .time_started
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            );
            println!(
                "    last collection done:    {}",
                found_inventory
                    .time_done
                    .to_rfc3339_opts(SecondsFormat::Secs, true),
            );
        }
    };
}

fn print_task_inventory_load(details: &serde_json::Value) {
    match serde_json::from_value::<InventoryLoadStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => match status {
            InventoryLoadStatus::Error(error) => {
                println!("    task did not complete successfully: {error}");
            }
            InventoryLoadStatus::NoCollections => {
                println!("    no collections available to load");
            }
            InventoryLoadStatus::Loaded {
                collection_id,
                time_started,
                time_loaded,
            } => {
                println!(
                    "    loaded latest inventory collection as of {}:",
                    humantime::format_rfc3339_millis(time_loaded.into())
                );
                println!(
                    "        collection {collection_id}, taken at {}",
                    humantime::format_rfc3339_millis(time_started.into()),
                );
            }
        },
    };
}

fn print_task_lookup_region_port(details: &serde_json::Value) {
    match serde_json::from_value::<LookupRegionPortStatus>(details.clone()) {
        Ok(LookupRegionPortStatus { found_port_ok, errors }) => {
            println!("    total filled in ports: {}", found_port_ok.len());
            for line in &found_port_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", errors.len());
            for line in &errors {
                println!("    > {line}");
            }
        }

        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details,
        ),
    }
}

fn print_task_phantom_disks(details: &serde_json::Value) {
    #[derive(Deserialize)]
    struct TaskSuccess {
        /// how many phantom disks were deleted ok
        phantom_disk_deleted_ok: usize,

        /// how many phantom disks could not be deleted
        phantom_disk_deleted_err: usize,
    }

    match serde_json::from_value::<TaskSuccess>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(success) => {
            println!(
                "    number of phantom disks deleted: {}",
                success.phantom_disk_deleted_ok
            );
            println!(
                "    number of phantom disk delete errors: {}",
                success.phantom_disk_deleted_err
            );
        }
    };
}

fn print_task_probe_distributor(details: &serde_json::Value) {
    match serde_json::from_value::<ProbeDistributorStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(ProbeDistributorStatus { probes_by_sled, errors }) => {
            let n_total_probes: usize = probes_by_sled.values().sum();
            println!("    succesfully-pushed probes: {} total", n_total_probes);
            for (sled_id, count) in probes_by_sled {
                if count == 0 {
                    continue;
                }
                println!("      sled_id={} n_probes={}", sled_id, count);
            }
            println!("    errors while pushing probes: {} total", errors.len());
            for err in errors {
                println!(
                    "      sled_id={} sled_ip={} error={}",
                    err.sled_id, err.sled_ip, err.error,
                );
            }
        }
    };
}

fn print_task_attached_subnet_manager_status(details: &serde_json::Value) {
    match serde_json::from_value::<AttachedSubnetManagerStatus>(details.clone())
    {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            print!("{}", AttachedSubnetManagerStatusDisplay(&status));
        }
    };
}

struct AttachedSubnetManagerStatusDisplay<'a>(&'a AttachedSubnetManagerStatus);

impl std::fmt::Display for AttachedSubnetManagerStatusDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (dendrite, sled) = match self.0 {
            AttachedSubnetManagerStatus::DatabaseError { error } => {
                writeln!(
                    f,
                    "  error accessing database to list attached subnets:"
                )?;
                writeln!(f, "    {error}")?;
                return Ok(());
            }
            AttachedSubnetManagerStatus::Listed { dendrite, sled } => {
                (dendrite, sled)
            }
        };
        match dendrite {
            Err(err) => {
                writeln!(f, "  error looking up dendrite instances:")?;
                writeln!(f, "    {err}")?;
            }
            Ok(dendrite) if dendrite.is_empty() => {
                writeln!(f, "   no dendrite instances found")?;
            }
            Ok(dendrite) => {
                // Sort the data by switch slot to ensure stable output.
                let mut dendrite: Vec<_> = dendrite.iter().collect();
                dendrite.sort_unstable_by_key(|(switch_slot, _)| **switch_slot);
                for (switch_slot, details) in dendrite {
                    let DendriteSubnetDetails {
                        n_subnets_added,
                        n_subnets_removed,
                        n_total_subnets,
                        errors,
                    } = details;
                    writeln!(
                        f,
                        "   dendrite instance on switch {switch_slot:?}"
                    )?;
                    writeln!(f, "     n_subnets_removed={n_subnets_removed}")?;
                    writeln!(f, "     n_subnets_added={n_subnets_added}")?;
                    writeln!(f, "     n_subnets_total={n_total_subnets}")?;
                    writeln!(f, "     n_errors={}", errors.len())?;
                    for error in errors {
                        writeln!(f, "       {error}")?;
                    }
                }
            }
        }
        if sled.is_empty() {
            writeln!(f, "   no sleds found")?;
        } else {
            let mut sled: Vec<_> = sled.iter().collect();
            sled.sort_unstable_by_key(|(sled_id, _)| **sled_id);
            for (sled_id, details) in sled {
                let SledSubnetDetails { n_subnets, errors } = details;
                writeln!(f, "   sled {sled_id}")?;
                writeln!(f, "     n_subnets={n_subnets}")?;
                writeln!(f, "     n_errors={}", errors.len())?;
                for error in errors {
                    writeln!(f, "       {error}")?;
                }
            }
        }
        Ok(())
    }
}

fn print_task_read_only_region_replacement_start(details: &serde_json::Value) {
    match serde_json::from_value::<ReadOnlyRegionReplacementStartStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    total requests created ok: {}",
                status.requests_created_ok.len(),
            );
            for line in &status.requests_created_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    }
}

fn print_task_reconfigurator_config_watcher(details: &serde_json::Value) {
    match details.get("config_updated").and_then(|v| v.as_bool()) {
        Some(updated) => println!("    config updated: {updated}"),
        None => eprintln!(
            "warning: failed to interpret task details: {:?}",
            details
        ),
    }
}

fn print_task_region_replacement(details: &serde_json::Value) {
    match serde_json::from_value::<RegionReplacementStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    region replacement requests created ok: {}",
                status.requests_created_ok.len()
            );
            for line in &status.requests_created_ok {
                println!("    > {line}");
            }

            println!(
                "    region replacement start sagas started ok: {}",
                status.start_invoked_ok.len()
            );
            for line in &status.start_invoked_ok {
                println!("    > {line}");
            }

            println!(
                "    region replacement requests set to completed ok: {}",
                status.requests_completed_ok.len()
            );
            for line in &status.requests_completed_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    };
}

fn print_task_region_replacement_driver(details: &serde_json::Value) {
    match serde_json::from_value::<RegionReplacementDriverStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    region replacement drive sagas started ok: {}",
                status.drive_invoked_ok.len()
            );
            for line in &status.drive_invoked_ok {
                println!("    > {line}");
            }

            println!(
                "    region replacement finish sagas started ok: {}",
                status.finish_invoked_ok.len()
            );
            for line in &status.finish_invoked_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    };
}

fn print_task_region_snapshot_replacement_finish(details: &serde_json::Value) {
    match serde_json::from_value::<RegionSnapshotReplacementFinishStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    region snapshot replacement finish sagas started \
                ok: {}",
                status.finish_invoked_ok.len()
            );
            for line in &status.finish_invoked_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    }
}

fn print_task_region_snapshot_replacement_garbage_collection(
    details: &serde_json::Value,
) {
    match serde_json::from_value::<RegionSnapshotReplacementGarbageCollectStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    total garbage collections requested: {}",
                status.garbage_collect_requested.len(),
            );
            for line in &status.garbage_collect_requested {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    }
}

fn print_task_region_snapshot_replacement_start(details: &serde_json::Value) {
    match serde_json::from_value::<RegionSnapshotReplacementStartStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    total requests created ok: {}",
                status.requests_created_ok.len(),
            );
            for line in &status.requests_created_ok {
                println!("    > {line}");
            }

            println!(
                "    total start saga invoked ok: {}",
                status.start_invoked_ok.len(),
            );
            for line in &status.start_invoked_ok {
                println!("    > {line}");
            }

            println!(
                "    total requests completed ok: {}",
                status.requests_completed_ok.len(),
            );
            for line in &status.requests_completed_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    }
}

fn print_task_region_snapshot_replacement_step(details: &serde_json::Value) {
    match serde_json::from_value::<RegionSnapshotReplacementStepStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(status) => {
            println!(
                "    total step records created ok: {}",
                status.step_records_created_ok.len(),
            );
            for line in &status.step_records_created_ok {
                println!("    > {line}");
            }

            println!(
                "    total step garbage collect saga invoked ok: {}",
                status.step_garbage_collect_invoked_ok.len(),
            );
            for line in &status.step_garbage_collect_invoked_ok {
                println!("    > {line}");
            }

            println!(
                "    total step saga invoked ok: {}",
                status.step_invoked_ok.len(),
            );
            for line in &status.step_invoked_ok {
                println!("    > {line}");
            }

            println!(
                "    total steps set to volume_deleted ok: {}",
                status.step_set_volume_deleted_ok.len(),
            );
            for line in &status.step_set_volume_deleted_ok {
                println!("    > {line}");
            }

            println!("    errors: {}", status.errors.len());
            for line in &status.errors {
                println!("    > {line}");
            }
        }
    }
}

struct LastPassSuccessDisplay<'a>(&'a LastPassSuccess);

impl std::fmt::Display for LastPassSuccessDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let LastPassSuccess { nfound, nrecovered, nfailed, nskipped, nremoved } =
            self.0;
        writeln!(
            f,
            "        found sagas: {nfound:3} \
             (in-progress, assigned to this Nexus)"
        )?;
        writeln!(f, "        recovered:   {nrecovered:3} (successfully)")?;
        writeln!(f, "        failed:      {nfailed:3}")?;
        writeln!(f, "        skipped:     {nskipped:3} (already running)")?;
        writeln!(f, "        removed:     {nremoved:3} (newly finished)")
    }
}

fn print_task_saga_recovery(details: &serde_json::Value) {
    match serde_json::from_value::<nexus_saga_recovery::Report>(details.clone())
    {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),

        Ok(report) => {
            println!("    since Nexus started:");
            println!(
                "        sagas recovered:         {:3}",
                report.ntotal_recovered
            );
            println!(
                "        sagas recovery errors:   {:3}",
                report.ntotal_failures,
            );
            println!(
                "        sagas observed started:  {:3}",
                report.ntotal_started
            );
            println!(
                "        sagas inferred finished: {:3}",
                report.ntotal_finished
            );
            println!(
                "        missing from SEC:        {:3}",
                report.ntotal_sec_errors_missing,
            );
            println!(
                "        bad state in SEC:        {:3}",
                report.ntotal_sec_errors_bad_state,
            );
            match report.last_pass {
                LastPass::NeverStarted => {
                    println!("    never run");
                }
                LastPass::Failed { message } => {
                    println!("    last pass FAILED: {}", message);
                }
                LastPass::Success(success) => {
                    println!("    last pass:");
                    print!("{}", LastPassSuccessDisplay(&success));
                }
            };

            if report.recent_recoveries.is_empty() {
                println!("    no recovered sagas");
            } else {
                println!(
                    "    recently recovered sagas ({}):",
                    report.recent_recoveries.len()
                );

                #[derive(Tabled)]
                #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
                struct SagaRow {
                    time: String,
                    saga_id: String,
                }
                let table_rows =
                    report.recent_recoveries.iter().map(|r| SagaRow {
                        time: r.time.to_rfc3339_opts(SecondsFormat::Secs, true),
                        saga_id: r.saga_id.to_string(),
                    });
                let table = tabled::Table::new(table_rows)
                    .with(tabled::settings::Style::empty())
                    .with(tabled::settings::Padding::new(0, 1, 0, 0))
                    .to_string();
                println!(
                    "{}",
                    textwrap::indent(&table.to_string(), "        ")
                );
            }

            if report.recent_failures.is_empty() {
                println!("    no saga recovery failures");
            } else {
                println!(
                    "    recent sagas recovery failures ({}):",
                    report.recent_failures.len()
                );

                #[derive(Tabled)]
                #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
                struct SagaRow<'a> {
                    time: String,
                    saga_id: String,
                    message: &'a str,
                }
                let table_rows =
                    report.recent_failures.iter().map(|r| SagaRow {
                        time: r.time.to_rfc3339_opts(SecondsFormat::Secs, true),
                        saga_id: r.saga_id.to_string(),
                        message: &r.message,
                    });
                let table = tabled::Table::new(table_rows)
                    .with(tabled::settings::Style::empty())
                    .with(tabled::settings::Padding::new(0, 1, 0, 0))
                    .to_string();
                println!(
                    "{}",
                    textwrap::indent(&table.to_string(), "        ")
                );
            }
        }
    }
}

fn print_task_audit_log_cleanup(details: &serde_json::Value) {
    match serde_json::from_value::<AuditLogCleanupStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            const DELETED: &str = "rows deleted:";
            const CUTOFF: &str = "cutoff:";
            const MAX_DELETE: &str = "max deleted per activation:";
            const ERROR: &str = "error:";
            const WIDTH: usize =
                const_max_len(&[DELETED, CUTOFF, MAX_DELETE, ERROR]) + 1;

            println!("    {DELETED:<WIDTH$}{}", status.rows_deleted);
            println!(
                "    {CUTOFF:<WIDTH$}{}",
                status.cutoff.to_rfc3339_opts(SecondsFormat::AutoSi, true),
            );
            println!(
                "    {MAX_DELETE:<WIDTH$}{}",
                status.max_deleted_per_activation
            );
            if let Some(error) = &status.error {
                println!("    {ERROR:<WIDTH$}{error}");
            }
        }
    };
}

fn print_task_vmm_mark_stop_for_update(details: &serde_json::Value) {
    match serde_json::from_value::<VmmMarkStopForUpdateStatus>(details.clone())
    {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(VmmMarkStopForUpdateStatus::Disabled) => {
            println!("    task explicitly disabled by config!");
        }
        Ok(VmmMarkStopForUpdateStatus::Enabled(details)) => {
            let VmmMarkStopForUpdateDetails {
                vmms_marked,
                batches,
                batch_size,
                error,
            } = details;

            const MARKED: &str = "VMMs marked to be stopped for an update:";
            const BATCHES: &str = "  batches:";
            const BATCH_SIZE: &str = "batch size:";
            const ERROR: &str = "error:";
            const WIDTH: usize =
                const_max_len(&[MARKED, BATCHES, BATCH_SIZE, ERROR]) + 1;

            println!("    {BATCH_SIZE:<WIDTH$}{batch_size}");
            println!("    {MARKED:<WIDTH$}{}", vmms_marked);
            if batches > 0 {
                println!("    {BATCHES:<WIDTH$}{batches}");
            }
            if let Some(error) = &error {
                println!("    {ERROR:<WIDTH$}{error}");
            }
        }
    };
}

fn print_task_audit_log_timeout_incomplete(details: &serde_json::Value) {
    match serde_json::from_value::<AuditLogTimeoutIncompleteStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            const TIMED_OUT: &str = "timed_out:";
            const CUTOFF: &str = "cutoff:";
            const MAX_UPDATE: &str = "max_timed_out_per_activation:";
            const ERROR: &str = "error:";
            const WIDTH: usize =
                const_max_len(&[TIMED_OUT, CUTOFF, MAX_UPDATE, ERROR]) + 1;

            println!("    {TIMED_OUT:<WIDTH$}{}", status.timed_out);
            println!(
                "    {CUTOFF:<WIDTH$}{}",
                status.cutoff.to_rfc3339_opts(SecondsFormat::AutoSi, true),
            );
            println!(
                "    {MAX_UPDATE:<WIDTH$}{}",
                status.max_timed_out_per_activation
            );
            if let Some(error) = &status.error {
                println!("    {ERROR:<WIDTH$}{error}");
            }
        }
    };
}

fn print_task_session_cleanup(details: &serde_json::Value) {
    match serde_json::from_value::<SessionCleanupStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            const DELETED: &str = "deleted:";
            const CUTOFF: &str = "cutoff:";
            const LIMIT: &str = "limit:";
            const ERROR: &str = "error:";
            const WIDTH: usize =
                const_max_len(&[DELETED, CUTOFF, LIMIT, ERROR]) + 1;

            println!("    {DELETED:<WIDTH$}{}", status.deleted);
            println!(
                "    {CUTOFF:<WIDTH$}{}",
                status.cutoff.to_rfc3339_opts(SecondsFormat::AutoSi, true),
            );
            println!("    {LIMIT:<WIDTH$}{}", status.limit);
            if let Some(error) = &status.error {
                println!("    {ERROR:<WIDTH$}{error}");
            }
        }
    };
}

fn print_task_sled_expunge(details: &serde_json::Value) {
    match serde_json::from_value::<SledExpungeStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            print!("{}", SledExpungeStatusDisplay { status: &status });
        }
    }
}

struct SledExpungeStatusDisplay<'a> {
    status: &'a SledExpungeStatus,
}

impl fmt::Display for SledExpungeStatusDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let requests = match self.status {
            SledExpungeStatus::ListError { error } => {
                writeln!(f, "    error listing unfinished requests:")?;
                writeln!(f, "      {error}")?;
                return Ok(());
            }
            SledExpungeStatus::Listed { requests, mgs_discovery } => {
                match mgs_discovery {
                    SledExpungeMgsDiscovery::NotDone => {}
                    SledExpungeMgsDiscovery::Failed { error } => {
                        writeln!(f, "    error discovering MGS:")?;
                        writeln!(f, "      {error}")?;
                    }
                    SledExpungeMgsDiscovery::Discovered { rack_id_unknown } => {
                        for mgs in rack_id_unknown {
                            writeln!(
                                f,
                                "    MGS {} rack ID unknown: {}",
                                mgs.mgs, mgs.error,
                            )?;
                        }
                    }
                }
                requests
            }
        };
        writeln!(f, "    unfinished requests: {}", requests.len())?;

        const SLED: &str = "sled:";
        const STATE_BEFORE: &str = "state before:";
        const STATE_AFTER: &str = "state after:";
        const ACTIVITY: &str = "activity:";
        const LAST_ERROR: &str = "last_error:";
        const REASON: &str = "reason:";
        const MOVED_CONCURRENTLY: &str = "moved concurrently to:";
        const ERROR: &str = "error:";
        const POWER_CHECK: &str = "power check:";
        const WIDTH: usize = const_max_len(&[
            SLED,
            STATE_BEFORE,
            STATE_AFTER,
            ACTIVITY,
            LAST_ERROR,
            REASON,
            MOVED_CONCURRENTLY,
            ERROR,
            POWER_CHECK,
        ]) + 1;

        for request in requests {
            writeln!(f, "    request {}", request.request_id)?;
            writeln!(
                f,
                "        {SLED:<WIDTH$}{} ({})",
                request.sled_id, request.baseboard_id,
            )?;
            writeln!(
                f,
                "        {STATE_BEFORE:<WIDTH$}{}",
                request.state_before
            )?;
            match request.activity.state_after(request.state_before) {
                SledExpungeStateAfter::Known(state) => {
                    if state != request.state_before {
                        writeln!(f, "        {STATE_AFTER:<WIDTH$}{state}")?;
                    }
                }
                SledExpungeStateAfter::MovedConcurrently(state) => {
                    writeln!(f, "        {MOVED_CONCURRENTLY:<WIDTH$}{state}")?;
                }
                SledExpungeStateAfter::Unknown => {
                    writeln!(f, "        {STATE_AFTER:<WIDTH$}unknown")?;
                }
            }
            match &request.power_check {
                None => {}
                Some(SledExpungePowerCheck::PoweredDown {
                    slot,
                    provenance,
                    success,
                }) => {
                    let cubby =
                        CubbyProvenanceDisplay { slot: *slot, provenance };
                    let MgsPowerOffSuccess { mgs, kind, prior_failures } =
                        success;
                    match kind {
                        MgsPowerOffSuccessKind::PoweredOff => writeln!(
                            f,
                            "        {POWER_CHECK:<WIDTH$}powered off in \
                             {cubby} via {mgs}"
                        )?,
                        MgsPowerOffSuccessKind::AlreadyOff => writeln!(
                            f,
                            "        {POWER_CHECK:<WIDTH$}already in A2 in \
                             {cubby} per {mgs}"
                        )?,
                    }
                    write_scan_read_failures(f, provenance)?;
                    for attempt in prior_failures {
                        writeln!(
                            f,
                            "            earlier via {}: {}",
                            attempt.mgs, attempt.failure
                        )?;
                    }
                }
                Some(SledExpungePowerCheck::Absent {
                    check_reason,
                    absence,
                }) => {
                    write!(
                        f,
                        "        {POWER_CHECK:<WIDTH$}{}: not found via {}: ",
                        RackCheckReasonDisplay { check_reason },
                        absence.mgs,
                    )?;
                    if absence.other_baseboards.is_empty() {
                        writeln!(f, "ignition shows no sled powered on")?;
                    } else {
                        writeln!(
                            f,
                            "ignition shows only other sleds powered on ({})",
                            absence.other_baseboards.len(),
                        )?;
                        for baseboard in &absence.other_baseboards {
                            writeln!(
                                f,
                                "            cubby {}: {}",
                                baseboard.slot, baseboard.baseboard_id,
                            )?;
                            for failure in &baseboard.prior_failures {
                                writeln!(
                                    f,
                                    "                earlier read via {}: {}",
                                    failure.mgs, failure.reason,
                                )?;
                            }
                        }
                    }
                    for failure in &absence.prior_failures {
                        writeln!(
                            f,
                            "            earlier ignition via {}: {}",
                            failure.mgs, failure.error,
                        )?;
                    }
                    write_check_reason_attempts(f, check_reason)?;
                }
                Some(SledExpungePowerCheck::Waiting { wait }) => match wait {
                    SledExpungePowerOffWait::NoMgs => writeln!(
                        f,
                        "        {POWER_CHECK:<WIDTH$}no MGS for the rack"
                    )?,
                    SledExpungePowerOffWait::NotPoweredOff {
                        slot,
                        provenance,
                        failed_attempts,
                    } => {
                        writeln!(
                            f,
                            "        {POWER_CHECK:<WIDTH$}not powered off in \
                             {}",
                            CubbyProvenanceDisplay { slot: *slot, provenance },
                        )?;
                        write_scan_read_failures(f, provenance)?;
                        for attempt in failed_attempts {
                            writeln!(
                                f,
                                "            via {}: {}",
                                attempt.mgs, attempt.failure
                            )?;
                        }
                    }
                    SledExpungePowerOffWait::IgnitionUnavailable {
                        check_reason,
                        failed_attempts,
                    } => {
                        writeln!(
                            f,
                            "        {POWER_CHECK:<WIDTH$}{}: no MGS returned \
                             its ignition list",
                            RackCheckReasonDisplay { check_reason },
                        )?;
                        write_check_reason_attempts(f, check_reason)?;
                        for attempt in failed_attempts {
                            writeln!(
                                f,
                                "            ignition via {}: {}",
                                attempt.mgs, attempt.error,
                            )?;
                        }
                    }
                    SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason,
                        cubbies,
                    } => {
                        writeln!(
                            f,
                            "        {POWER_CHECK:<WIDTH$}{}: sled cubbies \
                             not identified",
                            RackCheckReasonDisplay { check_reason },
                        )?;
                        write_check_reason_attempts(f, check_reason)?;
                        for cubby in cubbies.iter() {
                            match &cubby.reason {
                                RackScanCubbyUnidentifiedReason::ReadFailed {
                                    failed_attempts,
                                } => {
                                    for failure in failed_attempts {
                                        writeln!(
                                            f,
                                            "            cubby {}: read via \
                                             {}: {}",
                                            cubby.slot,
                                            failure.mgs,
                                            failure.reason,
                                        )?;
                                    }
                                }
                                RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                                    system_type: _,
                                } => writeln!(
                                    f,
                                    "            cubby {}: {}",
                                    cubby.slot, cubby.reason,
                                )?,
                            }
                        }
                    }
                },
            }
            match &request.activity {
                SledExpungeRequestActivity::RemovalPreparing => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}waiting for the removal to \
                         finish preparing"
                    )?;
                }
                SledExpungeRequestActivity::RemovalStuck { last_error } => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}removal stuck preparing"
                    )?;
                    writeln!(f, "        {LAST_ERROR:<WIDTH$}{last_error}")?;
                }
                SledExpungeRequestActivity::PowerOffWaiting => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}waiting to power off \
                         the sled"
                    )?;
                }
                SledExpungeRequestActivity::PowerOffTimedOut { operation } => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}timed out while {}; \
                         retried next activation",
                        operation.description(),
                    )?;
                }
                SledExpungeRequestActivity::Completed => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}expunged the sled; done"
                    )?;
                }
                SledExpungeRequestActivity::Aborted { reason } => {
                    writeln!(f, "        {ACTIVITY:<WIDTH$}aborted")?;
                    writeln!(f, "        {REASON:<WIDTH$}{reason}")?;
                }
                SledExpungeRequestActivity::InvariantViolation { reason } => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}recorded an invariant \
                         violation"
                    )?;
                    writeln!(f, "        {REASON:<WIDTH$}{reason}")?;
                }
                SledExpungeRequestActivity::Stale { current_state: _ } => {
                    writeln!(
                        f,
                        "        {ACTIVITY:<WIDTH$}changed concurrently, left \
                         for the next activation"
                    )?;
                }
                SledExpungeRequestActivity::OperationFailed { error } => {
                    writeln!(f, "        {ACTIVITY:<WIDTH$}operation failed")?;
                    writeln!(f, "        {ERROR:<WIDTH$}{error}")?;
                }
            }
        }
        Ok(())
    }
}

struct CubbyProvenanceDisplay<'a> {
    slot: u16,
    provenance: &'a SledExpungeCubbyProvenance,
}

impl fmt::Display for CubbyProvenanceDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { slot, provenance } = self;
        match provenance {
            SledExpungeCubbyProvenance::Recorded { source } => write!(
                f,
                "recorded {}",
                SledCubbyDisplay { slot: *slot, source: *source },
            ),
            SledExpungeCubbyProvenance::FoundAfterAbsent {
                scan_read_failures: _,
            } => {
                write!(
                    f,
                    "cubby {slot} (found after being absent when the request \
                     was created)"
                )
            }
            SledExpungeCubbyProvenance::Relocated {
                recorded_slot,
                scan_read_failures: _,
            } => write!(
                f,
                "cubby {slot} (relocated from previously-recorded cubby \
                 {recorded_slot})"
            ),
        }
    }
}

fn write_scan_read_failures(
    f: &mut fmt::Formatter<'_>,
    provenance: &SledExpungeCubbyProvenance,
) -> fmt::Result {
    match provenance {
        SledExpungeCubbyProvenance::Recorded { source: _ } => Ok(()),
        SledExpungeCubbyProvenance::FoundAfterAbsent { scan_read_failures }
        | SledExpungeCubbyProvenance::Relocated {
            recorded_slot: _,
            scan_read_failures,
        } => {
            for failure in scan_read_failures {
                writeln!(
                    f,
                    "            scan read via {}: {}",
                    failure.mgs, failure.reason
                )?;
            }
            Ok(())
        }
    }
}

struct RackCheckReasonDisplay<'a> {
    check_reason: &'a SledExpungeRackCheckReason,
}

impl fmt::Display for RackCheckReasonDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.check_reason {
            SledExpungeRackCheckReason::AbsentAtCreation => {
                write!(f, "absent when the expunge request was created")
            }
            SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                slot,
                source,
                failed_attempts: _,
            } => write!(
                f,
                "not seen in previously-recorded {}",
                SledCubbyDisplay { slot: *slot, source: *source },
            ),
        }
    }
}

fn write_check_reason_attempts(
    f: &mut fmt::Formatter<'_>,
    check_reason: &SledExpungeRackCheckReason,
) -> fmt::Result {
    match check_reason {
        SledExpungeRackCheckReason::AbsentAtCreation => Ok(()),
        SledExpungeRackCheckReason::NotSeenInRecordedCubby {
            slot,
            source: _,
            failed_attempts,
        } => {
            for attempt in failed_attempts {
                writeln!(
                    f,
                    "            at recorded cubby {slot} via {}: {}",
                    attempt.mgs, attempt.failure,
                )?;
            }
            Ok(())
        }
    }
}

fn print_task_service_firewall_rule_propagation(details: &serde_json::Value) {
    match serde_json::from_value::<ServiceFirewallRuleStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            if let Some(e) = status.lookup_error {
                eprintln!("    error looking up or resolving rules: {}", e);
            }
            if let Some(failures) = status.sled_push_errors {
                let maybe_s = if failures.len() == 1 { "" } else { "s" };
                eprintln!(
                    "    failed to push rules to {} sled{}:",
                    failures.len(),
                    maybe_s,
                );
                for (sled_id, error) in failures {
                    eprintln!("        sled {}: {}", sled_id, error);
                }
            }
        }
    };
}

fn print_task_support_bundle_collector(details: &serde_json::Value) {
    #[derive(Deserialize)]
    struct SupportBundleCollectionStatus {
        cleanup_report: Option<SupportBundleCleanupReport>,
        cleanup_err: Option<String>,
        collection_report: Option<SupportBundleActivationReport>,
        collection_err: Option<String>,
    }

    match serde_json::from_value::<SupportBundleCollectionStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(SupportBundleCollectionStatus {
            cleanup_report,
            cleanup_err,
            collection_report,
            collection_err,
        }) => {
            if let Some(cleanup_err) = cleanup_err {
                println!("    failed to perform cleanup: {cleanup_err}");
            }
            if let Some(SupportBundleCleanupReport {
                sled_bundles_deleted_ok,
                sled_bundles_deleted_not_found,
                sled_bundles_delete_failed,
                db_destroying_bundles_removed,
                db_failing_bundles_updated,
            }) = cleanup_report
            {
                println!("    Support Bundle Cleanup Report:");
                println!(
                    "      Bundles deleted from sleds: {sled_bundles_deleted_ok}"
                );
                println!(
                    "      Bundles not found on sleds: {sled_bundles_deleted_not_found}"
                );
                println!(
                    "      Bundles delete failed on sleds: {sled_bundles_delete_failed}"
                );
                println!(
                    "      Bundles deleted from database: {db_destroying_bundles_removed}"
                );
                println!(
                    "      Bundles marked failed in database: {db_failing_bundles_updated}"
                );
            }

            if let Some(collection_err) = collection_err {
                println!("    failed to perform collection: {collection_err}");
            }

            if let Some(SupportBundleActivationReport {
                collection,
                activated_in_db_ok,
            }) = collection_report
            {
                println!("    Support Bundle Collection Report:");
                println!("      Bundle ID: {}", collection.bundle);

                #[derive(Tabled)]
                #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
                struct StepRow {
                    step_name: String,
                    start_time: DateTime<Utc>,
                    duration: String,
                    status: SupportBundleCollectionStepStatus,
                }

                let mut steps = collection.steps;
                steps.sort_unstable_by_key(|s| s.start);
                let rows: Vec<StepRow> = steps
                    .iter()
                    .map(|step| {
                        let duration = (step.end - step.start)
                            .to_std()
                            .unwrap_or(Duration::from_millis(0));
                        StepRow {
                            step_name: step.name.clone(),
                            start_time: step.start,
                            duration: format!("{:.3}s", duration.as_secs_f64()),
                            status: step.status.clone(),
                        }
                    })
                    .collect();

                if !rows.is_empty() {
                    println!("\n{}", tabled::Table::new(rows));
                }
                for step in &steps {
                    if let Some(details) = &step.details {
                        println!("      {} details:", step.name);
                        let pretty = serde_json::to_string_pretty(details)
                            .unwrap_or_else(|_| details.to_string());
                        println!("{}", textwrap::indent(&pretty, "        "));
                    }
                }
                if let Some(exceeded) = &collection.size_limit_exceeded {
                    println!(
                        "      Bundle reached its size limit, and collection \
                         stopped early:"
                    );
                    println!(
                        "        limit:            {}",
                        exceeded.limit_bytes
                    );
                    println!(
                        "        collected:        {} bytes",
                        exceeded.used_bytes
                    );
                    println!(
                        "        reached at:       {}",
                        exceeded.exceeded_at
                    );
                    for (title, items) in [
                        (
                            "files left out (would exceed the limit)",
                            exceeded.refused_paths.iter().collect::<Vec<_>>(),
                        ),
                        (
                            "steps stopped before finishing",
                            exceeded.incomplete_steps.iter().collect(),
                        ),
                        (
                            "steps never started",
                            exceeded.skipped_steps.iter().collect(),
                        ),
                    ] {
                        println!("        {title}: {}", items.len());
                        for item in items {
                            println!("          {item}");
                        }
                    }
                }
                println!(
                    "      Bundle was activated in the database: {activated_in_db_ok}"
                );
            }
        }
    }
}

fn print_task_tuf_artifact_replication(details: &serde_json::Value) {
    fn print_counters(counters: TufArtifactReplicationCounters) {
        const ROWS: &[&str] = &[
            "put config ok:",
            "put config err:",
            "list ok:",
            "list err:",
            "put ok:",
            "put err:",
            "copy ok:",
            "copy err:",
        ];
        const WIDTH: usize = const_max_len(ROWS);

        for (label, value) in ROWS.iter().zip([
            counters.put_config_ok,
            counters.put_config_err,
            counters.list_ok,
            counters.list_err,
            counters.put_ok,
            counters.put_err,
            counters.copy_ok,
            counters.copy_err,
        ]) {
            println!("      {label:<WIDTH$} {value:>3}");
        }
    }

    match serde_json::from_value::<TufArtifactReplicationStatus>(
        details.clone(),
    ) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(status) => {
            println!("    request ringbuf:");
            if status.request_debug_ringbuf.is_empty() {
                println!("      [no entries]");
            }
            for TufArtifactReplicationRequest {
                time,
                target_sled,
                operation,
                error,
            } in status.request_debug_ringbuf.iter()
            {
                println!("      - target sled: {target_sled}");
                println!("        operation: {operation:?}");
                println!(
                    "        at: {}",
                    time.to_rfc3339_opts(SecondsFormat::Secs, true)
                );
                if let Some(error) = error {
                    println!("        error: {error}")
                }
            }
            println!("    last run:");
            print_counters(status.last_run_counters);
            println!("    lifetime:");
            print_counters(status.lifetime_counters);
            println!("    local repos: {}", status.local_repos);
        }
    }
}

fn print_task_tuf_repo_pruner(details: &serde_json::Value) {
    match serde_json::from_value::<TufRepoPrunerStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {}: {:?}",
            InlineErrorChain::new(&error),
            details
        ),
        Ok(status) => {
            print!("{}", status);
        }
    }
}

fn print_task_alert_dispatcher(details: &serde_json::Value) {
    use nexus_types::internal_api::background::AlertDispatched;
    use nexus_types::internal_api::background::AlertDispatcherStatus;
    use nexus_types::internal_api::background::AlertGlobStatus;

    let AlertDispatcherStatus {
        globs_reprocessed,
        glob_version,
        errors,
        dispatched,
        no_receivers,
    } = match serde_json::from_value::<AlertDispatcherStatus>(details.clone()) {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details
            );
            return;
        }
        Ok(status) => status,
    };

    if !errors.is_empty() {
        println!(
            "    task did not complete successfully! ({} errors)",
            errors.len()
        );
        for line in &errors {
            println!("    > {line}");
        }
    }

    const DISPATCHED: &str = "alerts dispatched:";
    const NO_RECEIVERS: &str = "alerts with no receivers subscribed:";
    const OUTDATED_GLOBS: &str = "outdated glob subscriptions:";
    const GLOBS_REPROCESSED: &str = "glob subscriptions reprocessed:";
    const ALREADY_REPROCESSED: &str =
        "globs already reprocessed by another Nexus:";
    const GLOB_ERRORS: &str = "globs that failed to be reprocessed:";
    const WIDTH: usize = const_max_len(&[
        DISPATCHED,
        NO_RECEIVERS,
        OUTDATED_GLOBS,
        GLOBS_REPROCESSED,
        ALREADY_REPROCESSED,
        GLOB_ERRORS,
    ]) + 1;
    const NUM_WIDTH: usize = 3;

    println!("    {DISPATCHED:<WIDTH$}{:>NUM_WIDTH$}", dispatched.len());
    if !dispatched.is_empty() {
        #[derive(Tabled)]
        #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
        struct DispatchedRow {
            // Don't include the typed UUID's kind in the table, which the
            // TypedUuid fmt::Display impl will do...
            event: Uuid,
            subscribed: usize,
            dispatched: usize,
        }
        let table_rows = dispatched.iter().map(
            |&AlertDispatched { alert_id, subscribed, dispatched }| {
                DispatchedRow {
                    event: alert_id.into_untyped_uuid(),
                    subscribed,
                    dispatched,
                }
            },
        );
        let table = tabled::Table::new(table_rows)
            .with(tabled::settings::Style::empty())
            .with(tabled::settings::Padding::new(0, 1, 0, 0))
            .to_string();
        println!("{}", textwrap::indent(&table.to_string(), "      "));
    }

    println!("    {NO_RECEIVERS:<WIDTH$}{:>NUM_WIDTH$}", no_receivers.len());
    for event in no_receivers {
        println!("      {event:?}");
    }

    let total_globs: usize =
        globs_reprocessed.values().map(|globs| globs.len()).sum();
    if total_globs > 0 {
        let mut reprocessed = 0;
        let mut already_reprocessed = 0;
        let mut glob_errors = 0;
        println!("    {OUTDATED_GLOBS:<WIDTH$}{total_globs:>NUM_WIDTH$}");
        println!("    current schema version: {glob_version}");
        for (rx_id, globs) in globs_reprocessed {
            if globs.is_empty() {
                continue;
            }
            println!("      receiver {rx_id:?}:");
            for (glob, status) in globs {
                match status {
                    Ok(AlertGlobStatus::AlreadyReprocessed) => {
                        println!("      > {glob:?}: already reprocessed");
                        already_reprocessed += 1;
                    }
                    Ok(AlertGlobStatus::Reprocessed {
                        created,
                        deleted,
                        prev_version,
                    }) => {
                        println!(
                            "      > {glob:?}: previously at \
                             {prev_version:?}\n        \
                             exact subscriptions: {created:>NUM_WIDTH$} \
                             created, {deleted:>NUM_WIDTH$} deleted",
                        );
                        reprocessed += 1;
                    }
                    Err(e) => {
                        println!("      > {glob:?}: FAILED: {e}");
                        glob_errors += 1;
                    }
                }
            }
        }
        println!("    {GLOBS_REPROCESSED:<WIDTH$}{reprocessed:>NUM_WIDTH$}");
        println!(
            "    {ALREADY_REPROCESSED:<WIDTH$}{:>NUM_WIDTH$}",
            already_reprocessed
        );
        println!(
            "{} {GLOB_ERRORS:<WIDTH$}{glob_errors:>NUM_WIDTH$}",
            warn_if_nonzero(glob_errors),
        );
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
struct WebhookDeliveryTotals {
    ok: usize,
    already_delivered: usize,
    in_progress: usize,
    failed: usize,
    errors: usize,
}

impl WebhookDeliveryTotals {
    fn from_status<'a>(
        by_rx: impl IntoIterator<Item = &'a WebhookRxDeliveryStatus>,
    ) -> Self {
        let mut totals = Self::default();
        for status in by_rx {
            let WebhookRxDeliveryStatus {
                ready: _,
                delivered_ok,
                already_delivered,
                in_progress,
                failed_deliveries,
                delivery_errors: _,
                error: _,
            } = status;
            totals.ok += delivered_ok;
            totals.already_delivered += already_delivered;
            totals.in_progress += in_progress;
            totals.failed += failed_deliveries.len();
            totals.errors += rx_internal_errors(status);
        }
        totals
    }
}

fn rx_internal_errors(status: &WebhookRxDeliveryStatus) -> usize {
    status.delivery_errors.len() + if status.error.is_some() { 1 } else { 0 }
}

fn print_task_webhook_deliverator(details: &serde_json::Value) {
    use nexus_types::external_api::alert::WebhookDeliveryAttemptResult;
    use nexus_types::internal_api::background::WebhookDeliveratorStatus;
    use nexus_types::internal_api::background::WebhookDeliveryFailure;

    let WebhookDeliveratorStatus { by_rx, error } = match serde_json::from_value::<
        WebhookDeliveratorStatus,
    >(details.clone())
    {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details
            );
            return;
        }
        Ok(status) => status,
    };

    if let Some(error) = error {
        println!("    task did not complete successfully:\n    {error}");
    }
    const RECEIVERS: &str = "receivers:";
    const TOTAL_OK: &str = "successful deliveries:";
    const TOTAL_FAILED: &str = "failed deliveries:";
    const TOTAL_ALREADY_DELIVERED: &str = "already delivered by another Nexus:";
    const TOTAL_IN_PROGRESS: &str = "in progress by another Nexus:";
    const TOTAL_ERRORS: &str = "internal delivery errors:";
    const WIDTH: usize = const_max_len(&[
        RECEIVERS,
        TOTAL_OK,
        TOTAL_FAILED,
        TOTAL_ALREADY_DELIVERED,
        TOTAL_IN_PROGRESS,
        TOTAL_ERRORS,
    ]) + 1;
    const NUM_WIDTH: usize = 3;

    let WebhookDeliveryTotals {
        ok: total_ok,
        already_delivered: total_already_delivered,
        in_progress: total_in_progress,
        failed: total_failed,
        errors: total_errors,
    } = WebhookDeliveryTotals::from_status(by_rx.values());
    println!("    {RECEIVERS:<WIDTH$}{:>NUM_WIDTH$}", by_rx.len());
    for (rx_id, status) in by_rx {
        let n_internal_errors = rx_internal_errors(&status);
        let n_failed = status.failed_deliveries.len();
        let WebhookRxDeliveryStatus {
            ready,
            delivered_ok,
            already_delivered,
            in_progress,
            failed_deliveries,
            delivery_errors,
            error,
        } = status;
        println!("    > {rx_id:?}:    {ready}");

        const SUCCESSFUL: &str = "successfully delivered:";
        const FAILED: &str = "failed:";
        const IN_PROGRESS: &str = "in progress elsewhere:";
        const ALREADY_DELIVERED: &str = "already delivered:";
        const ERRORS: &str = "internal errors:";
        const WIDTH: usize = const_max_len(&[
            SUCCESSFUL,
            FAILED,
            IN_PROGRESS,
            ALREADY_DELIVERED,
            ERRORS,
        ]) + 1;
        const NUM_WIDTH: usize = 3;

        println!("      {SUCCESSFUL:<WIDTH$}{delivered_ok:>NUM_WIDTH$}");
        println!(
            "      {ALREADY_DELIVERED:<WIDTH$}{:>NUM_WIDTH$}",
            already_delivered,
        );
        println!("      {IN_PROGRESS:<WIDTH$}{in_progress:>NUM_WIDTH$}");
        println!("      {FAILED:<WIDTH$}{n_failed:>NUM_WIDTH$}");
        if n_failed > 0 {
            #[derive(Tabled)]
            #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
            struct FailureRow {
                event: Uuid,
                delivery: Uuid,
                #[tabled(rename = "#")]
                attempt: usize,
                result: WebhookDeliveryAttemptResult,
                #[tabled(display_with = "display_option_blank")]
                status: Option<u16>,
                #[tabled(display_with = "display_option_blank")]
                duration: Option<chrono::TimeDelta>,
            }
            let table_rows = failed_deliveries.into_iter().map(
                |WebhookDeliveryFailure {
                     delivery_id,
                     alert_id,
                     attempt,
                     result,
                     response_status,
                     response_duration,
                 }| FailureRow {
                    // Turn these into untyped `Uuid`s so that the Display impl
                    // doesn't include the UUID kind in the table.
                    delivery: delivery_id.into_untyped_uuid(),
                    event: alert_id.into_untyped_uuid(),
                    attempt,
                    result,
                    status: response_status,
                    duration: response_duration,
                },
            );
            let table = tabled::Table::new(table_rows)
                .with(tabled::settings::Style::empty())
                .with(tabled::settings::Padding::new(0, 1, 0, 0))
                .to_string();
            println!("{}", textwrap::indent(&table.to_string(), "      "));
        }
        if n_internal_errors > 0 {
            println!(
                "{ERRICON}   {ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
                n_internal_errors,
            );
            if let Some(error) = error {
                println!("      > {error}")
            }
            for (id, error) in delivery_errors {
                println!("      > {id:?}: {error}")
            }
        }
    }
    println!("    {TOTAL_OK:<WIDTH$}{total_ok:>NUM_WIDTH$}");
    println!("    {TOTAL_FAILED:<WIDTH$}{total_failed:>NUM_WIDTH$}");
    println!(
        "{} {TOTAL_ERRORS:<WIDTH$}{total_errors:>NUM_WIDTH$}",
        warn_if_nonzero(total_errors),
    );
    println!(
        "    {TOTAL_ALREADY_DELIVERED:<WIDTH$}{:>NUM_WIDTH$}",
        total_already_delivered
    );
    println!(
        "    {TOTAL_IN_PROGRESS:<WIDTH$}{:>NUM_WIDTH$}",
        total_in_progress
    );
}

fn print_task_sp_ereport_ingester(details: &serde_json::Value) {
    use ereporter_status_fields::*;
    use nexus_types::internal_api::background::SpEreportIngesterStatus;
    use nexus_types::internal_api::background::SpEreporterStatus;

    let SpEreportIngesterStatus {
        sps,
        errors,
        disabled,
        sps_found,
        sps_not_present,
    } = match serde_json::from_value(details.clone()) {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details
            );
            return;
        }
        Ok(status) => status,
    };

    if !errors.is_empty() {
        println!("    errors listing reporters:");
        for error in errors {
            println!("      - {error}");
        }
    }

    if disabled {
        println!("    SP ereport ingestion explicitly disabled by config!");
    } else {
        println!("    {SPS_FOUND:<WIDTH$}{sps_found:>NUM_WIDTH$}");
        if sps_not_present > 0 {
            println!(
                "(i) {SPS_NOT_PRESENT:<WIDTH$}{sps_not_present:>NUM_WIDTH$}"
            );
        }
        print!(
            "{}",
            EreporterStatusTotalsDisplay::new(sps.iter().map(|sp| &sp.status))
        );
    }

    if !sps.is_empty() {
        if disabled {
            println!(
                "/!\\ WEIRD: SP ereport ingestion disabled by config, but \
                 some SP statuses were recorded!"
            )
        }

        println!("\n    service processors:");
        for SpEreporterStatus { sp_type, slot, status, ignition_type } in &sps {
            println!(
                "    - rack {}, {sp_type:<6} {slot:02}: {:>NUM_WIDTH$} \
                 ereports",
                status.rack_id, status.ereports_received
            );
            println!("      ignition type: {ignition_type:?}",);
            println!(
                "      {NEW_EREPORTS:<WIDTH$}{:>NUM_WIDTH$}",
                status.new_ereports
            );
            println!(
                "      {HTTP_REQUESTS:<WIDTH$}{:>NUM_WIDTH$}",
                status.requests
            );

            if !status.errors.is_empty() {
                println!(
                    "{ERRICON}   {ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
                    status.errors.len()
                );
                for error in &status.errors {
                    println!("        - {error}");
                }
            }
        }
    }
}

struct EreporterStatusTotalsDisplay {
    total_received: usize,
    total_new: usize,
    total_reqs: usize,
    total_errors: usize,
    total_racks: usize,
    total_reporters: usize,
    reporters_with_ereports: usize,
    reporters_without_ereports: usize,
    reporters_with_errors: usize,
    reporters_without_errors: usize,
}

impl EreporterStatusTotalsDisplay {
    fn new<'a>(
        statuses: impl IntoIterator<Item = &'a EreporterStatus>,
    ) -> Self {
        let mut racks = std::collections::HashSet::new();
        let mut total_received = 0;
        let mut total_new = 0;
        let mut total_reqs = 0;
        let mut total_errors = 0;
        let mut reporters_with_ereports = 0;
        let mut reporters_without_ereports = 0;
        let mut reporters_with_errors = 0;
        let mut reporters_without_errors = 0;

        for &EreporterStatus {
            rack_id,
            ereports_received,
            new_ereports,
            requests,
            ref errors,
        } in statuses
        {
            racks.insert(rack_id);
            total_received += ereports_received;
            total_new += new_ereports;
            total_reqs += requests;
            total_errors += errors.len();
            if ereports_received > 0 {
                reporters_with_ereports += 1;
            } else {
                reporters_without_ereports += 1;
            }
            if !errors.is_empty() {
                reporters_with_errors += 1;
            } else {
                reporters_without_errors += 1;
            }
        }
        let total_reporters =
            reporters_with_ereports + reporters_without_ereports;
        let total_racks = racks.len();
        Self {
            total_received,
            total_new,
            total_reqs,
            total_errors,
            total_racks,
            total_reporters,
            reporters_with_ereports,
            reporters_without_ereports,
            reporters_with_errors,
            reporters_without_errors,
        }
    }
}

impl fmt::Display for EreporterStatusTotalsDisplay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            total_received,
            total_new,
            total_reqs,
            total_errors,
            total_racks,
            total_reporters,
            reporters_with_ereports,
            reporters_without_ereports,
            reporters_with_errors,
            reporters_without_errors,
        } = self;
        use ereporter_status_fields::*;

        writeln!(f, "    {TOTAL_RACKS:<WIDTH$}{total_racks:>NUM_WIDTH$}")?;
        writeln!(
            f,
            "    {EREPORTS_RECEIVED:<WIDTH$}{total_received:>NUM_WIDTH$}"
        )?;
        writeln!(f, "    {NEW_EREPORTS:<WIDTH$}{total_new:>NUM_WIDTH$}")?;
        writeln!(f, "    {HTTP_REQUESTS:<WIDTH$}{total_reqs:>NUM_WIDTH$}")?;
        writeln!(f, "    {ERRORS:<WIDTH$}{total_errors:>NUM_WIDTH$}")?;
        writeln!(
            f,
            "    {TOTAL_REPORTERS:<WIDTH$}{total_reporters:>NUM_WIDTH$}",
        )?;
        writeln!(
            f,
            "    {REPORTERS_CONTACTED_SUCCESSFULLY:<WIDTH$}\
            {reporters_without_errors:>NUM_WIDTH$}",
        )?;
        writeln!(
            f,
            "    {REPORTERS_WITH_EREPORTS:<WIDTH$}\
             {reporters_with_ereports:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "    {REPORTERS_WITHOUT_EREPORTS:<WIDTH$}\
             {reporters_without_ereports:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "    {REPORTERS_WITH_ERRORS:<WIDTH$}\
             {reporters_with_errors:>NUM_WIDTH$}"
        )?;
        Ok(())
    }
}

mod ereporter_status_fields {
    pub const TOTAL_RACKS: &str = "total racks:";
    pub const EREPORTS_RECEIVED: &str = "total ereports received:";
    pub const NEW_EREPORTS: &str = "  new ereports ingested:";
    pub const HTTP_REQUESTS: &str = "total HTTP requests sent:";
    pub const ERRORS: &str = "  total collection errors:";
    pub const TOTAL_REPORTERS: &str = "total reporters:";
    pub const REPORTERS_CONTACTED_SUCCESSFULLY: &str =
        "  contacted successfully:";
    pub const REPORTERS_WITH_EREPORTS: &str = "    with ereports:";
    pub const REPORTERS_WITHOUT_EREPORTS: &str = "    without ereports:";
    pub const REPORTERS_WITH_ERRORS: &str = "  with collection errors:";
    pub const SPS_FOUND: &str = "SPs found via ignition:";
    pub const SPS_NOT_PRESENT: &str = "SPs not present:";
    pub const WIDTH: usize = super::const_max_len(&[
        TOTAL_RACKS,
        EREPORTS_RECEIVED,
        NEW_EREPORTS,
        HTTP_REQUESTS,
        ERRORS,
        TOTAL_REPORTERS,
        REPORTERS_CONTACTED_SUCCESSFULLY,
        REPORTERS_WITH_EREPORTS,
        REPORTERS_WITHOUT_EREPORTS,
        REPORTERS_WITH_ERRORS,
        SPS_FOUND,
        SPS_NOT_PRESENT,
    ]) + 1;
    pub const NUM_WIDTH: usize = 4;
}

fn print_task_fm_analysis(details: &serde_json::Value) {
    use nexus_types::fm::InventoryStale;
    use nexus_types::internal_api::background::fm_analysis::{
        AnalysisOutcome, AnalysisStatus, Outcome, PreparationFailure,
    };

    let FmAnalysisStatus {
        parent_sitrep_id,
        inv_collection_id,
        known_classes,
        outcome,
        warnings,
    } = match serde_json::from_value::<FmAnalysisStatus>(details.clone()) {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details
            );
            return;
        }
        Ok(status) => status,
    };
    pub const PARENT_SITREP_ID: &str = "parent sitrep ID:";
    pub const INV_ID: &str = "current inventory collection ID:";
    pub const KNOWN_CLASSES: &str = "ereport classes consumed:";
    pub const WIDTH: usize =
        const_max_len(&[PARENT_SITREP_ID, INV_ID, KNOWN_CLASSES]) + 1;
    println!("    {PARENT_SITREP_ID:<WIDTH$}{parent_sitrep_id:?}");
    println!("    {INV_ID:<WIDTH$}{inv_collection_id:?}");
    if known_classes.is_empty() {
        println!("    {KNOWN_CLASSES:<WIDTH$}(none)");
    } else {
        println!("    {KNOWN_CLASSES:<WIDTH$}({} total)", known_classes.len());
        for class in &known_classes {
            println!("      - {class}");
        }
    }
    println!("    FAULT MANAGEMENT ANALYSIS SUMMARY");
    println!("    =================================");
    let (prep_status, analysis_status) = match outcome {
        Outcome::Disabled(config_source) => {
            println!(
                "    fault management analysis explicitly disabled by config!"
            );
            println!("{}", config_source.display_multiline(6));
            return;
        }
        Outcome::WaitingForConfig => {
            println!(
                "    analysis was not performed, as the fault management\n    \
                     configuration has not yet been loaded.\n\
                 (i) note: this should only happen if Nexus has just started.",
            );
            return;
        }
        Outcome::WaitingForInventory => {
            println!(
                "    analysis was not performed, as the inventory has\n    \
                     not yet been loaded.\n\
                 (i) note: this should only happen if Nexus has just started.",
            );
            return;
        }
        Outcome::WaitingForNewerInventory(InventoryStale {
            parent_inv_id,
            next_inv_min_time_started,
            input_inv_time_started,
        }) => {
            const PARENT_INV: &str = "parent sitrep's inventory ID:";
            const MIN_STARTED: &str = "earliest start time for next inventory:";
            const LOADED_STARTED: &str = "loaded inventory started at:";
            const WIDTH: usize =
                const_max_len(&[PARENT_INV, MIN_STARTED, LOADED_STARTED]) + 1;
            println!(
                "    waiting for a newer inventory collection than the one \
                 in the parent sitrep"
            );
            let min_started = humantime::format_rfc3339_millis(
                next_inv_min_time_started.into(),
            );
            let loaded_started =
                humantime::format_rfc3339_millis(input_inv_time_started.into());
            println!("      {PARENT_INV:<WIDTH$}{parent_inv_id}");
            println!("      {MIN_STARTED:<WIDTH$}{min_started}");
            println!("      {LOADED_STARTED:<WIDTH$}{loaded_started}");
            return;
        }
        Outcome::PreparationError { prep_status, failure } => {
            match failure {
                PreparationFailure::StepsFailed(errors) => {
                    println!(
                        "{ERRICON} failed to load analysis inputs \
                         ({} steps failed):",
                        errors.len()
                    );
                    for (step, error) in errors {
                        println!("      > {step}: {error}");
                    }
                }
                PreparationFailure::InvalidInputs(error) => {
                    println!(
                        "{ERRICON} failed to assemble analysis inputs:\n    \
                         {error}"
                    );
                }
            }
            print!("{prep_status}");
            return;
        }
        Outcome::RanAnalysis { prep_status, analysis_status } => {
            (prep_status, analysis_status)
        }
    };

    let AnalysisStatus { start_time, end_time, outcome, capacity } =
        analysis_status;
    let sitrep_id = match outcome {
        AnalysisOutcome::Error(error) => {
            println!("{ERRICON} analysis failed: {error}");
            None
        }
        AnalysisOutcome::Unchanged => {
            println!(
                "    no changes from the current situation report ({:?})",
                parent_sitrep_id
            );
            None
        }
        AnalysisOutcome::LimitReached { limit } => {
            println!(
                "{ERRICON}   analysis succeeded, but the database sitrep \
                 limit ({limit} sitreps) has been reached!"
            );
            println!("    no new sitrep was written.");
            None
        }
        AnalysisOutcome::NotCommitted { sitrep_id } => {
            println!(
                "    analysis succeeded, but the sitrep was not committed"
            );
            println!(
                "    since the parent sitrep ({parent_sitrep_id:?}) was out \
                of date"
            );
            println!("    sitrep ID: {sitrep_id:?}");
            Some(sitrep_id)
        }
        AnalysisOutcome::CommitFailed { sitrep_id, error } => {
            println!(
                "{ERRICON} analysis succeeded, but committing the new sitrep \
                 failed!"
            );
            println!("    sitrep ID: {sitrep_id:?}");
            println!("    error:     {error}");
            Some(sitrep_id)
        }
        AnalysisOutcome::Committed { sitrep_id } => {
            println!("    analyzed the situation, and committed a new sitrep!");
            println!("    sitrep ID: {sitrep_id:?}");
            Some(sitrep_id)
        }
    };
    if let Some(sitrep_id) = sitrep_id {
        println!(
            "    note: you can view the sitrep and its reports with:\n      \
                   $ omdb db sitrep show {sitrep_id}\n      \
                   $ omdb db sitrep analysis-report {sitrep_id} "
        )
    }
    println!();

    if !warnings.is_empty() {
        println!("{ERRICON}   non-fatal errors occurred during analysis:");
        for error in warnings {
            println!("      > {error}")
        }
    }

    if let Some(capacity) = capacity {
        let usage_percent = capacity.usage_percent();
        println!("    sitrep storage capacity: {usage_percent}% used");
        println!("      limit: {:>6}", capacity.limit);
        println!("      count: {:>6}", capacity.count);
    }

    print!("{prep_status}");
    print_start_end_time(start_time, end_time, 4);
}

fn print_task_fm_config_loader(details: &serde_json::Value) {
    use nexus_types::internal_api::background::CurrentFmConfig;
    let current_config =
        match serde_json::from_value::<FmConfigLoadStatus>(details.clone()) {
            Err(error) => {
                eprintln!(
                    "warning: failed to interpret task details: {:?}: {:?}",
                    error, details
                );
                return;
            }
            Ok(FmConfigLoadStatus::Error(error)) => {
                println!("    task did not complete successfully: {error}");
                return;
            }
            Ok(FmConfigLoadStatus::LatestConfigInvalid { error, fallback }) => {
                println!(
                    "/!\\ the latest FM config override in the database is \
                 invalid: {error}"
                );
                fallback
            }
            Ok(FmConfigLoadStatus::Loaded(config)) => config,
        };

    let CurrentFmConfig { time_loaded, updated, config } = current_config;

    const TIME_LOADED: &str = "config last loaded at:";
    const UPDATED: &str = "  loaded by this activation:";
    const WIDTH: usize = const_max_len(&[TIME_LOADED, UPDATED]) + 1;
    println!(
        "    {TIME_LOADED:<WIDTH$}{}",
        humantime::format_rfc3339_millis(time_loaded.into()),
    );
    println!("    {UPDATED:<WIDTH$}{updated}");
    println!("    current config:");
    print!("{}", config.display_multiline(6));
}

fn print_task_fm_sitrep_loader(details: &serde_json::Value) {
    match serde_json::from_value::<SitrepLoadStatus>(details.clone()) {
        Err(error) => eprintln!(
            "warning: failed to interpret task details: {:?}: {:?}",
            error, details
        ),
        Ok(SitrepLoadStatus::Error(error)) => {
            println!("    task did not complete successfully: {error}");
        }
        Ok(SitrepLoadStatus::NoSitrep) => {
            println!("    no FM situation report available to load");
        }
        Ok(SitrepLoadStatus::Loaded { version, time_loaded }) => {
            println!(
                "    loaded latest FM situation report as of {}:",
                humantime::format_rfc3339_millis(time_loaded.into())
            );
            let fm::SitrepVersion { id, version, time_made_current } = version;
            println!("        sitrep {id:?} (v{version})");
            println!(
                "        made current at: {}",
                humantime::format_rfc3339_millis(time_made_current.into()),
            );
        }
    };
}

fn print_task_fm_sitrep_history_pruner(details: &serde_json::Value) {
    use nexus_types::internal_api::background::SitrepHistoryPrunerStatus;
    use nexus_types::internal_api::background::fm_sitrep_history_pruner::{
        Outcome, SitrepsPruned,
    };

    let (cfg, batch_size, SitrepsPruned { batches, total, versions }, outcome) =
        match serde_json::from_value::<SitrepHistoryPrunerStatus>(
            details.clone(),
        ) {
            Err(error) => {
                eprintln!(
                    "warning: failed to interpret task details: {:?}: {:?}",
                    error, details
                );
                return;
            }
            Ok(SitrepHistoryPrunerStatus::WaitingForConfig) => {
                println!(
                    "    nothing was pruned, as the fault management\n    \
                         configuration has not yet been loaded.\n\
                     (i) note: this should only happen if Nexus has just \
                     started.",
                );
                return;
            }
            Ok(SitrepHistoryPrunerStatus::Activated {
                cfg,
                batch_size,
                pruned,
                outcome,
            }) => (cfg, batch_size, pruned, outcome),
        };

    const STATUS: &str = "status:";
    const SITREP_COUNT: &str = "  current count:";
    const PRUNED_COUNT: &str = "  sitreps pruned:";
    const PRUNED_VERSIONS: &str = "  versions pruned:";
    const BATCHES: &str = "  batches:";
    const BATCH_SIZE: &str = "deletion batch size:";
    const P_WIDTH: usize = const_max_len(&[
        SITREP_COUNT,
        PRUNED_COUNT,
        PRUNED_VERSIONS,
        BATCHES,
        BATCH_SIZE,
    ]) + 1;
    const NUM_WIDTH: usize = 4;
    println!("    configuration:");
    print!("{}", cfg.display_multiline(6));
    println!("    {BATCH_SIZE:<P_WIDTH$}{batch_size:>NUM_WIDTH$}");
    match outcome {
        Outcome::Error(error) => {
            println!("{ERRICON} {STATUS} failed!");
            println!("      > {error}")
        }
        Outcome::NotPruned { count } => {
            println!("    {STATUS} within limit (nothing was deleted)");
            println!("    {SITREP_COUNT:<P_WIDTH$}{count:>NUM_WIDTH$}");
        }
        Outcome::Pruned { count } => {
            println!("    {STATUS} limit reached (old sitreps were deleted)");
            println!("    {SITREP_COUNT:<P_WIDTH$}{count:>NUM_WIDTH$}");
        }
    }

    // If anything was deleted, including partial progress made before a
    // query failed, display the details of what was pruned.
    if total > 0 {
        println!("    {PRUNED_COUNT:<P_WIDTH$}{total:>NUM_WIDTH$}");
        if let Some(versions) = versions {
            println!("    {PRUNED_VERSIONS:<P_WIDTH$}v{versions:?}");
        }
        println!("    {BATCHES:<P_WIDTH$}{batches:>NUM_WIDTH$}");
    }
}

fn print_task_fm_sitrep_gc(details: &serde_json::Value) {
    let SitrepGcStatus {
        disabled,
        orphaned_sitreps_deleted,
        sitrep_metadata_batches,
        batch_size,
        child_tables,
        errors,
    } = match serde_json::from_value::<SitrepGcStatus>(details.clone()) {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details
            );
            return;
        }
        Ok(status) => status,
    };

    if disabled {
        println!("    task explicitly disabled by config!");
        return;
    }

    const BASE_WIDTH: usize = 40;
    const NUM_WIDTH: usize = 4;

    // Ensure columns stay aligned even if a child table name is long.
    let width = child_tables
        .keys()
        // We're using two spaces here to match the
        // "orphaned {name} rows deleted" format string.
        // Removing "{name}" leaves a space on either side.
        .map(|name| "orphaned  rows deleted:".len() + name.len() + 1)
        .fold(BASE_WIDTH, |w, l| w.max(l));

    if !errors.is_empty() {
        println!("{ERRICON} {:<width$}{:>NUM_WIDTH$}", "errors:", errors.len());
        for error in errors {
            println!("    > {error}")
        }
    }

    println!("    {:<width$}{batch_size:>NUM_WIDTH$}", "batch size:");
    println!(
        "    {:<width$}{orphaned_sitreps_deleted:>NUM_WIDTH$}",
        "orphaned sitreps deleted:"
    );
    println!(
        "    {:<width$}{sitrep_metadata_batches:>NUM_WIDTH$}",
        "  batches:"
    );

    if child_tables.is_empty() {
        eprintln!("(!)   warning: no child tables reported (likely a bug)");
    }

    for (table_name, stats) in &child_tables {
        println!(
            "    {:<width$}{:>NUM_WIDTH$}",
            format!("orphaned {table_name} rows deleted:"),
            stats.rows_deleted,
        );
        println!("    {:<width$}{:>NUM_WIDTH$}", "  batches:", stats.batches);
    }
}

fn print_task_fm_rendezvous(details: &serde_json::Value) {
    fn print_op<T>(
        name: impl std::fmt::Display,
        op: &fm_rendezvous::OpStatus<T>,
        print_details: impl Fn(&T, &[String]),
    ) {
        println!("    {name}:");
        let op = match op {
            fm_rendezvous::OpStatus::Skipped => {
                println!("(i)   note: this operation was not executed");
                return;
            }
            fm_rendezvous::OpStatus::Executed(op) => op,
        };
        let fm_rendezvous::ExecutedOpStatus {
            start,
            end,
            result,
            details,
            errors,
        } = op;
        print_start_end_time(*start, *end, 6);
        match result {
            fm_rendezvous::OpResult::Completed => {}
            fm_rendezvous::OpResult::StaleSitrep => {
                println!(
                    "(i)   note: this task stopped mid-execution, as the \
                     sitrep it was executing is out of date."
                );
            }
        }

        print_details(details, errors)
    }

    let FmRendezvousStatus {
        sitrep_id,
        problems,
        alerts,
        support_bundles,
        ereport_marking: marking,
        alert_marker_gc,
        support_bundle_marker_gc,
        problem_marker_gc,
    } = match serde_json::from_value::<FmRendezvousStatus>(details.clone()) {
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:?}",
                error, details
            );
            return;
        }
        Ok(status) => status,
    };
    match sitrep_id {
        Some(id) => println!("    current sitrep: {id}"),
        None => println!(
            "(i) no FM situation report loaded, so rendezvous was not \
             performed",
        ),
    }
    print_op("ensuring requested problems", &problems, |status, errors| {
        print!("{}", ProblemRendezvousStatusDisplay { status, errors });
    });
    print_op(
        "creating requested alerts",
        &alerts,
        |fm_rendezvous::AlertCreationStatus {
             total_alerts_requested,
             current_sitrep_alerts_requested,
             alerts_created,
             alerts_already_existed,
             waiting_for_unpublished_problems,
             waiting_for_unknown_problems,
         },
         errors| {
            const REQUESTED: &str = "alerts requested:";
            const REQUESTED_THIS_SITREP: &str = "  requested in this sitrep:";
            const CREATED: &str = "  created in this activation:";
            const ALREADY_EXISTED: &str = "  already created:";
            const WAITING_UNPUBLISHED: &str =
                "  waiting for unpublished problems:";
            const WAITING_UNKNOWN: &str = "  waiting for unknown problems:";
            const ERRORS: &str = "  errors:";
            const WIDTH: usize = const_max_len(&[
                REQUESTED,
                REQUESTED_THIS_SITREP,
                CREATED,
                ALREADY_EXISTED,
                WAITING_UNPUBLISHED,
                WAITING_UNKNOWN,
                ERRORS,
            ]) + 1;
            pub const NUM_WIDTH: usize = 4;
            println!(
                "      {REQUESTED:<WIDTH$}{total_alerts_requested:>NUM_WIDTH$}"
            );
            println!(
                "      {REQUESTED_THIS_SITREP:<WIDTH$}{:>NUM_WIDTH$}",
                current_sitrep_alerts_requested
            );
            println!("      {CREATED:<WIDTH$}{alerts_created:>NUM_WIDTH$}");
            println!(
                "      {ALREADY_EXISTED:<WIDTH$}{alerts_already_existed:>NUM_WIDTH$}"
            );
            println!(
                "{}   {WAITING_UNPUBLISHED:<WIDTH$}{:>NUM_WIDTH$}",
                warn_if_nonzero(*waiting_for_unpublished_problems),
                waiting_for_unpublished_problems
            );
            println!(
                "{}   {WAITING_UNKNOWN:<WIDTH$}{:>NUM_WIDTH$}",
                warn_if_nonzero(*waiting_for_unknown_problems),
                waiting_for_unknown_problems
            );
            println!(
                "{}   {ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
                warn_if_nonzero(errors.len()),
                errors.len()
            );
            for error in errors {
                println!("        > {error}");
            }
        },
    );
    print_op(
        "creating requested support bundles",
        &support_bundles,
        |fm_rendezvous::SupportBundleCreationStatus {
             total_bundles_requested,
             current_sitrep_bundles_requested,
             bundles_created,
             bundles_already_existed,
         },
         errors| {
            const REQUESTED: &str = "support bundles requested:";
            const REQUESTED_THIS_SITREP: &str = "  requested in this sitrep:";
            const CREATED: &str = "  created in this activation:";
            const ALREADY_EXISTED: &str = "  already created:";
            const ERRORS: &str = "  errors:";
            const WIDTH: usize = const_max_len(&[
                REQUESTED,
                REQUESTED_THIS_SITREP,
                CREATED,
                ALREADY_EXISTED,
                ERRORS,
            ]) + 1;
            pub const NUM_WIDTH: usize = 4;
            println!(
                "      {REQUESTED:<WIDTH$}{total_bundles_requested:>NUM_WIDTH$}"
            );
            println!(
                "      {REQUESTED_THIS_SITREP:<WIDTH$}{:>NUM_WIDTH$}",
                current_sitrep_bundles_requested
            );
            println!("      {CREATED:<WIDTH$}{bundles_created:>NUM_WIDTH$}");
            println!(
                "      {ALREADY_EXISTED:<WIDTH$}{bundles_already_existed:>NUM_WIDTH$}"
            );
            println!(
                "{}   {ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
                warn_if_nonzero(errors.len()),
                errors.len()
            );
            for error in errors {
                println!("        > {error}");
            }
        },
    );
    print_op(
        "marking ereports as seen",
        &marking,
        |fm_rendezvous::EreportMarkingStatus {
             batch_size,
             batches,
             total_ereports_in_sitrep,
             ereports_not_marked_in_sitrep,
             ereports_marked_seen,
         },
         errors| {
            const IN_SITREP: &str = "total ereports in sitrep:";
            const NOT_ALREADY_MARKED: &str =
                "not marked when the sitrep was loaded:";
            const MARKED_SEEN: &str = "  marked seen by this activation:";
            const ALREADY_MARKED: &str = "  already marked seen:";
            const BATCH_SIZE: &str = "batch size:";
            const BATCHES: &str = "batches:";
            const ERRORS: &str = "errors:";
            const WIDTH: usize = const_max_len(&[
                IN_SITREP,
                NOT_ALREADY_MARKED,
                MARKED_SEEN,
                ALREADY_MARKED,
                ERRORS,
                BATCH_SIZE,
                BATCHES,
            ]) + 1;
            pub const NUM_WIDTH: usize = 4;
            println!(
                "      {IN_SITREP:<WIDTH$}{total_ereports_in_sitrep:>NUM_WIDTH$}"
            );
            println!(
                "      {NOT_ALREADY_MARKED:<WIDTH$}{ereports_not_marked_in_sitrep:>NUM_WIDTH$}"
            );
            println!(
                "      {MARKED_SEEN:<WIDTH$}{ereports_marked_seen:>NUM_WIDTH$}"
            );
            // This subtraction really shouldn't underflow, since
            // `ereports_marked_seen`, which is the sum of records
            // updated by the queries marking ereports as seen, will
            // always be less than or equal to
            // `ereports_not_marked_in_sitrep` which is the number of
            // ereport IDs passed as *inputs* to those queries. But,
            // since OMDB needs to basically work even in the face of
            // Nexus bugs, we'll saturate here instead of panicking,
            // just in case.
            let already_marked = ereports_not_marked_in_sitrep
                .saturating_sub(*ereports_marked_seen);
            println!(
                "      {ALREADY_MARKED:<WIDTH$}{already_marked:>NUM_WIDTH$}"
            );
            println!("      {BATCH_SIZE:<WIDTH$}{batch_size:>NUM_WIDTH$}");
            println!("      {BATCHES:<WIDTH$}{batches:>NUM_WIDTH$}");
            println!(
                "{}   {ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
                warn_if_nonzero(errors.len()),
                errors.len()
            );
            for error in errors {
                println!("        > {error}");
            }
        },
    );
    print_op(
        "garbage collecting alert creation markers",
        &alert_marker_gc,
        print_marker_gc_details,
    );
    print_op(
        "garbage collecting support bundle creation markers",
        &support_bundle_marker_gc,
        print_marker_gc_details,
    );
    print_op(
        "garbage collecting active problem creation markers",
        &problem_marker_gc,
        print_marker_gc_details,
    );
}

/// Displays the status of problem rendezvous recorded by a FM rendezvous
/// activation.
struct ProblemRendezvousStatusDisplay<'a> {
    status: &'a fm_rendezvous::ProblemRendezvousStatus,
    errors: &'a [String],
}

impl fmt::Display for ProblemRendezvousStatusDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { status, errors } = self;
        let fm_rendezvous::ProblemRendezvousStatus {
            total_problems_requested,
            current_sitrep_problems_requested,
            problems,
        } = status;
        let mut problems_created = 0;
        let mut problems_already_created = 0;
        let mut problems_deleted = 0;
        let mut problems_published = 0;
        let mut revisions_made_current = 0;
        let mut revisions_created = 0;
        let mut alert_links_created = 0;
        let mut support_bundle_links_created = 0;
        let mut problems_failed = 0;
        for problem in problems {
            problems_failed += usize::from(problem.ensure_error.is_some());
            match problem.record {
                fm_rendezvous::ProblemRecord::Created { .. } => {
                    problems_created += 1
                }
                fm_rendezvous::ProblemRecord::AlreadyCreated { .. } => {
                    problems_already_created += 1
                }
                fm_rendezvous::ProblemRecord::Deleted => problems_deleted += 1,
                fm_rendezvous::ProblemRecord::Unknown => {}
            }
            if problem.record.has_been_published() {
                problems_published += 1;
            }
            revisions_made_current += problem.revisions_made_current;
            revisions_created += problem.revisions_created;
            alert_links_created += problem.alert_links_created;
            support_bundle_links_created +=
                problem.support_bundle_links_created;
        }
        const REQUESTED: &str = "total problems requested in this sitrep:";
        const REQUESTED_THIS_SITREP: &str = "  newly requested in this sitrep:";
        const CREATED: &str = "  created by this activation:";
        const ALREADY_CREATED: &str = "  already created:";
        const DELETED: &str = "  deleted, but still in the sitrep:";
        const PUBLISHED: &str = "  known to have been published:";
        const ENSURE_ERRORS: &str = "  failed to ensure:";
        const REVISIONS: &str = "revisions created:";
        const MADE_CURRENT: &str = "revisions made current:";
        const ALERT_LINKS: &str = "alert links created:";
        const BUNDLE_LINKS: &str = "support bundle links created:";
        const ERRORS: &str = "errors:";
        const WIDTH: usize = const_max_len(&[
            REQUESTED,
            REQUESTED_THIS_SITREP,
            CREATED,
            ALREADY_CREATED,
            DELETED,
            PUBLISHED,
            REVISIONS,
            MADE_CURRENT,
            ALERT_LINKS,
            BUNDLE_LINKS,
            ERRORS,
            ENSURE_ERRORS,
        ]) + 1;
        const NUM_WIDTH: usize = 4;
        writeln!(
            f,
            "      {REQUESTED:<WIDTH$}{total_problems_requested:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "      {REQUESTED_THIS_SITREP:<WIDTH$}{:>NUM_WIDTH$}",
            current_sitrep_problems_requested
        )?;
        writeln!(f, "      {CREATED:<WIDTH$}{problems_created:>NUM_WIDTH$}")?;
        writeln!(
            f,
            "      {ALREADY_CREATED:<WIDTH$}{problems_already_created:>NUM_WIDTH$}"
        )?;
        writeln!(f, "      {DELETED:<WIDTH$}{problems_deleted:>NUM_WIDTH$}")?;
        writeln!(
            f,
            "      {PUBLISHED:<WIDTH$}{problems_published:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "{}   {ENSURE_ERRORS:<WIDTH$}{problems_failed:>NUM_WIDTH$}",
            warn_if_nonzero(problems_failed),
        )?;
        writeln!(
            f,
            "      {REVISIONS:<WIDTH$}{revisions_created:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "      {MADE_CURRENT:<WIDTH$}{revisions_made_current:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "      {ALERT_LINKS:<WIDTH$}{alert_links_created:>NUM_WIDTH$}"
        )?;
        writeln!(
            f,
            "      {BUNDLE_LINKS:<WIDTH$}{:>NUM_WIDTH$}",
            support_bundle_links_created
        )?;

        // Errors ensuring a particular problem are recorded in the problem's
        // status, rather than in the top-level list of errors for this
        // rendezvous operation. So this list *should* generally be empty (and
        // we may want to think about not requiring that all ops have a global
        // error list?). But, for now, we are probably better off printing any
        // errors found in here.
        let n_op_errors = errors.len();
        if n_op_errors > 0 {
            writeln!(
                f,
                "{}   {ERRORS:<WIDTH$}{n_op_errors:>NUM_WIDTH$}",
                warn_if_nonzero(n_op_errors),
            )?;
            for error in *errors {
                writeln!(f, "        > {error}")?;
            }
        }

        for problem in problems {
            write_problem_rendezvous_status(f, problem)?;
        }
        Ok(())
    }
}

fn write_problem_rendezvous_status(
    f: &mut fmt::Formatter<'_>,
    status: &fm_rendezvous::ProblemStatus,
) -> fmt::Result {
    use fm_rendezvous::ProblemRecord;

    let fm_rendezvous::ProblemStatus {
        problem_id,
        record,
        latest_revision,
        revisions_created,
        revisions_made_current,
        alert_links_created,
        support_bundle_links_created,
        records_for_missing_revisions,
        ensure_error,
    } = status;
    const CURRENT: &str = "current revision:";
    const LATEST: &str = "latest requested revision:";
    const REVISIONS: &str = "revisions created:";
    const MADE_CURRENT: &str = "revisions made current:";
    const ALERT_LINKS: &str = "alert links created:";
    const BUNDLE_LINKS: &str = "support bundle links created:";
    const MISSING_REVISIONS: &str = "records for missing revisions:";
    const WIDTH: usize = const_max_len(&[
        CURRENT,
        LATEST,
        REVISIONS,
        MADE_CURRENT,
        ALERT_LINKS,
        BUNDLE_LINKS,
        MISSING_REVISIONS,
    ]) + 1;

    let record_state = match record {
        ProblemRecord::Created { .. } => "created",
        ProblemRecord::AlreadyCreated { .. } => "already created",
        ProblemRecord::Deleted => "deleted",
        ProblemRecord::Unknown => "unknown (see error)",
    };
    writeln!(f, "      problem {problem_id}: {record_state}")?;
    if let Some(error) = ensure_error {
        writeln!(f, "{ERRICON}     error: {error}")?;
    }

    if *record == ProblemRecord::Unknown {
        writeln!(
            f,
            "        note: unable to determine if this problem has been \
             published"
        )?;
    } else if *record == ProblemRecord::Deleted {
        writeln!(
            f,
            "        note: this problem is still requested in the current \
            sitrep, but the\n              external API problem has been \
            manually deleted"
        )?;
    } else if !record.has_been_published() {
        writeln!(f, "        note: this problem has not been published yet!")?;
    }

    // The current revision isn't known if the problem has been deleted, or if
    // we couldn't create or fetch it.
    if let Some(current) = record.current_revision() {
        // If the problem's current revision is behind the latest revision in
        // the sitrep, we weren't able to create all its revisions successfully.
        let icon = if current < *latest_revision { ERRICON } else { "   " };
        writeln!(f, "        {CURRENT:<WIDTH$}{current}")?;
        if current != *latest_revision {
            writeln!(f, "{icon}     {LATEST:<WIDTH$}{latest_revision}")?;
        }
    }

    fn write_count(
        f: &mut fmt::Formatter<'_>,
        label: &str,
        count: usize,
    ) -> fmt::Result {
        if count > 0 {
            writeln!(f, "        {label:<WIDTH$}{count}")?;
        }
        Ok(())
    }
    write_count(f, REVISIONS, *revisions_created)?;
    write_count(f, MADE_CURRENT, *revisions_made_current)?;
    write_count(f, ALERT_LINKS, *alert_links_created)?;
    write_count(f, BUNDLE_LINKS, *support_bundle_links_created)?;

    let n_records_for_missing_revisions = records_for_missing_revisions.len();
    if n_records_for_missing_revisions > 0 {
        writeln!(
            f,
            "{ERRICON}     {MISSING_REVISIONS:<WIDTH$}\
            {n_records_for_missing_revisions}"
        )?;
        for r in records_for_missing_revisions {
            writeln!(f, "        > {r}")?;
        }
    }
    Ok(())
}

fn print_marker_gc_details(
    status: &fm_rendezvous::MarkerGcStatus,
    errors: &[String],
) {
    let fm_rendezvous::MarkerGcStatus { rows_deleted, batches } = status;
    const ROWS_DELETED: &str = "rows deleted:";
    const BATCHES: &str = "batches:";
    const ERRORS: &str = "errors:";
    const WIDTH: usize = const_max_len(&[ROWS_DELETED, BATCHES, ERRORS]) + 1;
    const NUM_WIDTH: usize = 4;
    println!("      {ROWS_DELETED:<WIDTH$}{rows_deleted:>NUM_WIDTH$}");
    println!("      {BATCHES:<WIDTH$}{batches:>NUM_WIDTH$}");
    println!(
        "{}   {ERRORS:<WIDTH$}{:>NUM_WIDTH$}",
        warn_if_nonzero(errors.len()),
        errors.len()
    );
    for error in errors {
        println!("        > {error}");
    }
}

fn print_task_trust_quorum_manager(details: &serde_json::Value) {
    let status = match serde_json::from_value::<TrustQuorumManagerStatus>(
        details.clone(),
    ) {
        Ok(status) => status,
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:#?}",
                error, details
            );
            return;
        }
    };
    match status {
        TrustQuorumManagerStatus::PerRackStatus { statuses, errors } => {
            if statuses.is_empty() && errors.is_empty() {
                println!("No active reconfigurations");
                return;
            }
            for status in statuses {
                println!("{status}");
            }

            for error in errors {
                println!("{error}");
            }
        }
        TrustQuorumManagerStatus::Error(error) => {
            println!("    task did not complete successfully: {error}");
        }
    }
}

fn print_task_populate_switch_ports(details: &serde_json::Value) {
    fn print_one(
        name: &str,
        result: Result<SwitchPortPopulatorStatusKind, String>,
    ) {
        match result {
            Ok(SwitchPortPopulatorStatusKind::Populated { num_ports }) => {
                println!("{name}: populated {num_ports} ports");
            }
            Ok(SwitchPortPopulatorStatusKind::PreviouslyPopulated) => {
                println!("{name} skipped: previously populated ports");
            }
            Err(err) => println!("{name} failed: {err}"),
        }
    }

    let status = match serde_json::from_value::<SwitchPortPopulatorStatus>(
        details.clone(),
    ) {
        Ok(status) => status,
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:#?}",
                error, details
            );
            return;
        }
    };

    let SwitchPortPopulatorStatus { switch0, switch1 } = status;
    print_one("switch0", switch0);
    print_one("switch1", switch1);
}

fn print_task_switch_port_settings_manager(details: &serde_json::Value) {
    let status = match serde_json::from_value::<SwitchPortSettingsManagerStatus>(
        details.clone(),
    ) {
        Ok(status) => status,
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:#?}",
                error, details
            );
            return;
        }
    };

    let SwitchPortSettingsManagerStatus { incomplete_bootstore_configs } =
        status;

    if incomplete_bootstore_configs.is_empty() {
        println!(
            "all racks appear to have a complete bootstore network config\n\
             (note: this check is not yet complete -- there might still \
             be errors that aren't in the report)"
        );
        return;
    }

    println!(
        "{ERRICON} {} rack(s) skipped due to an incomplete bootstore network \
         config:",
        incomplete_bootstore_configs.len(),
    );
    for IncompleteBootstoreConfigReport { rack_id, problems } in
        incomplete_bootstore_configs
    {
        println!("  rack {rack_id}: {} problem(s)", problems.len());
        for problem in problems {
            println!("    {ERRICON} {problem}");
        }
    }
    println!(
        "(note: this check is not yet complete -- there might be other \
         errors that aren't in the report)"
    );
}

fn print_task_physical_disk_adoption(details: &serde_json::Value) {
    let status = match serde_json::from_value::<PhysicalDiskAdoptionStatus>(
        details.clone(),
    ) {
        Ok(status) => status,
        Err(error) => {
            eprintln!(
                "warning: failed to interpret task details: {:?}: {:#?}",
                error, details
            );
            return;
        }
    };
    println!("physical disks added: {}", status.disks_added);
    for error in status.errors {
        println!("{ERRICON} {error}");
    }
}

const ERRICON: &str = "/!\\";

fn warn_if_nonzero(n: usize) -> &'static str {
    if n > 0 { ERRICON } else { "   " }
}

/// Summarizes an `ActivationReason`
fn reason_str(reason: &ActivationReason) -> &'static str {
    match reason {
        ActivationReason::Signaled => "an explicit signal",
        ActivationReason::Dependency => "a dependent task completing",
        ActivationReason::Timeout => "a periodic timer firing",
    }
}

fn bgtask_apply_kv_style(table: &mut tabled::Table) {
    let style = tabled::settings::Style::empty();
    table.with(style).with(
        tabled::settings::Modify::new(Columns::first())
            // Background task tables are offset by 4 characters.
            .with(Padding::new(4, 0, 0, 0)),
    );
}

/// Extract and remove the event report, returning None if it wasn't found and
/// an error if something else went wrong. (If we don't do this, the `Debug`
/// output can be quite large.)
fn extract_event_buffer(
    value: &mut serde_json::Value,
) -> anyhow::Result<Option<EventBuffer<GenericSpec>>> {
    let Some(obj) = value.as_object_mut() else {
        bail!("expected value to be an object")
    };
    let Some(event_report) = obj.remove("event_report") else {
        return Ok(None);
    };

    // Try deserializing the event report generically. We could deserialize to
    // a more explicit spec, e.g. `ReconfiguratorExecutionSpec`, but that's
    // unnecessary for omdb's purposes.
    let value: Result<EventReport<GenericSpec>, SerializableError> =
        serde_json::from_value(event_report)
            .context("failed to deserialize event report")?;
    let event_report = value.context(
        "event report stored as Err rather than Ok (did receiver task panic?)",
    )?;

    let mut event_buffer = EventBuffer::default();
    event_buffer.add_event_report(event_report);
    Ok(Some(event_buffer))
}

// Make a short summary of the current state of an execution based on an event
// buffer, and add it to the table.
fn push_event_buffer_summary(
    event_buffer: anyhow::Result<Option<EventBuffer<GenericSpec>>>,
    builder: &mut tabled::builder::Builder,
) {
    match event_buffer {
        Ok(Some(buffer)) => {
            event_buffer_summary_impl(buffer, builder);
        }
        Ok(None) => {
            builder.push_record(["status:", "(no event report found)"]);
        }
        Err(error) => {
            builder.push_record([
                "event report error:".to_string(),
                error.to_string(),
            ]);
            for source in error.chain() {
                builder.push_record([
                    "  caused by:".to_string(),
                    source.to_string(),
                ]);
            }
        }
    }
}

fn event_buffer_summary_impl(
    buffer: EventBuffer<GenericSpec>,
    builder: &mut tabled::builder::Builder,
) {
    let Some(summary) = buffer.root_execution_summary() else {
        builder.push_record(["status:", "(no information found)"]);
        return;
    };

    match summary.execution_status {
        ExecutionStatus::NotStarted => {
            builder.push_record(["status:", "not started"]);
        }
        ExecutionStatus::Running { step_key, .. } => {
            let step_data = buffer.get(&step_key).expect("step exists");
            builder.push_record([
                "status:".to_string(),
                format!(
                    "running: {} (step {})",
                    step_data.step_info().description,
                    ProgressRatioDisplay::index_and_total(
                        step_key.index,
                        summary.total_steps,
                    ),
                ),
            ]);
        }
        ExecutionStatus::Terminal(info) => {
            push_event_buffer_terminal_info(
                &info,
                summary.total_steps,
                &buffer,
                builder,
            );
        }
    }

    // Also look for warnings.
    for (_, step_data) in buffer.iter_steps_recursive() {
        if let Some(reason) = step_data.step_status().completion_reason() {
            if let Some(info) = reason.step_completed_info() {
                if let StepOutcome::Warning { message, .. } = &info.outcome {
                    builder.push_record([
                        "warning:".to_string(),
                        // This can be a nested step, so don't print out the
                        // index.
                        format!(
                            "at: {}: {}",
                            step_data.step_info().description,
                            message
                        ),
                    ]);
                }
            }
        }
    }
}

fn push_event_buffer_terminal_info(
    info: &ExecutionTerminalInfo,
    total_steps: usize,
    buffer: &EventBuffer<GenericSpec>,
    builder: &mut tabled::builder::Builder,
) {
    let step_data = buffer.get(&info.step_key).expect("step exists");

    match info.kind {
        TerminalKind::Completed => {
            let v = format!("completed ({} steps)", total_steps);
            builder.push_record(["status:".to_string(), v]);
        }
        TerminalKind::Failed => {
            let v = format!(
                "failed at: {} (step {})",
                step_data.step_info().description,
                ProgressRatioDisplay::index_and_total(
                    info.step_key.index,
                    total_steps,
                )
            );
            builder.push_record(["status:".to_string(), v]);

            // Don't show the error here, because it's duplicated in another
            // field that's already shown.
        }
        TerminalKind::Aborted => {
            let v = format!(
                "aborted at: {} (step {})",
                step_data.step_info().description,
                ProgressRatioDisplay::index_and_total(
                    info.step_key.index,
                    total_steps,
                )
            );
            builder.push_record(["status:".to_string(), v]);

            let Some(reason) = step_data.step_status().abort_reason() else {
                builder.push_record(["  reason:", "(no reason found)"]);
                return;
            };

            builder.push_record([
                "  reason:".to_string(),
                reason.message_display(&buffer).to_string(),
            ]);
            // TODO: show last progress event
        }
    }
}

/// Used for printing background task status as a table
#[derive(Tabled)]
struct BackgroundTaskStatusRow {
    task_name: String,
    #[tabled(rename = "PGEN#")]
    completed_generation: String,
    #[tabled(rename = "PSTART")]
    completed_start_time: String,
    #[tabled(rename = "Psecs")]
    completed_elapsed: String,
    #[tabled(rename = "P")]
    completed_reason: char,
    #[tabled(rename = "CSTART")]
    running_since: String,
    #[tabled(rename = "C")]
    running_reason: char,
}

impl<'a> From<&'a BackgroundTask> for BackgroundTaskStatusRow {
    fn from(t: &'a BackgroundTask) -> Self {
        let (
            completed_generation,
            completed_start_time,
            completed_elapsed,
            completed_reason,
        ) = match &t.last {
            LastResult::NeverCompleted => {
                (String::from("-"), String::from("-"), String::from("-"), '-')
            }
            LastResult::Completed(last) => (
                last.iteration.to_string(),
                last.start_time.to_rfc3339_opts(SecondsFormat::Secs, true),
                format!(
                    "{:5.1}",
                    std::time::Duration::from(last.elapsed.clone())
                        .as_secs_f64()
                ),
                reason_code(last.reason),
            ),
        };

        let (running_since, running_reason) = match &t.current {
            CurrentStatus::Idle => (String::from("-"), '-'),
            CurrentStatus::Running(current) => (
                current.start_time.to_rfc3339_opts(SecondsFormat::Secs, true),
                reason_code(current.reason),
            ),
        };

        BackgroundTaskStatusRow {
            task_name: t.name.clone(),
            completed_generation,
            completed_start_time,
            completed_elapsed,
            completed_reason,
            running_since,
            running_reason,
        }
    }
}

fn reason_code(reason: ActivationReason) -> char {
    match reason {
        ActivationReason::Signaled => 'S',
        ActivationReason::Dependency => 'D',
        ActivationReason::Timeout => 'T',
    }
}

async fn cmd_nexus_blueprints_list(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct BlueprintRow {
        #[tabled(rename = "T")]
        is_target: &'static str,
        #[tabled(rename = "ENA")]
        enabled: &'static str,
        id: String,
        parent: String,
        time_created: String,
    }

    let target = match client.blueprint_target_view().await {
        Ok(result) => Some(result.into_inner()),
        Err(error) => {
            // This request will fail if there's no target configured, so it's
            // not necessarily a big deal.
            eprintln!(
                "warn: failed to fetch current target: {}",
                InlineErrorChain::new(&error),
            );
            None
        }
    };

    let mut rows = client
        .blueprint_list_stream(None, None)
        .try_collect::<Vec<_>>()
        .await
        .context("listing blueprints")?;

    rows.sort_unstable_by_key(|blueprint| blueprint.time_created);

    let rows: Vec<_> = rows
        .into_iter()
        .map(|blueprint| {
            let (is_target, enabled) = match &target {
                Some(target) if target.target_id == blueprint.id => {
                    let enabled = if target.enabled { "yes" } else { "no" };
                    ("*", enabled)
                }
                _ => ("", ""),
            };

            BlueprintRow {
                is_target,
                enabled,
                id: blueprint.id.to_string(),
                parent: blueprint
                    .parent_blueprint_id
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| String::from("<none>")),
                time_created: humantime::format_rfc3339_millis(
                    blueprint.time_created.into(),
                )
                .to_string(),
            }
        })
        .collect();

    let table = tabled::Table::new(rows)
        .with(tabled::settings::Style::empty())
        .with(tabled::settings::Padding::new(0, 1, 0, 0))
        .to_string();

    println!("{}", table);
    Ok(())
}

async fn cmd_nexus_blueprints_show(
    client: &nexus_lockstep_client::Client,
    args: &BlueprintIdArgs,
) -> Result<(), anyhow::Error> {
    let blueprint = args.blueprint_id.resolve_to_blueprint(client).await?;
    println!("{}", blueprint.display());
    Ok(())
}

async fn cmd_nexus_blueprints_diff(
    client: &nexus_lockstep_client::Client,
    args: &BlueprintDiffArgs,
) -> Result<(), anyhow::Error> {
    let blueprint = args.blueprint1_id.resolve_to_blueprint(client).await?;
    let (b1, b2) = if let Some(blueprint2_arg) = &args.blueprint2_id {
        (blueprint, blueprint2_arg.resolve_to_blueprint(client).await?)
    } else if let Some(parent_id) = blueprint.parent_blueprint_id {
        (
            client
                .blueprint_view(parent_id.as_untyped_uuid())
                .await?
                .into_inner(),
            blueprint,
        )
    } else {
        bail!("`blueprint2_id` was not specified and blueprint1 has no parent");
    };

    let diff = b2.diff_since_blueprint(&b1);
    println!("{}", diff.display());
    if args.exit_code && diff.has_changes() {
        std::process::exit(1);
    }
    Ok(())
}

async fn cmd_nexus_blueprints_delete(
    client: &nexus_lockstep_client::Client,
    args: &BlueprintIdArgs,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let blueprint_id =
        args.blueprint_id.resolve_to_id_via_nexus(client).await?;
    let _ = client
        .blueprint_delete(blueprint_id.as_untyped_uuid())
        .await
        .with_context(|| format!("deleting blueprint {blueprint_id}"))?;
    println!("blueprint {blueprint_id} deleted");
    Ok(())
}

async fn cmd_nexus_blueprints_target_show(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let target = client
        .blueprint_target_view()
        .await
        .context("fetching target blueprint")?;
    println!("target blueprint: {}", target.target_id);
    println!("made target at:   {}", target.time_made_target);
    println!("enabled:          {}", target.enabled);
    Ok(())
}

async fn cmd_nexus_blueprints_target_set(
    client: &nexus_lockstep_client::Client,
    args: &BlueprintTargetSetArgs,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    // Helper to only fetch the current target once. We may need it immediately
    // if `args.diff` is true, or later if `args.enabled` is "inherit" (or
    // both).
    let current_target = OnceCell::new();
    let get_current_target = async || {
        current_target
            .get_or_try_init(|| client.blueprint_target_view())
            .await
            .context("failed to fetch current target blueprint")
    };

    if args.diff {
        let current_target = get_current_target().await?;
        let blueprint1 = client
            .blueprint_view(current_target.target_id.as_untyped_uuid())
            .await
            .context("failed to fetch target blueprint")?
            .into_inner();
        let blueprint2 = client
            .blueprint_view(args.blueprint_id.as_untyped_uuid())
            .await
            .with_context(|| {
                format!("fetching blueprint {}", args.blueprint_id)
            })?;
        let diff = blueprint2.diff_since_blueprint(&blueprint1);
        println!("{}", diff.display());
        println!(
            "\nDo you want to make {} the target blueprint?",
            args.blueprint_id
        );
        let mut prompt = ConfirmationPrompt::new();
        prompt.read_and_validate("y/N", "y")?;
    }

    let enabled = match args.enabled {
        BlueprintTargetSetEnabled::Enabled => true,
        BlueprintTargetSetEnabled::Disabled => false,
        // There's a small TOCTOU race with "inherit": What if the user wants to
        // inherit the parent blueprint enabled bit but the current target
        // blueprint enabled bit is flipped or the current target blueprint is
        // changed? We expect neither of these to be problematic in practice:
        // the only way for the `enable` bit to be set to anything at all is via
        // `omdb`, so the user would have to be racing with another `omdb`
        // operator. (In the case of the current target blueprint being changed
        // entirely, that will result in a failure to set the current target
        // below, because its parent will no longer be the current target.)
        BlueprintTargetSetEnabled::Inherit => {
            get_current_target().await?.enabled
        }
    };

    client
        .blueprint_target_set(
            &nexus_lockstep_client::types::BlueprintTargetSet {
                target_id: args.blueprint_id,
                enabled,
            },
        )
        .await
        .with_context(|| {
            format!("setting target to blueprint {}", args.blueprint_id)
        })?;
    eprintln!("set target blueprint to {}", args.blueprint_id);
    Ok(())
}

async fn cmd_nexus_blueprints_target_set_enabled(
    client: &nexus_lockstep_client::Client,
    args: &BlueprintIdArgs,
    enabled: bool,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let blueprint_id =
        args.blueprint_id.resolve_to_id_via_nexus(client).await?;
    let description = if enabled { "enabled" } else { "disabled" };
    client
        .blueprint_target_set_enabled(
            &nexus_lockstep_client::types::BlueprintTargetSet {
                target_id: blueprint_id,
                enabled,
            },
        )
        .await
        .with_context(|| {
            format!("setting blueprint {blueprint_id} to {description}")
        })?;
    eprintln!("set target blueprint {blueprint_id} to {description}");
    Ok(())
}

async fn cmd_nexus_blueprints_regenerate(
    client: &nexus_lockstep_client::Client,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let blueprint =
        client.blueprint_regenerate().await.context("generating blueprint")?;
    eprintln!("generated new blueprint {}", blueprint.id);
    Ok(())
}

async fn cmd_nexus_blueprints_import(
    client: &nexus_lockstep_client::Client,
    _destruction_token: DestructiveOperationToken,
    args: &BlueprintImportArgs,
) -> Result<(), anyhow::Error> {
    let input_path = &args.input;
    let contents = std::fs::read_to_string(input_path)
        .with_context(|| format!("open {:?}", input_path))?;
    let blueprint: Blueprint = serde_json::from_str(&contents)
        .with_context(|| format!("read {:?}", input_path))?;
    client
        .blueprint_import(&blueprint)
        .await
        .with_context(|| format!("upload {:?}", input_path))?;
    eprintln!("uploaded new blueprint {}", blueprint.id);
    Ok(())
}

async fn cmd_nexus_clickhouse_policy_get(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let res = client.clickhouse_policy_get().await;

    match res {
        Err(err) => {
            if err.status() == Some(StatusCode::NOT_FOUND) {
                println!(
                    "No clickhouse policy: \
                    Defaulting to single-node deployment"
                );
            } else {
                return Err(err).context("retrieving clickhouse policy");
            }
        }
        Ok(policy) => {
            println!("Clickhouse Policy:");
            println!("    version: {}", policy.version);
            println!("    creation time: {}", policy.time_created);
            match policy.mode {
                ClickhouseMode::SingleNodeOnly => {
                    println!("    mode: single-node-only");
                }
                ClickhouseMode::ClusterOnly {
                    target_servers,
                    target_keepers,
                } => {
                    println!("    mode: cluster-only");
                    println!("    target-servers: {}", target_servers);
                    println!("    target-keepers: {}", target_keepers);
                }
                ClickhouseMode::Both { target_servers, target_keepers } => {
                    println!("    mode: both single-node and cluster");
                    println!("    target-servers: {}", target_servers);
                    println!("    target-keepers: {}", target_keepers);
                }
            }
        }
    }

    Ok(())
}

async fn cmd_nexus_fetch_omdb(
    client: &nexus_lockstep_client::Client,
    args: &FetchOmdbArgs,
) -> Result<(), anyhow::Error> {
    // Create the output file.
    let out = tokio::fs::File::create_new(&args.output)
        .await
        .with_context(|| format!("could not create `{}`", args.output))?;

    // Stream the binary from Nexus.
    let mut out = tokio::io::BufWriter::new(out);
    let body = client.fetch_omdb().await?;
    let mut stream = body.into_inner().into_inner();
    while let Some(maybe_chunk) = stream.next().await {
        let chunk = maybe_chunk.context("failed reading chunk from Nexus")?;
        tokio::io::copy(&mut std::io::Cursor::new(chunk), &mut out)
            .await
            .with_context(|| format!("failed writing to `{}`", args.output))?;
    }
    out.flush().await.with_context(|| {
        format!("failed flushing data written to `{}`", args.output)
    })?;

    // Make it executable.
    let out = out.into_inner();
    let mut perms = out
        .metadata()
        .await
        .with_context(|| {
            format!("failed to read metadata of new file `{}`", args.output)
        })?
        .permissions();
    perms.set_mode(0o0700);
    out.set_permissions(perms).await.with_context(|| {
        format!("failed to change permissions of new file `{}`", args.output)
    })?;

    Ok(())
}

async fn cmd_nexus_mgs_updates(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let response = client
        .mgs_updates()
        .await
        .context("fetching update status")?
        .into_inner();
    println!("{}", response.detailed_display());
    Ok(())
}

async fn cmd_nexus_clickhouse_policy_set(
    client: &nexus_lockstep_client::Client,
    args: &ClickhousePolicySetArgs,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let mode = match args.mode {
        ClickhousePolicyMode::SingleNodeOnly => ClickhouseMode::SingleNodeOnly,
        ClickhousePolicyMode::ClusterOnly => ClickhouseMode::ClusterOnly {
            target_servers: args.target_servers,
            target_keepers: args.target_keepers,
        },
        ClickhousePolicyMode::Both => ClickhouseMode::Both {
            target_servers: args.target_servers,
            target_keepers: args.target_keepers,
        },
    };

    let res = client.clickhouse_policy_get().await;
    let new_policy = match res {
        Err(err) => {
            if err.status() == Some(StatusCode::NOT_FOUND) {
                ClickhousePolicy {
                    version: 1,
                    mode,
                    time_created: now_db_precision(),
                }
            } else {
                return Err(err).context("retrieving clickhouse policy");
            }
        }
        Ok(policy) => ClickhousePolicy {
            version: policy.version + 1,
            mode,
            time_created: now_db_precision(),
        },
    };

    client.clickhouse_policy_set(&new_policy).await.with_context(|| {
        format!("inserting new context at version {}", new_policy.version)
    })?;

    println!(
        "Successfully inserted new policy at version {}",
        new_policy.version
    );

    Ok(())
}

async fn cmd_nexus_oximeter_read_policy_get(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let res = client.oximeter_read_policy_get().await;

    match res {
        Err(err) => {
            if err.status() == Some(StatusCode::NOT_FOUND) {
                println!(
                    "No oximeter read policy: \
                    Defaulting to reading from a single-node"
                );
            } else {
                return Err(err).context("retrieving oximeter read policy");
            }
        }
        Ok(policy) => {
            println!("Oximeter Read Policy:");
            println!("    version: {}", policy.version);
            println!("    creation time: {}", policy.time_created);
            match policy.mode {
                OximeterReadMode::SingleNode => {
                    println!("    mode: single-node");
                }
                OximeterReadMode::Cluster => {
                    println!("    mode: cluster");
                }
            }
        }
    }

    Ok(())
}

async fn cmd_nexus_oximeter_read_policy_set(
    client: &nexus_lockstep_client::Client,
    args: &OximeterReadPolicySetArgs,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let mode = match args.mode {
        OximeterReadPolicyMode::SingleNode => OximeterReadMode::SingleNode,
        OximeterReadPolicyMode::Cluster => OximeterReadMode::Cluster,
    };

    let res = client.oximeter_read_policy_get().await;
    let new_policy = match res {
        Err(err) => {
            if err.status() == Some(StatusCode::NOT_FOUND) {
                OximeterReadPolicy {
                    version: 1,
                    mode,
                    time_created: now_db_precision(),
                }
            } else {
                return Err(err).context("retrieving oximeter read policy");
            }
        }
        Ok(policy) => OximeterReadPolicy {
            version: policy.version + 1,
            mode,
            time_created: now_db_precision(),
        },
    };

    client.oximeter_read_policy_set(&new_policy).await.with_context(|| {
        format!("inserting new context at version {}", new_policy.version)
    })?;

    println!(
        "Successfully inserted new policy at version {}",
        new_policy.version
    );

    Ok(())
}

/// Runs `omdb nexus sagas list`
async fn cmd_nexus_sagas_list(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    // We don't want users to confuse this with a general way to list all sagas.
    // Such a command would read database state and it would go under "omdb db".
    eprintln!(
        "{}",
        textwrap::wrap(
            "NOTE: This command only reads in-memory state from the targeted \
            Nexus instance.  Sagas may be missing if they were run by a \
            different Nexus instance or if they finished before this Nexus \
            instance last started up.",
            80
        )
        .join("\n")
    );

    let saga_stream = client.saga_list_stream(None, None);
    let sagas =
        saga_stream.try_collect::<Vec<_>>().await.context("listing sagas")?;

    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct SagaRow {
        saga_id: steno::SagaId,
        state: &'static str,
    }
    let rows = sagas.into_iter().map(|saga| SagaRow {
        saga_id: saga.id,
        state: match saga.state {
            SagaState::Running => "running",
            SagaState::Succeeded => "succeeded",
            SagaState::Failed { .. } => "failed",
            SagaState::Stuck { .. } => "stuck",
        },
    });
    let table = tabled::Table::new(rows)
        .with(tabled::settings::Style::empty())
        .with(tabled::settings::Padding::new(0, 1, 0, 0))
        .to_string();
    println!("{}", table);
    Ok(())
}

/// Runs `omdb nexus sagas demo-create`
async fn cmd_nexus_sagas_demo_create(
    client: &nexus_lockstep_client::Client,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let demo_saga =
        client.saga_demo_create().await.context("creating demo saga")?;
    println!("saga id:      {}", demo_saga.saga_id);
    println!(
        "demo saga id: {} (use this with `demo-complete`)",
        demo_saga.demo_saga_id,
    );
    Ok(())
}

/// Runs `omdb nexus sagas demo-complete`
async fn cmd_nexus_sagas_demo_complete(
    client: &nexus_lockstep_client::Client,
    args: &DemoSagaIdArgs,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    if let Err(error) = client
        .saga_demo_complete(&args.demo_saga_id)
        .await
        .context("completing demo saga")
    {
        eprintln!("error: {:#}", error);
        eprintln!(
            "note: `demo-complete` must be run against the same Nexus \
            instance that is currently running that saga."
        );
        eprintln!(
            "note: Be sure that you're using the demo_saga_id, not the saga_id."
        );
        Err(error)
    } else {
        Ok(())
    }
}

/// Runs `omdb nexus sleds list-uninitialized`
async fn cmd_nexus_sleds_list_uninitialized(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let response = client
        .sled_list_uninitialized()
        .await
        .context("listing uninitialized sleds")?;
    let sleds = response.into_inner();
    if sleds.next_page.is_some() {
        eprintln!(
            "warning: response includes next_page token; \
             pagination not implemented"
        );
    }
    let mut sleds = sleds.items;
    sleds.sort_by_key(|sled| sled.cubby);

    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct UninitializedSledRow {
        rack_id: Uuid,
        cubby: u16,
        serial: String,
        part: String,
        revision: u32,
    }
    let rows = sleds.into_iter().map(|sled| UninitializedSledRow {
        rack_id: sled.rack_id,
        cubby: sled.cubby,
        serial: sled.baseboard.serial,
        part: sled.baseboard.part,
        revision: sled.baseboard.revision,
    });
    let table = tabled::Table::new(rows)
        .with(tabled::settings::Style::empty())
        .with(tabled::settings::Padding::new(0, 1, 0, 0))
        .to_string();
    println!("{}", table);
    Ok(())
}

/// Runs `omdb nexus sleds expunge`
async fn cmd_nexus_sled_expunge(
    client: &nexus_lockstep_client::Client,
    args: &SledExpungeArgs,
    omdb: &Omdb,
    log: &slog::Logger,
    destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let datastore = args.db_url_opts.connect(omdb, log).await?;
    let result = cmd_nexus_sled_expunge_with_datastore(
        &datastore,
        client,
        args,
        log,
        destruction_token,
    )
    .await;
    datastore.terminate().await;
    result
}

// `omdb nexus sleds expunge`, but borrowing a datastore
async fn cmd_nexus_sled_expunge_with_datastore(
    datastore: &Arc<DataStore>,
    client: &nexus_lockstep_client::Client,
    args: &SledExpungeArgs,
    log: &slog::Logger,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    // This is an extremely dangerous and irreversible operation. We put a
    // couple of safeguards in place to ensure this cannot be called without
    // due consideration:
    //
    // 1. We'll require manual input on stdin to confirm the sled to be removed
    // 2. We'll warn sternly if the sled-to-be-expunged is still present in the
    //    most recent inventory collection
    use nexus_db_queries::context::OpContext;

    let opctx = OpContext::for_omdb(log.clone(), datastore.clone());
    let opctx = &opctx;

    // First, we need to look up the sled so we know its serial number.
    let (_authz_sled, sled) = LookupPath::new(opctx, datastore)
        .sled_id(args.sled_id)
        .fetch()
        .await
        .with_context(|| format!("failed to find sled {}", args.sled_id))?;

    // Helper to get confirmation messages from the user.
    let mut prompt = ConfirmationPrompt::new();

    // Now check whether its sled-agent or SP were found in the most recent
    // inventory collection.
    match datastore
        .inventory_get_latest_collection(opctx)
        .await
        .context("loading latest collection")?
    {
        Some(collection) => {
            let sled_baseboard = BaseboardId {
                part_number: sled.part_number().to_string(),
                serial_number: sled.serial_number().to_string(),
            };
            // Check the collection for either the sled-id or the baseboard. In
            // general a sled-agent's self report should result in both the
            // sled-id and the baseboard being present in the collection, but
            // there are some test environments (e.g., `omicron-dev run-all`)
            // where that isn't guaranteed.
            let sled_present_in_collection =
                collection.sled_agents.contains_key(&args.sled_id)
                    || collection.baseboards.contains(&sled_baseboard);
            if sled_present_in_collection {
                eprintln!(
                    "WARNING: sled {} is PRESENT in the most recent inventory \
                     collection (spotted at {}). It is dangerous to expunge a \
                     sled that is still running. Are you sure you want to \
                     proceed anyway?",
                    args.sled_id, collection.time_done,
                );
                prompt.read_and_validate("y/N", "y")?;
            }
        }
        None => {
            eprintln!(
                "WARNING: cannot verify that the sled is physically gone \
                 because there are no inventory collections present. Please \
                 make sure that the sled has been physically removed."
            );
        }
    }

    eprintln!(
        "WARNING: Are you sure that you have removed this sled from the latest \
        trust quorum configuration for rack {}?. Please double check with: \
        `omdb nexus trust-quorum get-config <RACK_ID> latest`\n",
        sled.rack_id
    );

    eprintln!(
        "WARNING: This operation will PERMANENTLY and IRRECOVABLY mark sled \
        {} ({}) expunged. To proceed, type the sled's serial number.",
        args.sled_id,
        sled.serial_number(),
    );
    prompt.read_and_validate("sled serial number", sled.serial_number())?;

    let old_policy = client
        .sled_expunge(&SledSelector { sled: args.sled_id.into_untyped_uuid() })
        .await
        .context("expunging sled")?
        .into_inner();
    eprintln!(
        "expunged sled {} (previous policy: {old_policy:?})",
        args.sled_id
    );
    Ok(())
}

/// Runs `omdb nexus sleds expunge-disk`
async fn cmd_nexus_sled_expunge_disk(
    client: &nexus_lockstep_client::Client,
    args: &DiskExpungeArgs,
    omdb: &Omdb,
    log: &slog::Logger,
    destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let datastore = args.db_url_opts.connect(omdb, log).await?;
    let result = cmd_nexus_sled_expunge_disk_with_datastore(
        &datastore,
        client,
        args,
        log,
        destruction_token,
    )
    .await;
    datastore.terminate().await;
    result
}

async fn cmd_nexus_sled_expunge_disk_with_datastore(
    datastore: &Arc<DataStore>,
    client: &nexus_lockstep_client::Client,
    args: &DiskExpungeArgs,
    log: &slog::Logger,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    use nexus_db_queries::context::OpContext;

    let opctx = OpContext::for_omdb(log.clone(), datastore.clone());
    let opctx = &opctx;

    // First, we need to look up the disk so we can lookup identity information.
    let (_authz_physical_disk, physical_disk) =
        LookupPath::new(opctx, datastore)
            .physical_disk(args.physical_disk_id)
            .fetch()
            .await
            .with_context(|| {
                format!(
                    "failed to find physical disk {}",
                    args.physical_disk_id
                )
            })?;

    // Helper to get confirmation messages from the user.
    let mut prompt = ConfirmationPrompt::new();

    // Now check whether its sled-agent was found in the most recent
    // inventory collection.
    match datastore
        .inventory_get_latest_collection(opctx)
        .await
        .context("loading latest collection")?
    {
        Some(collection) => {
            let disk_identity = DiskIdentity {
                vendor: physical_disk.vendor.clone(),
                serial: physical_disk.serial.clone(),
                model: physical_disk.model.clone(),
            };

            let mut sleds_containing_disk = vec![];

            for sled_agent in collection.sled_agents {
                for sled_disk in sled_agent.disks {
                    if sled_disk.identity == disk_identity {
                        sleds_containing_disk.push(sled_agent.sled_id);
                    }
                }
            }

            match sleds_containing_disk.len() {
                0 => {}
                1 => {
                    eprintln!(
                        "WARNING: physical disk {} is PRESENT in the most \
                         recent inventory collection (spotted at {}). Although \
                         expunging a running disk is supported, it is safer \
                         to expunge a disk from a system where it has been \
                         removed. Are you sure you want to proceed anyway?",
                        args.physical_disk_id, collection.time_done,
                    );
                    prompt.read_and_validate("y/N", "y")?;
                }
                _ => {
                    // This should be impossible due to a unique database index,
                    // "vendor_serial_model_unique".
                    //
                    // Even if someone tried moving a disk, it would need to be
                    // decommissioned before being re-commissioned elsewhere.
                    //
                    // However, we still print out an error message here in the
                    // (unlikely) even that it happens anyway.
                    eprintln!(
                        "ERROR: physical disk {} is PRESENT MULTIPLE TIMES in \
                        the most recent inventory collection (spotted at {}).
                        This should not be possible, and is an indication of a \
                        database issue.",
                        args.physical_disk_id, collection.time_done,
                    );
                    bail!("Physical Disk appeared on multiple sleds");
                }
            }
        }
        None => {
            eprintln!(
                "ERROR: cannot verify the physical disk inventory status \
                 because there are no inventory collections present. Please \
                 ensure that inventory may be collected."
            );
            bail!("No inventory");
        }
    }

    eprintln!(
        "WARNING: This operation will PERMANENTLY and IRRECOVABLY mark \
        physical disk {} ({}) expunged. To proceed, type the physical disk's \
        serial number.",
        args.physical_disk_id, physical_disk.serial,
    );
    prompt.read_and_validate("disk serial number", &physical_disk.serial)?;

    client
        .physical_disk_expunge(&PhysicalDiskPath {
            disk_id: args.physical_disk_id.into_untyped_uuid(),
        })
        .await
        .context("expunging disk")?;
    eprintln!("expunged disk {}", args.physical_disk_id);
    Ok(())
}

/// Runs `omdb nexus support-bundles list`
async fn cmd_nexus_support_bundles_list(
    client: &nexus_lockstep_client::Client,
) -> Result<(), anyhow::Error> {
    let support_bundle_stream = client.support_bundle_list_stream(None, None);

    let support_bundles = support_bundle_stream
        .try_collect::<Vec<_>>()
        .await
        .context("listing support bundles")?;

    #[derive(Tabled)]
    #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
    struct SupportBundleInfo {
        id: Uuid,
        time_created: DateTime<Utc>,
        state: String,
        fm_case_id: String,
        reason_for_creation: String,
        reason_for_failure: String,
        user_comment: String,
    }
    let rows = support_bundles.into_iter().map(|sb| SupportBundleInfo {
        id: sb.id,
        time_created: sb.time_created,
        state: format!("{:?}", sb.state),
        fm_case_id: sb
            .fm_case_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "-".to_string()),
        reason_for_creation: sb.reason_for_creation,
        reason_for_failure: sb
            .reason_for_failure
            .unwrap_or_else(|| "-".to_string()),
        user_comment: sb.user_comment.unwrap_or_else(|| "-".to_string()),
    });
    let table = tabled::Table::new(rows)
        .with(tabled::settings::Style::empty())
        .with(tabled::settings::Padding::new(0, 1, 0, 0))
        .to_string();
    println!("{}", table);
    Ok(())
}

async fn cmd_nexus_trust_quorum_get_config(
    client: &nexus_lockstep_client::Client,
    args: &TrustQuorumConfigArgs,
) -> Result<(), anyhow::Error> {
    let config = match args.epoch {
        TrustQuorumEpochOrLatest::Latest => client
            .trust_quorum_get_config(&args.rack_id.as_untyped_uuid(), None)
            .await
            .with_context(|| {
                format!(
                    "getting latest trust quorum config for rack {}",
                    args.rack_id
                )
            })?,
        TrustQuorumEpochOrLatest::Epoch(epoch) => client
            .trust_quorum_get_config(
                &args.rack_id.as_untyped_uuid(),
                Some(epoch.0),
            )
            .await
            .with_context(|| {
                format!(
                    "getting trust quorum config for rack {}, epoch {}",
                    args.rack_id, epoch
                )
            })?,
    }
    .into_inner();

    println!("{config:#?}");

    Ok(())
}

async fn cmd_nexus_trust_quorum_lrtq_upgrade(
    client: &nexus_lockstep_client::Client,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let epoch = client
        .trust_quorum_lrtq_upgrade()
        .await
        .context("lrtq upgrade")?
        .into_inner();

    println!("Started LRTQ upgrade at epoch {epoch}");

    Ok(())
}

async fn cmd_nexus_trust_quorum_remove_sled(
    client: &nexus_lockstep_client::Client,
    args: &TrustQuorumRemoveSledArgs,
    omdb: &Omdb,
    log: &slog::Logger,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    // Trust quorum membership is tracked by baseboard, so a sled ID has to be
    // resolved into one. A sled given by baseboard may have no database record
    // to resolve, which is the reason for accepting one.
    let (baseboard_id, description) = match args.baseboard_id() {
        Some(baseboard_id) => {
            let description = format!(
                "sled {baseboard_id} from the trust-quorum for rack {}",
                args.rack_id,
            );
            (baseboard_id, description)
        }
        None => {
            let sled_id =
                args.sled_id.expect("clap requires a sled ID or a baseboard");
            let datastore = args.db_url_opts.connect(omdb, log).await?;
            let sled = lookup_sled_by_id(&datastore, sled_id, log).await;
            datastore.terminate().await;
            let sled = sled?;
            let description = format!(
                "sled {sled_id} ({}) from the trust-quorum for rack {}",
                sled.serial_number(),
                args.rack_id,
            );
            let baseboard_id = BaseboardId {
                part_number: sled.part_number().to_string(),
                serial_number: sled.serial_number().to_string(),
            };
            (baseboard_id, description)
        }
    };

    // Helper to get confirmation messages from the user.
    let mut prompt = ConfirmationPrompt::new();

    println!(
        "WARNING: This is step 1 of the process to expunge a sled. If you \
        remove a sled from the trust quorum and reboot it, it will not be able \
        to unlock its storage and participate in the control plane. However, \
        the Reconfigurator will not yet know the sled is expunged and may \
        still try to use it."
    );

    println!(
        "Therefore, you must treat this action in conjunction with a reboot as \
        the software equivalent of physically removing the sled from the rack \
        before expungement."
    );

    println!(
        "After this sled is removed from the trust quorum, you must reboot it \
        and expunge it to complete the process."
    );

    println!(
        "WARNING: This operation will PERMANENTLY and IRRECOVABLY remove \
        {description}. To proceed, type the sled's serial number."
    );
    prompt
        .read_and_validate("sled serial number", &baseboard_id.serial_number)?;

    println!(
        "About to start the trust quorum reconfiguration to remove the sled."
    );

    println!(
        "If this operation fails with a timeout, please check the latest trust \
        quorum configuration to see whether or not to proceed with rack reboot \
        and expungement."
    );

    println!(
        "You can poll the trust quorum reconfiguration with \
        `omdb nexus trust-quorum get-config <RACK_ID> <EPOCH | latest>`\n"
    );

    println!(
        "Once the trust quorum configuration is committed, please reboot \
        the sled and proceed to call `omdb nexus sled expunge`.\n"
    );

    let epoch = client
        .trust_quorum_remove_sled(args.rack_id.as_untyped_uuid(), &baseboard_id)
        .await
        .context("trust quorum remove sled")?
        .into_inner();

    println!("Started trust quorum reconfiguration at epoch {epoch}\n");

    Ok(())
}

// Look up a sled by ID, for the safety checks in `omdb nexus trust-quorum
// remove-sled`.
async fn lookup_sled_by_id(
    datastore: &Arc<DataStore>,
    sled_id: SledUuid,
    log: &slog::Logger,
) -> Result<nexus_db_model::Sled, anyhow::Error> {
    let opctx = OpContext::for_omdb(log.clone(), datastore.clone());

    let (_authz_sled, sled) = LookupPath::new(&opctx, datastore)
        .sled_id(sled_id)
        .fetch()
        .await
        .with_context(|| format!("failed to find sled {sled_id}"))?;

    Ok(sled)
}

/// Runs `omdb nexus support-bundles create`
async fn cmd_nexus_support_bundles_create(
    client: &nexus_lockstep_client::Client,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let support_bundle_id = client
        .support_bundle_create(
            &nexus_lockstep_client::types::SupportBundleCreate {
                user_comment: None,
            },
        )
        .await
        .context("creating support bundle")?
        .into_inner()
        .id;
    println!("created support bundle: {support_bundle_id}");
    Ok(())
}

/// Runs `omdb nexus support-bundles delete`
async fn cmd_nexus_support_bundles_delete(
    client: &nexus_lockstep_client::Client,
    args: &SupportBundleDeleteArgs,
    _destruction_token: DestructiveOperationToken,
) -> Result<(), anyhow::Error> {
    let _ = client
        .support_bundle_delete(args.id.as_untyped_uuid())
        .await
        .with_context(|| format!("deleting support bundle {}", args.id))?;
    println!("support bundle {} deleted", args.id);
    Ok(())
}

async fn write_stream_to_sink(
    stream: impl futures::Stream<Item = anyhow::Result<bytes::Bytes>>,
    mut sink: impl std::io::Write,
) -> Result<(), anyhow::Error> {
    let mut stream = std::pin::pin!(stream);
    while let Some(data) = stream.next().await {
        match data {
            Err(err) => return Err(anyhow::anyhow!(err)),
            Ok(data) => sink.write_all(&data)?,
        }
    }
    Ok(())
}

// Downloads a portion of a support bundle using range requests.
//
// "range" is in bytes, and is inclusive on both sides.
async fn support_bundle_download_range(
    client: &nexus_lockstep_client::Client,
    id: SupportBundleUuid,
    range: (u64, u64),
) -> anyhow::Result<
    impl futures::Stream<Item = anyhow::Result<bytes::Bytes>> + use<>,
> {
    let range = format!("bytes={}-{}", range.0, range.1);
    Ok(client
        .support_bundle_download(id.as_untyped_uuid(), Some(&range))
        .await
        .with_context(|| format!("downloading support bundle {}", id))?
        .into_inner_stream()
        .map(|r| r.map_err(|err| anyhow::anyhow!(err))))
}

// Downloads all ranges of a support bundle, and combines them into a single
// stream.
//
// Starts the download at "start" bytes (inclusive) and continues up to "end"
// bytes (exclusive).
fn support_bundle_download_ranges(
    client: &nexus_lockstep_client::Client,
    id: SupportBundleUuid,
    start: u64,
    end: u64,
) -> impl futures::Stream<Item = anyhow::Result<bytes::Bytes>> + use<'_> {
    // Arbitrary chunk size of 100 MiB.
    //
    // Note that we'll still stream data in packets which are smaller than this,
    // but we won't keep a single connection to Nexus open for longer than a 100
    // MiB download.
    const CHUNK_SIZE: u64 = 100 * (1 << 20);
    futures::stream::try_unfold(
        (start, start + CHUNK_SIZE - 1),
        move |range| async move {
            if end <= range.0 {
                return Ok(None);
            }

            let stream =
                support_bundle_download_range(client, id, range).await?;
            let next_range = (range.0 + CHUNK_SIZE, range.1 + CHUNK_SIZE);
            Ok::<_, anyhow::Error>(Some((stream, next_range)))
        },
    )
    .try_flatten()
}

/// Runs `omdb nexus support-bundles download`
async fn cmd_nexus_support_bundles_download(
    client: &nexus_lockstep_client::Client,
    args: &SupportBundleDownloadArgs,
) -> Result<(), anyhow::Error> {
    let total_length = client
        .support_bundle_head(args.id.as_untyped_uuid(), None)
        .await?
        .content_length()
        .ok_or_else(|| anyhow::anyhow!("No content length"))?;

    let start = match &args.output {
        Some(output) if output.exists() && args.resume => {
            output.metadata()?.len()
        }
        _ => 0,
    };

    let stream =
        support_bundle_download_ranges(client, args.id, start, total_length);

    let mut open_opts = OpenOptions::new();
    open_opts.create(true);

    let sink: Box<dyn std::io::Write> = match &args.output {
        Some(path) => Box::new(
            if args.resume {
                open_opts.append(true)
            } else {
                open_opts.write(true).truncate(true)
            }
            .open(path)
            .with_context(|| format!("failed to create {path}"))?,
        ),
        None => Box::new(std::io::stdout()),
    };

    write_stream_to_sink(stream, sink)
        .await
        .with_context(|| format!("streaming support bundle {}", args.id))?;
    Ok(())
}

/// Runs `omdb nexus support-bundles get-index`
async fn cmd_nexus_support_bundles_get_index(
    client: &nexus_lockstep_client::Client,
    args: &SupportBundleIndexArgs,
) -> Result<(), anyhow::Error> {
    let stream = client
        .support_bundle_index(args.id.as_untyped_uuid(), None)
        .await
        .with_context(|| {
            format!("downloading support bundle index {}", args.id)
        })?
        .into_inner_stream()
        .map(|r| r.map_err(|err| anyhow::anyhow!(err)));

    write_stream_to_sink(stream, std::io::stdout()).await.with_context(
        || format!("streaming support bundle index {}", args.id),
    )?;
    Ok(())
}

/// Runs `omdb nexus support-bundles get-file`
async fn cmd_nexus_support_bundles_get_file(
    client: &nexus_lockstep_client::Client,
    args: &SupportBundleFileArgs,
) -> Result<(), anyhow::Error> {
    let stream = client
        .support_bundle_download_file(
            args.id.as_untyped_uuid(),
            args.path.as_str(),
            None,
        )
        .await
        .with_context(|| {
            format!(
                "downloading support bundle file {}: {}",
                args.id, args.path
            )
        })?
        .into_inner_stream()
        .map(|r| r.map_err(|err| anyhow::anyhow!(err)));

    let sink: Box<dyn std::io::Write> = match &args.output {
        Some(path) => Box::new(std::fs::File::create(path)?),
        None => Box::new(std::io::stdout()),
    };

    write_stream_to_sink(stream, sink).await.with_context(|| {
        format!("streaming support bundle file {}: {}", args.id, args.path)
    })?;
    Ok(())
}

/// Runs `omdb nexus support-bundles inspect`
async fn cmd_nexus_support_bundles_inspect(
    client: &nexus_lockstep_client::Client,
    args: &SupportBundleInspectArgs,
) -> Result<(), anyhow::Error> {
    let accessor: Box<dyn SupportBundleAccessor> = match (args.id, &args.path) {
        (None, Some(path)) => Box::new(LocalFileAccess::new(path)?),
        (maybe_id, None) => Box::new(
            crate::support_bundle::access_bundle_from_id(client, maybe_id)
                .await?,
        ),
        (Some(_), Some(_)) => {
            bail!("Cannot specify both UUID and path");
        }
    };

    support_bundle_viewer::run_dashboard(accessor).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_types::ignition::SpIgnitionSystemType;
    use iddqd::IdOrdMap;
    use iddqd::id_ord_map;
    use nexus_types::external_api::alert::WebhookDeliveryAttemptResult;
    use nexus_types::internal_api::background::SledExpungeMgsFailure;
    use nexus_types::internal_api::background::SledExpungeMgsPowerOffFailure;
    use nexus_types::internal_api::background::SledExpungeRackAbsence;
    use nexus_types::internal_api::background::SledExpungeRequestStatus;
    use nexus_types::internal_api::background::SledExpungeTaskOperation;
    use nexus_types::internal_api::background::WebhookDeliveryFailure;
    use nexus_types::sled_expunge::CubbyUnidentifiedReason;
    use nexus_types::sled_expunge::IgnitionCommandFailure;
    use nexus_types::sled_expunge::MgsPowerOffFailure;
    use nexus_types::sled_expunge::SledCubbyBaseboard;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeMgsReadFailure;
    use nexus_types::sled_expunge::SledExpungeRequestStateKind;
    use nexus_types::sled_expunge::SledExpungeSpSlotSource;
    use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
    use nexus_types::sled_expunge::UnidentifiedCubby;
    use omicron_generation_kinds::ProblemRevNum;
    use omicron_uuid_kinds::AlertUuid;
    use omicron_uuid_kinds::ProblemUuid;
    use omicron_uuid_kinds::RackUuid;
    use omicron_uuid_kinds::SledExpungeRequestUuid;
    use omicron_uuid_kinds::WebhookDeliveryUuid;
    use sled_agent_types::early_networking::SwitchSlot;
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::net::SocketAddrV6;

    #[test]
    fn test_ereporter_status_totals_display() {
        // Include reporters with and without ereports, and errors both with
        // and without received ereports.
        //
        // Also have one of the reporters contain multiple errors to distinguish
        // the error count from the count of affected reporters. And throw in
        // two rack IDs to see how that part looks.
        let rack1 = RackUuid::from_u128(0x6174c6ce_9bb1_4ce8_afc3_97fc1e6aa450);
        let rack2 = RackUuid::from_u128(0xaaf68b01_1fa2_4665_ad2d_cf43f7c3f378);
        let statuses = [
            EreporterStatus {
                rack_id: rack1,
                ereports_received: 12,
                new_ereports: 7,
                requests: 4,
                errors: vec![],
            },
            EreporterStatus {
                rack_id: rack1,
                ereports_received: 3,
                new_ereports: 2,
                requests: 5,
                errors: vec!["error one".into(), "error two".into()],
            },
            EreporterStatus {
                rack_id: rack2,
                requests: 2,
                ereports_received: 0,
                new_ereports: 0,
                errors: Vec::new(),
            },
            EreporterStatus {
                rack_id: rack2,
                requests: 1,
                ereports_received: 0,
                new_ereports: 0,
                errors: vec!["error three".into()],
            },
            EreporterStatus {
                rack_id: rack1,
                ereports_received: 0,
                new_ereports: 0,
                requests: 0,
                errors: Vec::new(),
            },
        ];
        expectorate::assert_contents(
            "tests/output/ereporter-status-totals.txt",
            &EreporterStatusTotalsDisplay::new(&statuses).to_string(),
        );
        expectorate::assert_contents(
            "tests/output/ereporter-status-totals-empty.txt",
            &EreporterStatusTotalsDisplay::new([]).to_string(),
        );
    }

    #[test]
    fn test_webhook_delivery_totals_distinct_counts() {
        let failure = WebhookDeliveryFailure {
            delivery_id: WebhookDeliveryUuid::nil(),
            alert_id: AlertUuid::nil(),
            attempt: 1,
            result: WebhookDeliveryAttemptResult::FailedTimeout,
            response_status: None,
            response_duration: None,
        };
        let first = WebhookRxDeliveryStatus {
            ready: 100,
            delivered_ok: 1,
            already_delivered: 2,
            in_progress: 3,
            failed_deliveries: vec![failure.clone()],
            delivery_errors: BTreeMap::from([(
                WebhookDeliveryUuid::nil(),
                "error one".to_string(),
            )]),
            error: None,
        };
        let second = WebhookRxDeliveryStatus {
            ready: 200,
            delivered_ok: 10,
            already_delivered: 20,
            in_progress: 30,
            failed_deliveries: vec![failure.clone(), failure],
            delivery_errors: BTreeMap::new(),
            error: Some("task error".to_string()),
        };
        assert_eq!(
            WebhookDeliveryTotals::from_status([&first, &second]),
            WebhookDeliveryTotals {
                ok: 11,
                already_delivered: 22,
                in_progress: 33,
                failed: 3,
                errors: 2,
            },
        );
    }

    #[test]
    fn test_sled_expunge_status_display() {
        let sled = SledUuid::from_u128(0x1b2b4c4f_42a5_4e3c_8b28_a1c1f2f3a0b1);
        let baseboard_id = BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220001".to_string(),
        };
        let mgs0: SocketAddrV6 =
            "[fd00:1122:3344:101::2]:12225".parse().expect("parsed address");
        let mgs1: SocketAddrV6 =
            "[fd00:1122:3344:102::2]:12225".parse().expect("parsed address");
        let mgs2: SocketAddrV6 =
            "[fd00:1122:3344:103::2]:12225".parse().expect("parsed address");
        let power_off_unconfirmed =
            MgsPowerOffFailure::IgnitionPowerOffFailed {
                reason: IgnitionCommandFailure::SwitchSpRequestFailed {
                    error: "Error Response: status: 503 Service Unavailable"
                        .to_string(),
                },
            };
        let status = |state_before, activity| SledExpungeRequestStatus {
            request_id: SledExpungeRequestUuid::nil(),
            sled_id: sled,
            baseboard_id: baseboard_id.clone(),
            state_before,
            activity,
            power_check: None,
        };
        let waiting = SledExpungeRequestStateKind::WaitingForTrustQuorum;
        let powering_off = SledExpungeRequestStateKind::PoweringOff;
        let expunging = SledExpungeRequestStateKind::Expunging;
        let powered_off_in_cubby_3 = SledExpungePowerCheck::PoweredDown {
            slot: 3,
            provenance: SledExpungeCubbyProvenance::Recorded {
                source: SledExpungeSpSlotSource::AtCreation(
                    SledExpungeCreationSpSlotSource::Inventory,
                ),
            },
            success: MgsPowerOffSuccess {
                mgs: mgs1,
                kind: MgsPowerOffSuccessKind::PoweredOff,
                prior_failures: id_ord_map! {
                    SledExpungeMgsPowerOffFailure {
                        mgs: mgs0,
                        failure: power_off_unconfirmed.clone(),
                    },
                },
            },
        };
        let sp_unreachable_via = |mgs| SledExpungeMgsReadFailure {
            mgs,
            reason: CubbyUnidentifiedReason::SpUnreachable {
                error: "Error Response: status: 503 Service Unavailable"
                    .to_string(),
            },
        };
        let absence = SledExpungeRackAbsence {
            mgs: mgs0,
            prior_failures: id_ord_map! {
                SledExpungeMgsFailure {
                    mgs: mgs1,
                    error: "Communication Error: timed out".to_string(),
                },
            },
            other_baseboards: id_ord_map! {
                SledCubbyBaseboard {
                    slot: 0,
                    baseboard_id: BaseboardId {
                        part_number: "913-0000019".to_string(),
                        serial_number: "BRM42220002".to_string(),
                    },
                    prior_failures: IdOrdMap::new(),
                },
                SledCubbyBaseboard {
                    slot: 1,
                    baseboard_id: BaseboardId {
                        part_number: "913-0000019".to_string(),
                        serial_number: "BRM42220003".to_string(),
                    },
                    prior_failures: id_ord_map! { sp_unreachable_via(mgs0) },
                },
            },
        };
        let unreachable_at_both = id_ord_map! {
            SledExpungeMgsPowerOffFailure {
                mgs: mgs0,
                failure: MgsPowerOffFailure::Unidentified {
                    reason: CubbyUnidentifiedReason::SpUnreachable {
                        error: "Error Response: status: 503 Service \
                                Unavailable"
                            .to_string(),
                    },
                },
            },
            SledExpungeMgsPowerOffFailure {
                mgs: mgs1,
                failure: MgsPowerOffFailure::Unidentified {
                    reason: CubbyUnidentifiedReason::SpUnreachable {
                        error: "Error Response: status: 503 Service \
                                Unavailable"
                            .to_string(),
                    },
                },
            },
        };
        let unidentified_cubbies =
            SledExpungeUnidentifiedCubbies::new(id_ord_map! {
                UnidentifiedCubby {
                    slot: 2,
                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                        failed_attempts: id_ord_map! {
                            sp_unreachable_via(mgs0),
                            sp_unreachable_via(mgs1),
                        },
                    },
                },
                UnidentifiedCubby {
                    slot: 8,
                    reason: RackScanCubbyUnidentifiedReason::ReadFailed {
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsReadFailure {
                                mgs: mgs0,
                                reason:
                                    CubbyUnidentifiedReason::MgsRequestFailed {
                                        error: "Communication Error: error \
                                                sending request"
                                            .to_string(),
                                    },
                            },
                        },
                    },
                },
                UnidentifiedCubby {
                    slot: 9,
                    reason:
                        RackScanCubbyUnidentifiedReason::UnexpectedSystemType {
                            system_type:
                                SpIgnitionSystemType::Sidecar,
                        },
                },
            })
            .expect("passed in a non-empty set");
        let entries = [
            status(
                waiting,
                SledExpungeRequestActivity::RemovalStuck {
                    last_error: "the removal has stayed preparing".to_string(),
                },
            ),
            status(
                waiting,
                SledExpungeRequestActivity::Aborted {
                    reason: "aborted by an operator".to_string(),
                },
            ),
            status(
                waiting,
                SledExpungeRequestActivity::Stale {
                    current_state: SledExpungeRequestStateKind::PoweringOff,
                },
            ),
            SledExpungeRequestStatus {
                power_check: Some(powered_off_in_cubby_3.clone()),
                ..status(powering_off, SledExpungeRequestActivity::Completed)
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::NotPoweredOff {
                        slot: 3,
                        provenance: SledExpungeCubbyProvenance::Recorded {
                            source: SledExpungeSpSlotSource::AtCreation(
                                SledExpungeCreationSpSlotSource::Inventory,
                            ),
                        },
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsPowerOffFailure {
                                mgs: mgs0,
                                failure: power_off_unconfirmed,
                            },
                            SledExpungeMgsPowerOffFailure {
                                mgs: mgs1,
                                failure: MgsPowerOffFailure::Unidentified {
                                    reason:
                                        CubbyUnidentifiedReason::MgsRequestFailed {
                                            error: "Communication Error: \
                                                    error sending request"
                                                .to_string(),
                                        },
                                },
                            },
                        },
                    },
                }),
                ..status(
                    powering_off,
                    SledExpungeRequestActivity::PowerOffWaiting,
                )
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Absent {
                    check_reason: SledExpungeRackCheckReason::AbsentAtCreation,
                    absence: absence.clone(),
                }),
                ..status(powering_off, SledExpungeRequestActivity::Completed)
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Absent {
                    check_reason:
                        SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                            slot: 3,
                            source: SledExpungeSpSlotSource::AtCreation(
                                SledExpungeCreationSpSlotSource::Inventory,
                            ),
                            failed_attempts: id_ord_map! {
                                SledExpungeMgsPowerOffFailure {
                                    mgs: mgs0,
                                    failure:
                                        MgsPowerOffFailure::OtherBaseboardPresent {
                                            found: BaseboardId {
                                                part_number: "913-0000019"
                                                    .to_string(),
                                                serial_number: "BRM42220004"
                                                    .to_string(),
                                            },
                                        },
                                },
                            },
                        },
                    absence,
                }),
                ..status(powering_off, SledExpungeRequestActivity::Completed)
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::PoweredDown {
                    slot: 4,
                    provenance: SledExpungeCubbyProvenance::Relocated {
                        recorded_slot: 3,
                        scan_read_failures: IdOrdMap::new(),
                    },
                    success: MgsPowerOffSuccess {
                        mgs: mgs0,
                        kind: MgsPowerOffSuccessKind::AlreadyOff,
                        prior_failures: IdOrdMap::new(),
                    },
                }),
                ..status(powering_off, SledExpungeRequestActivity::Completed)
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Absent {
                    check_reason:
                        SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                            slot: 5,
                            source: SledExpungeSpSlotSource::FoundAfterAbsent,
                            failed_attempts: unreachable_at_both.clone(),
                        },
                    absence: SledExpungeRackAbsence {
                        mgs: mgs0,
                        prior_failures: IdOrdMap::new(),
                        other_baseboards: IdOrdMap::new(),
                    },
                }),
                ..status(powering_off, SledExpungeRequestActivity::Completed)
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::PoweredDown {
                    slot: 6,
                    provenance: SledExpungeCubbyProvenance::FoundAfterAbsent {
                        scan_read_failures: id_ord_map! {
                            sp_unreachable_via(mgs1),
                        },
                    },
                    success: MgsPowerOffSuccess {
                        mgs: mgs0,
                        kind: MgsPowerOffSuccessKind::PoweredOff,
                        prior_failures: IdOrdMap::new(),
                    },
                }),
                ..status(powering_off, SledExpungeRequestActivity::Completed)
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::IgnitionUnavailable {
                        check_reason:
                            SledExpungeRackCheckReason::AbsentAtCreation,
                        failed_attempts: id_ord_map! {
                            SledExpungeMgsFailure {
                                mgs: mgs0,
                                error: "Communication Error: timed out"
                                    .to_string(),
                            },
                            SledExpungeMgsFailure {
                                mgs: mgs1,
                                error: "Error Response: status: 503 Service \
                                        Unavailable"
                                    .to_string(),
                            },
                        },
                    },
                }),
                ..status(
                    powering_off,
                    SledExpungeRequestActivity::PowerOffWaiting,
                )
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason:
                            SledExpungeRackCheckReason::AbsentAtCreation,
                        cubbies: unidentified_cubbies.clone(),
                    },
                }),
                ..status(
                    powering_off,
                    SledExpungeRequestActivity::PowerOffWaiting,
                )
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::CubbiesUnidentified {
                        check_reason:
                            SledExpungeRackCheckReason::NotSeenInRecordedCubby {
                                slot: 3,
                                source: SledExpungeSpSlotSource::Relocated,
                                failed_attempts: unreachable_at_both,
                            },
                        cubbies: unidentified_cubbies,
                    },
                }),
                ..status(
                    powering_off,
                    SledExpungeRequestActivity::PowerOffWaiting,
                )
            },
            SledExpungeRequestStatus {
                power_check: Some(SledExpungePowerCheck::Waiting {
                    wait: SledExpungePowerOffWait::NoMgs,
                }),
                ..status(waiting, SledExpungeRequestActivity::PowerOffWaiting)
            },
            status(
                expunging,
                SledExpungeRequestActivity::OperationFailed {
                    error: "completing the request: Internal Error: sled id \
                            1b2b4c4f-42a5-4e3c-8b28-a1c1f2f3a0b1 has current \
                            policy \"in service\" and state \
                            \"decommissioned\" and the transition to policy \
                            \"expunged\" is not permitted"
                        .to_string(),
                },
            ),
            SledExpungeRequestStatus {
                power_check: Some(powered_off_in_cubby_3),
                ..status(
                    waiting,
                    SledExpungeRequestActivity::PowerOffTimedOut {
                        operation:
                            SledExpungeTaskOperation::AdvancingToExpunging,
                    },
                )
            },
            status(
                waiting,
                SledExpungeRequestActivity::InvariantViolation {
                    reason: "the removal configuration is missing".to_string(),
                },
            ),
        ];
        let requests =
            IdOrdMap::from_iter_unique(entries.into_iter().enumerate().map(
                |(n, entry)| SledExpungeRequestStatus {
                    request_id: SledExpungeRequestUuid::from_u128(
                        0x5ab0_0000 + n as u128,
                    ),
                    ..entry
                },
            ))
            .expect("request ids are unique");
        let status = SledExpungeStatus::Listed {
            requests,
            mgs_discovery: SledExpungeMgsDiscovery::Discovered {
                rack_id_unknown: id_ord_map! {
                    SledExpungeMgsFailure {
                        mgs: mgs2,
                        error: "this MGS' rack ID has not been set".to_string(),
                    },
                },
            },
        };
        // Do a roundtrip of the JSON to verify that it works.
        let json =
            serde_json::to_value(&status).expect("the status serializes");
        assert_eq!(
            serde_json::from_value::<SledExpungeStatus>(json)
                .expect("the serialized status deserializes"),
            status,
        );
        expectorate::assert_contents(
            "tests/output/sled-expunge-status.txt",
            &SledExpungeStatusDisplay { status: &status }.to_string(),
        );
    }

    #[test]
    fn test_attached_subnet_manager_status_display() {
        // In this test:
        //
        // * There are two entries in `dendrite` to exercise
        //   the sorting in AttachedSubnetManagerStatusDisplay.
        // * Some entries have errors. These errors are displayed
        //   in the snapshot.
        let sled1 = SledUuid::from_u128(0x1b2b4c4f_42a5_4e3c_8b28_a1c1f2f3a0b1);
        let sled2 = SledUuid::from_u128(0x9d8e2f61_7c0d_4b6a_9e5f_3a4b5c6d7e8f);
        let status = AttachedSubnetManagerStatus::Listed {
            dendrite: Ok(HashMap::from([
                (
                    SwitchSlot::Switch1,
                    DendriteSubnetDetails {
                        n_subnets_added: 0,
                        n_subnets_removed: 1,
                        n_total_subnets: 2,
                        errors: vec!["failed to create subnet".to_string()],
                    },
                ),
                (
                    SwitchSlot::Switch0,
                    DendriteSubnetDetails {
                        n_subnets_added: 3,
                        n_subnets_removed: 0,
                        n_total_subnets: 3,
                        errors: Vec::new(),
                    },
                ),
            ])),
            sled: HashMap::from([
                (
                    sled2,
                    SledSubnetDetails {
                        n_subnets: 1,
                        errors: vec![
                            "duplicate subnet".to_string(),
                            "failed to send attached subnets".to_string(),
                        ],
                    },
                ),
                (sled1, SledSubnetDetails { n_subnets: 2, errors: Vec::new() }),
            ]),
        };
        expectorate::assert_contents(
            "tests/output/attached-subnet-manager-status.txt",
            &AttachedSubnetManagerStatusDisplay(&status).to_string(),
        );

        let db_error = AttachedSubnetManagerStatus::DatabaseError {
            error: "database unavailable".to_string(),
        };
        expectorate::assert_contents(
            "tests/output/attached-subnet-manager-status-db-error.txt",
            &AttachedSubnetManagerStatusDisplay(&db_error).to_string(),
        );

        let dendrite_lookup_error = AttachedSubnetManagerStatus::Listed {
            dendrite: Err("no dendrite instances in DNS".to_string()),
            sled: HashMap::from([(
                sled1,
                SledSubnetDetails { n_subnets: 2, errors: Vec::new() },
            )]),
        };
        expectorate::assert_contents(
            "tests/output/attached-subnet-manager-status-dendrite-lookup-error.txt",
            &AttachedSubnetManagerStatusDisplay(&dendrite_lookup_error)
                .to_string(),
        );
    }

    #[test]
    fn test_problem_rendezvous_status_display() {
        use fm_rendezvous::ProblemRecord;
        use fm_rendezvous::ProblemStatus;

        // Each problem below shows a different outcome of rendezvous.
        let problems = [
            // Created in this activation, and fully published.
            ProblemStatus {
                record: ProblemRecord::Created {
                    current_revision: ProblemRevNum::from_u32(1),
                },
                latest_revision: ProblemRevNum::from_u32(1),
                revisions_created: 1,
                revisions_made_current: 1,
                alert_links_created: 2,
                support_bundle_links_created: 1,
                ..ProblemStatus::new(ProblemUuid::from_u128(1))
            },
            // Already fully published by an earlier activation, so there was
            // nothing to do.
            ProblemStatus {
                record: ProblemRecord::AlreadyCreated {
                    current_revision: ProblemRevNum::from_u32(2),
                },
                latest_revision: ProblemRevNum::from_u32(2),
                ..ProblemStatus::new(ProblemUuid::from_u128(2))
            },
            // Several new revisions in one activation, all of which were made
            // current in turn.
            ProblemStatus {
                record: ProblemRecord::AlreadyCreated {
                    current_revision: ProblemRevNum::from_u32(5),
                },
                latest_revision: ProblemRevNum::from_u32(5),
                revisions_created: 3,
                revisions_made_current: 3,
                alert_links_created: 1,
                ..ProblemStatus::new(ProblemUuid::from_u128(3))
            },
            // Publishing stopped partway through, leaving the problem behind
            // the latest revision in the sitrep.
            ProblemStatus {
                record: ProblemRecord::AlreadyCreated {
                    current_revision: ProblemRevNum::from_u32(2),
                },
                latest_revision: ProblemRevNum::from_u32(4),
                revisions_created: 2,
                revisions_made_current: 1,
                ensure_error: Some(
                    "making revision 3 current: Internal Error: unexpected \
                     database error: connection reset"
                        .to_string(),
                ),
                ..ProblemStatus::new(ProblemUuid::from_u128(4))
            },
            // Created, but its first revision could not be made current, so it
            // hasn't been published yet.
            ProblemStatus {
                record: ProblemRecord::Created {
                    current_revision: ProblemRevNum::ZERO,
                },
                latest_revision: ProblemRevNum::from_u32(1),
                ensure_error: Some(
                    "the sitrep contains revision 0, which is not a valid \
                     revision number"
                        .to_string(),
                ),
                ..ProblemStatus::new(ProblemUuid::from_u128(5))
            },
            // Deleted by an operator after it was resolved.
            ProblemStatus {
                record: ProblemRecord::Deleted,
                latest_revision: ProblemRevNum::from_u32(3),
                ..ProblemStatus::new(ProblemUuid::from_u128(6))
            },
            // Deleted partway through this activation, after we'd created one
            // of its revisions.
            ProblemStatus {
                record: ProblemRecord::Deleted,
                latest_revision: ProblemRevNum::from_u32(3),
                revisions_created: 1,
                ..ProblemStatus::new(ProblemUuid::from_u128(9))
            },
            // We couldn't even create or fetch the problem record.
            ProblemStatus {
                record: ProblemRecord::Unknown,
                latest_revision: ProblemRevNum::from_u32(1),
                ensure_error: Some(
                    "failed to create problem: Internal Error: unexpected \
                     database error: connection reset"
                        .to_string(),
                ),
                ..ProblemStatus::new(ProblemUuid::from_u128(7))
            },
            // Published, but the sitrep links an alert and a support bundle
            // at revisions it doesn't contain.
            ProblemStatus {
                record: ProblemRecord::AlreadyCreated {
                    current_revision: ProblemRevNum::from_u32(2),
                },
                latest_revision: ProblemRevNum::from_u32(2),
                revisions_created: 1,
                revisions_made_current: 1,
                records_for_missing_revisions: vec![
                    format!(
                        "alert {} is attached to this problem at revision 3, \
                         but no such revision is requested in the sitrep",
                        AlertUuid::from_u128(81),
                    ),
                    format!(
                        "support bundle {} is attached to this problem at \
                         revision 4, but no such revision is requested in the \
                         sitrep",
                        SupportBundleUuid::from_u128(82),
                    ),
                ],
                ..ProblemStatus::new(ProblemUuid::from_u128(8))
            },
        ];
        // Problem rendezvous records its errors in each problem's status.
        let errors: [String; 0] = [];
        let status = fm_rendezvous::ProblemRendezvousStatus {
            total_problems_requested: problems.len(),
            // The two problems created in this activation.
            current_sitrep_problems_requested: 2,
            problems: problems.into_iter().collect::<IdOrdMap<_>>(),
        };
        expectorate::assert_contents(
            "tests/output/problem-rendezvous-status.txt",
            &ProblemRendezvousStatusDisplay {
                status: &status,
                errors: &errors,
            }
            .to_string(),
        );
    }

    #[test]
    fn test_last_pass_success_display_distinct_counts() {
        let success = LastPassSuccess {
            nfound: 5,
            nrecovered: 4,
            nfailed: 3,
            nskipped: 2,
            nremoved: 1,
        };
        expectorate::assert_contents(
            "tests/output/saga-recovery-last-pass.txt",
            &LastPassSuccessDisplay(&success).to_string(),
        );
    }
}
