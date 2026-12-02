// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use camino::Utf8PathBuf;
use key_manager::StorageKeyRequester;
use omicron_common::disk::DatasetName;
use sled_agent_types::artifact::ArtifactConfig;
use sled_agent_types::inventory::ConfigReconcilerInventory;
use sled_agent_types::inventory::ConfigReconcilerInventoryStatus;
use sled_agent_types::inventory::CurrentUpdateDisposition;
use sled_agent_types::inventory::InventoryDataset;
use sled_agent_types::inventory::InventoryDisk;
use sled_agent_types::inventory::InventoryZpool;
use sled_agent_types::inventory::OmicronSledConfig;
use sled_agent_types::inventory::WicketSshAuth;
use sled_hardware::DiskHealthMap;
use sled_storage::config::MountConfig;
use sled_storage::nested_dataset::NestedDatasetConfig;
use sled_storage::nested_dataset::NestedDatasetListOptions;
use sled_storage::nested_dataset::NestedDatasetLocation;
use slog::Logger;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::OnceLock;
use tokio::sync::oneshot;
use tokio::sync::watch;
use trust_quorum_types::types::Epoch;

#[cfg(feature = "testing")]
use camino_tempfile::Utf8TempDir;
#[cfg(feature = "testing")]
use illumos_utils::zpool::ZpoolName;
#[cfg(feature = "testing")]
use omicron_common::api::internal::shared::DatasetKind;
#[cfg(feature = "testing")]
use sled_storage::dataset::U2_DEBUG_DATASET;
#[cfg(feature = "testing")]
use sled_storage::dataset::ZONE_DATASET;

use crate::DatasetTaskError;
use crate::InternalDisksWithBootDisk;
use crate::LedgerArtifactConfigError;
use crate::LedgerNewConfigError;
use crate::LedgerTaskError;
use crate::NestedDatasetDestroyError;
use crate::NestedDatasetEnsureError;
use crate::NestedDatasetListError;
use crate::PathInPool;
use crate::SledAgentArtifactStore;
use crate::SledAgentFacilities;
use crate::TimeSyncStatus;
use crate::dataset_serialization_task::DatasetTaskHandle;
use crate::dataset_serialization_task::NestedDatasetMountError;
use crate::debug_collector;
use crate::debug_collector::FormerZoneRootArchiver;
use crate::internal_disks::InternalDisksReceiver;
use crate::ledger::CurrentSledConfig;
use crate::ledger::LedgerTaskHandle;
use crate::raw_disks;
use crate::raw_disks::RawDisksReceiver;
use crate::raw_disks::RawDisksSender;
use crate::reconciler_task;
use crate::reconciler_task::CurrentlyManagedZpools;
use crate::reconciler_task::CurrentlyManagedZpoolsReceiver;
use crate::reconciler_task::ReconcilerResult;

#[derive(Debug, thiserror::Error)]
pub enum InventoryError {
    #[error("ledger contents not yet available")]
    LedgerContentsNotAvailable,
    #[error("could not contact dataset task")]
    DatasetTaskError(#[from] DatasetTaskError),
    #[error("could not list dataset properties")]
    ListDatasetProperties(#[source] anyhow::Error),
}

#[derive(Debug, Clone, Copy)]
pub enum TimeSyncConfig {
    // Waits for NTP to confirm that time has been synchronized.
    Normal,
    // Skips timesync unconditionally.
    Skip,
}

/// Spawn token returned by [`ConfigReconcilerHandle::spawn_ledger_task()`] to
/// ensure all dependencies of the config reconciler are supplied in the proper
/// order.
#[derive(Debug)]
pub struct ConfigReconcilerSpawnToken {
    key_requester: StorageKeyRequester,
    time_sync_config: TimeSyncConfig,
    reconciler_result_tx: watch::Sender<ReconcilerResult>,
    currently_managed_zpools_tx: watch::Sender<Arc<CurrentlyManagedZpools>>,
    former_zone_root_archiver: FormerZoneRootArchiver,
    raw_disks_rx: RawDisksReceiver,
    current_config_rx: watch::Receiver<CurrentSledConfig>,
    reconciler_task_log: Logger,
}

/// Spawn token returned by [`ConfigReconcilerHandle::new()`] to ensure all
/// dependencies of the config reconciler are supplied in the proper order.
#[derive(Debug)]
pub struct LedgerTaskSpawnToken {
    config_reconciler_spawn_token: ConfigReconcilerSpawnToken,
    current_config_tx: watch::Sender<CurrentSledConfig>,
    ledger_task_log: Logger,
}

impl ConfigReconcilerSpawnToken {
    /// Create a new watch channel receiver containing this sled's update
    /// disposition.
    pub fn subscribe_update_disposition(&self) -> UpdateDispositionReceiver {
        UpdateDispositionReceiver::new(self.current_config_rx.clone())
    }

    /// Returns a clone of the handle to the former zone root archiver.
    pub fn former_zone_root_archiver(&self) -> FormerZoneRootArchiver {
        self.former_zone_root_archiver.clone()
    }
}

impl LedgerTaskSpawnToken {
    /// Create a new watch channel receiver containing this sled's wicket SSH
    /// auth configuration.
    pub fn subscribe_wicket_ssh_auth(&self) -> WicketSshAuthReceiver {
        WicketSshAuthReceiver::new(
            self.config_reconciler_spawn_token.current_config_rx.clone(),
        )
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WicketSshAuthReceiverError {
    #[error("internal disks are not yet available")]
    NoInternalDisks,
    #[error(transparent)]
    RecvError(#[from] watch::error::RecvError),
}

/// Watch channel receiver that yields the current [`WicketSshAuth`] setting
/// that should be applied by this sled.
#[derive(Debug, Clone)]
pub struct WicketSshAuthReceiver {
    // We act as a forwarding watch receiver for the ledger channel that reports
    // the full sled config. To avoid spurious `changed()` wakeups, we cache the
    // most-recently-returned SSH auth, allowing us to swallow any config
    // changes that don't affect that field.
    ledger_rx: watch::Receiver<CurrentSledConfig>,
    most_recently_returned_auth: Option<WicketSshAuth>,
}

impl WicketSshAuthReceiver {
    fn new(ledger_rx: watch::Receiver<CurrentSledConfig>) -> Self {
        Self { ledger_rx, most_recently_returned_auth: None }
    }

    /// Read the current wicket SSH auth configuration, if available, and mark
    /// the underlying watch channel value as seen.
    pub fn current_and_update(
        &mut self,
    ) -> Result<WicketSshAuth, WicketSshAuthReceiverError> {
        let auth = match &*self.ledger_rx.borrow_and_update() {
            CurrentSledConfig::WaitingForInternalDisks => {
                return Err(WicketSshAuthReceiverError::NoInternalDisks);
            }
            CurrentSledConfig::WaitingForInitialConfig => {
                // We're pre-RSS; we must fall back to unauthenticated wicket
                // (the same thing RSS will set up when it runs).
                WicketSshAuth::initial()
            }
            CurrentSledConfig::Ledgered(config) => {
                config.wicket_ssh_auth.clone()
            }
        };
        self.most_recently_returned_auth = Some(auth.clone());
        Ok(auth)
    }

    /// Waits for a change notification in the underlying watch channel, then
    /// marks the current value as seen and returns it.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. The only `.await` point it contains is a
    /// call to [`watch::Receiver::changed()`], which itself is cancel safe.
    pub async fn changed_value(
        &mut self,
    ) -> Result<WicketSshAuth, WicketSshAuthReceiverError> {
        let prev_auth = self.most_recently_returned_auth.clone();
        loop {
            self.ledger_rx.changed().await?;

            // Did the config change actually affect the auth config?
            let auth = self.current_and_update()?;
            if Some(&auth) != prev_auth.as_ref() {
                return Ok(auth);
            }
        }
    }

    /// Create a fake receiver whose observed config can be changed by the
    /// calling test via the returned [`FakeWicketSshAuthSender`].
    #[cfg(any(test, feature = "testing"))]
    pub fn fake_dynamic(
        initial: FakeWicketSshAuthConfig,
    ) -> (Self, FakeWicketSshAuthSender) {
        let (ledger_tx, ledger_rx) = watch::channel(initial.into());
        (Self::new(ledger_rx), FakeWicketSshAuthSender { ledger_tx })
    }
}

/// Type used by [`FakeWicketSshAuthSender`] to represent all the possible
/// states of the actual [`OmicronSledConfig`] plus its [`WicketSshAuth`]
/// projection (as reported by [`WicketSshAuthReceiver`]).
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone)]
pub enum FakeWicketSshAuthConfig {
    NoInternalDisks,
    WaitingForInitialConfig,
    Ledgered(WicketSshAuth),
}

#[cfg(any(test, feature = "testing"))]
impl From<FakeWicketSshAuthConfig> for CurrentSledConfig {
    fn from(config: FakeWicketSshAuthConfig) -> Self {
        match config {
            FakeWicketSshAuthConfig::NoInternalDisks => {
                Self::WaitingForInternalDisks
            }
            FakeWicketSshAuthConfig::WaitingForInitialConfig => {
                Self::WaitingForInitialConfig
            }
            FakeWicketSshAuthConfig::Ledgered(wicket_ssh_auth) => {
                Self::Ledgered(Box::new(OmicronSledConfig {
                    wicket_ssh_auth,
                    ..Default::default()
                }))
            }
        }
    }
}

/// Test-only handle controlling the config observed by
/// receivers created via [`WicketSshAuthReceiver::fake_dynamic`].
///
/// Dropping this sender closes the underlying watch channel, which will
/// cause [`WicketSshAuthReceiver::changed_value()`] to return a RecvError.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
pub struct FakeWicketSshAuthSender {
    ledger_tx: watch::Sender<CurrentSledConfig>,
}

#[cfg(any(test, feature = "testing"))]
impl FakeWicketSshAuthSender {
    pub fn set(&self, config: FakeWicketSshAuthConfig) {
        self.ledger_tx.send_replace(config.into());
    }
}

#[derive(Debug, Clone)]
pub struct UpdateDispositionReceiver {
    // We act as a forwarding watch receiver for the ledger channel that reports
    // the full sled config. To avoid spurious `changed()` wakeups, we cache the
    // most-recently-returned update disposition, allowing us to swallow any
    // config changes that don't affect the disposition.
    ledger_rx: watch::Receiver<CurrentSledConfig>,
    most_recently_returned_disposition: Option<CurrentUpdateDisposition>,
}

impl UpdateDispositionReceiver {
    pub(crate) fn new(ledger_rx: watch::Receiver<CurrentSledConfig>) -> Self {
        Self { ledger_rx, most_recently_returned_disposition: None }
    }

    /// Read the current update disposition, if available, and mark the
    /// underlying watch channel value as seen.
    pub fn current_and_update(&mut self) -> CurrentUpdateDisposition {
        let disposition = match &*self.ledger_rx.borrow_and_update() {
            CurrentSledConfig::WaitingForInternalDisks
            | CurrentSledConfig::WaitingForInitialConfig => {
                CurrentUpdateDisposition::ConfigNotAvailable
            }
            CurrentSledConfig::Ledgered(config) => {
                CurrentUpdateDisposition::Known(config.update_disposition)
            }
        };
        self.most_recently_returned_disposition = Some(disposition);
        disposition
    }

    /// Waits for a change notification in the underlying watch channel, then
    /// marks the current value as seen and returns it.
    pub async fn changed_value(
        &mut self,
    ) -> Result<CurrentUpdateDisposition, watch::error::RecvError> {
        let prev_disposition = self.most_recently_returned_disposition;
        loop {
            self.ledger_rx.changed().await?;

            // Did the config change actually affect the disposition?
            let disposition = self.current_and_update();
            if Some(disposition) != prev_disposition {
                return Ok(disposition);
            }
        }
    }

    /// Create a fake receiver with the given `update_disposition`. It will
    /// never change.
    #[cfg(any(test, feature = "testing"))]
    pub fn fake_static(
        update_disposition: sled_agent_types::inventory::OmicronSledUpdateDisposition,
    ) -> Self {
        let (receiver, sender) = Self::fake_dynamic(
            CurrentUpdateDisposition::Known(update_disposition),
        );
        // spawn a task that keeps the tx channel alive as long as there are any
        // receivers. this allows receivers to call `.changed_value()` - it
        // won't return (because we never change the contents), but would fail
        // if we dropped tx entirely.
        tokio::spawn(async move {
            sender.ledger_tx.closed().await;
            std::mem::drop(sender);
        });
        receiver
    }

    /// Create a fake receiver whose observed disposition can be changed by the
    /// test via the returned [`FakeUpdateDispositionSender`].
    #[cfg(any(test, feature = "testing"))]
    pub fn fake_dynamic(
        initial: CurrentUpdateDisposition,
    ) -> (Self, FakeUpdateDispositionSender) {
        let (ledger_tx, ledger_rx) =
            watch::channel(fake_config_for_disposition(initial));
        (Self::new(ledger_rx), FakeUpdateDispositionSender { ledger_tx })
    }
}

/// The only config field that matters here is `update_disposition`; it's the
/// only thing read by `current_and_update`.
#[cfg(any(test, feature = "testing"))]
fn fake_config_for_disposition(
    disposition: CurrentUpdateDisposition,
) -> CurrentSledConfig {
    match disposition {
        CurrentUpdateDisposition::ConfigNotAvailable => {
            CurrentSledConfig::WaitingForInitialConfig
        }
        CurrentUpdateDisposition::Known(update_disposition) => {
            CurrentSledConfig::Ledgered(Box::new(OmicronSledConfig {
                update_disposition,
                ..Default::default()
            }))
        }
    }
}

/// Test-only handle controlling the disposition observed by
/// receivers created via [`UpdateDispositionReceiver::fake_dynamic`].
///
/// Dropping this sender closes the underlying watch channel, which will
/// cause `UpdateDispositionReceiver::changed_value()` to return a RecvError.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
pub struct FakeUpdateDispositionSender {
    ledger_tx: watch::Sender<CurrentSledConfig>,
}

#[cfg(any(test, feature = "testing"))]
impl FakeUpdateDispositionSender {
    /// Set the disposition observed by receivers.
    pub fn set(&self, disposition: CurrentUpdateDisposition) {
        self.ledger_tx.send_replace(fake_config_for_disposition(disposition));
    }
}

#[derive(Debug)]
pub struct ConfigReconcilerHandle {
    raw_disks_tx: RawDisksSender,
    internal_disks_rx: InternalDisksReceiver,
    dataset_task: DatasetTaskHandle,
    reconciler_result_rx: watch::Receiver<ReconcilerResult>,
    currently_managed_zpools_rx: CurrentlyManagedZpoolsReceiver,

    // Empty until `spawn_reconciliation_task()` is called.
    ledger_task: OnceLock<LedgerTaskHandle>,
}

impl ConfigReconcilerHandle {
    /// Create a `ConfigReconcilerHandle` and spawn many of the early-sled-agent
    /// background tasks (e.g., managing internal disks).
    ///
    /// The config reconciler subsystem splits initialization into three phases:
    /// - This function returns a `LedgerTaskSpawnToken`
    /// - `spawn_ledger_task` takes a `LedgerTaskSpawnToken` and is responsible
    /// for spawning the ledger task and returning a `ConfigReconcilerSpawnToken`.
    /// The ledger task needs to be spawned early for access to reference measurements.
    ///  - The main reconciliation task will not be spawned until
    /// `spawn_reconciliation_task()` is called with a `ConfigReconcilerSpawnToken`.
    /// `spawn_reconciliation_task()` cannot be called by sled-agent proper
    /// until rack setup has occurred (or sled-agent has found its config from a
    /// prior rack setup, during a cold boot).
    ///
    /// This is designed to be difficult (if not impossible!) to mess up the
    /// ordering of functions to call
    pub fn new(
        mount_config: MountConfig,
        key_requester: StorageKeyRequester,
        time_sync_config: TimeSyncConfig,
        base_log: &Logger,
    ) -> (Self, LedgerTaskSpawnToken) {
        let mount_config = Arc::new(mount_config);

        // Spawn the task that monitors our internal disks (M.2s).
        let (raw_disks_tx, raw_disks_rx) = raw_disks::new();
        let internal_disks_rx =
            InternalDisksReceiver::spawn_internal_disks_task(
                Arc::clone(&mount_config),
                raw_disks_rx.clone(),
                base_log,
            );

        // Spawn the task that manages dump devices.
        let (debug_dataset_zpools_tx, debug_dataset_zpools_rx) =
            watch::channel(BTreeSet::new());
        let former_zone_root_archiver = debug_collector::spawn(
            internal_disks_rx.clone(),
            debug_dataset_zpools_rx,
            Arc::clone(&mount_config),
            base_log,
        );

        let (reconciler_result_tx, reconciler_result_rx) =
            watch::channel(ReconcilerResult::new(Arc::clone(&mount_config)));
        let (currently_managed_zpools_tx, currently_managed_zpools_rx) =
            watch::channel(Arc::default());
        let currently_managed_zpools_rx =
            CurrentlyManagedZpoolsReceiver::new(currently_managed_zpools_rx);

        // Spawn the task that serializes dataset operations.
        let dataset_task = DatasetTaskHandle::spawn_dataset_task(
            Arc::clone(&mount_config),
            former_zone_root_archiver.clone(),
            debug_dataset_zpools_tx,
            base_log,
        );

        // We always start in the "waiting for internal disks" state. The
        // internal disk management task is started more or less concurrently
        // with us, so we won't stay in this state for long unless something is
        // very wrong.
        let (current_config_tx, current_config_rx) =
            watch::channel(CurrentSledConfig::WaitingForInternalDisks);

        (
            Self {
                raw_disks_tx,
                internal_disks_rx,
                dataset_task,
                ledger_task: OnceLock::new(),
                reconciler_result_rx,
                currently_managed_zpools_rx,
            },
            // Stash the dependencies the reconciler task will need in
            // `spawn_reconciliation_task()` inside this token that the caller
            // has to hold until it has the other outside dependencies ready.
            LedgerTaskSpawnToken {
                config_reconciler_spawn_token: ConfigReconcilerSpawnToken {
                    key_requester,
                    time_sync_config,
                    reconciler_result_tx,
                    currently_managed_zpools_tx,
                    former_zone_root_archiver,
                    raw_disks_rx,
                    current_config_rx,
                    reconciler_task_log: base_log
                        .new(slog::o!("component" => "ConfigReconcilerTask")),
                },
                ledger_task_log: base_log
                    .new(slog::o!("component" => "SledConfigLedgerTask")),
                current_config_tx,
            },
        )
    }

    /// Spawn the ledger task
    ///
    /// This is the first half of spawning the reconciliation task. We need to
    /// spawn the ledger task early to allow for access to the ledger for
    /// early measurement reconciliation.
    ///
    /// This method can effectively only be called once, because the caller must
    /// supply the `token` returned by `new()` when this handle was created.
    ///
    /// This returns a watch channel for use by the measurement handler to
    /// know when the ledger task has started running and has found M.2 disks.
    ///
    /// # Panics
    ///
    /// Panics if called multiple times, which is statically impossible outside
    /// shenanigans to get a second `LedgerTaskSpawnToken`.
    pub fn spawn_ledger_task<U: SledAgentArtifactStore + Clone>(
        &self,
        sled_agent_artifact_store: U,
        token: LedgerTaskSpawnToken,
    ) -> (ConfigReconcilerSpawnToken, oneshot::Receiver<()>) {
        let LedgerTaskSpawnToken {
            config_reconciler_spawn_token,
            current_config_tx,
            ledger_task_log,
        } = token;

        // Spawn the task that manages our config ledger.
        let (ledger_task, ledger_task_run_rx) =
            LedgerTaskHandle::spawn_ledger_task(
                self.internal_disks_rx.clone(),
                current_config_tx,
                sled_agent_artifact_store.clone(),
                ledger_task_log,
            );
        match self.ledger_task.set(ledger_task) {
            Ok(()) => (),
            // We can only be called with the `token` we returned in `new()` and
            // we document that we panic if called multiple times via some
            // multi-token shenanigans.
            Err(_) => {
                panic!("spawn_ledger_task() called with multiple tokens")
            }
        }

        (config_reconciler_spawn_token, ledger_task_run_rx)
    }

    /// Spawn the primary config reconciliation task.
    ///
    /// This method can effectively only be called once, because the caller must
    /// supply the `token` returned by `spawn_ledger_task()` when this handle
    /// was created.
    ///
    /// The `committed_epoch_rx` is used to receive notifications when a new
    /// Trust Quorum epoch is committed, triggering ZFS key rotation.
    pub fn spawn_reconciliation_task<
        T: SledAgentFacilities,
        U: SledAgentArtifactStore + Clone,
    >(
        &self,
        sled_agent_facilities: T,
        sled_agent_artifact_store: U,
        committed_epoch_rx: watch::Receiver<Option<Epoch>>,
        token: ConfigReconcilerSpawnToken,
    ) {
        let ConfigReconcilerSpawnToken {
            key_requester,
            time_sync_config,
            reconciler_result_tx,
            currently_managed_zpools_tx,
            former_zone_root_archiver,
            raw_disks_rx,
            current_config_rx,
            reconciler_task_log,
        } = token;

        reconciler_task::spawn(
            Arc::clone(self.internal_disks_rx.mount_config()),
            self.dataset_task.clone(),
            key_requester,
            time_sync_config,
            current_config_rx,
            reconciler_result_tx,
            currently_managed_zpools_tx,
            self.internal_disks_rx.clone(),
            former_zone_root_archiver,
            raw_disks_rx,
            committed_epoch_rx,
            sled_agent_facilities,
            sled_agent_artifact_store,
            reconciler_task_log,
        );
    }

    /// Get the current timesync status.
    pub fn timesync_status(&self) -> TimeSyncStatus {
        self.reconciler_result_rx.borrow().timesync_status()
    }

    /// Get a handle to update the set of raw disks visible to sled-agent.
    pub fn raw_disks_tx(&self) -> RawDisksSender {
        self.raw_disks_tx.clone()
    }

    /// Get a watch channel to receive changes to the set of managed internal
    /// disks.
    pub fn internal_disks_rx(&self) -> &InternalDisksReceiver {
        &self.internal_disks_rx
    }

    /// Get a watch channel to receive changes to the set of available external
    /// disk datasets.
    pub fn available_datasets_rx(&self) -> AvailableDatasetsReceiver {
        AvailableDatasetsReceiver {
            inner: AvailableDatasetsReceiverInner::Real(
                self.reconciler_result_rx.clone(),
            ),
        }
    }

    /// Get a watch channel to receive changes to the set of managed zpools.
    pub fn currently_managed_zpools_rx(
        &self,
    ) -> &CurrentlyManagedZpoolsReceiver {
        &self.currently_managed_zpools_rx
    }

    /// Wait for the internal disks task to start managing the boot disk.
    pub async fn wait_for_boot_disk(&mut self) -> InternalDisksWithBootDisk {
        self.internal_disks_rx.wait_for_boot_disk().await
    }

    /// Ensure a nested dataset is mounted.
    pub async fn nested_dataset_ensure_mounted(
        &self,
        dataset: NestedDatasetLocation,
    ) -> Result<Result<Utf8PathBuf, NestedDatasetMountError>, DatasetTaskError>
    {
        self.dataset_task.nested_dataset_ensure_mounted(dataset).await
    }

    /// Ensure the existence of a nested dataset.
    pub async fn nested_dataset_ensure(
        &self,
        config: NestedDatasetConfig,
    ) -> Result<Result<(), NestedDatasetEnsureError>, DatasetTaskError> {
        self.dataset_task.nested_dataset_ensure(config).await
    }

    /// Destroy a nested dataset.
    pub async fn nested_dataset_destroy(
        &self,
        name: NestedDatasetLocation,
    ) -> Result<Result<(), NestedDatasetDestroyError>, DatasetTaskError> {
        self.dataset_task.nested_dataset_destroy(name).await
    }

    /// List a set of nested datasets.
    pub async fn nested_dataset_list(
        &self,
        dataset: DatasetName,
        options: NestedDatasetListOptions,
    ) -> Result<
        Result<Vec<NestedDatasetConfig>, NestedDatasetListError>,
        DatasetTaskError,
    > {
        self.dataset_task.nested_dataset_list(dataset, options).await
    }

    /// Write a new sled config to the ledger.
    pub async fn set_sled_config(
        &self,
        new_config: OmicronSledConfig,
    ) -> Result<Result<(), LedgerNewConfigError>, LedgerTaskError> {
        self.ledger_task
            .get()
            .ok_or(LedgerTaskError::NotYetStarted)?
            .set_new_config(new_config)
            .await
    }

    /// Validate that a new artifact config is legal (i.e., it doesn't remove
    /// any artifact hashes in use by the currently-ledgered sled config).
    pub async fn validate_artifact_config(
        &self,
        new_config: ArtifactConfig,
    ) -> Result<Result<(), LedgerArtifactConfigError>, LedgerTaskError> {
        self.ledger_task
            .get()
            .ok_or(LedgerTaskError::NotYetStarted)?
            .validate_artifact_config(new_config)
            .await
    }

    /// Return the currently-ledgered [`OmicronSledConfig`].
    ///
    /// # Errors
    ///
    /// Fails if `spawn_reconciliation_task()` has not yet been called or if we
    /// have not yet checked the internal disks for a ledgered config.
    pub fn ledgered_sled_config(
        &self,
    ) -> Result<Option<OmicronSledConfig>, InventoryError> {
        match self.ledger_task.get().map(LedgerTaskHandle::current_config) {
            // If we haven't yet spawned the ledger task, or we have but
            // it's still waiting on disks, we don't know whether we have a
            // ledgered sled config. It's not reasonable to report `None` in
            // this case (since `None` means "we don't have a config"), so
            // bail out.
            //
            // This shouldn't happen in practice: sled-agent should both wait
            // for the boot disk and spawn the reconciler task before starting
            // the dropshot server that allows Nexus to collect inventory.
            None | Some(CurrentSledConfig::WaitingForInternalDisks) => {
                Err(InventoryError::LedgerContentsNotAvailable)
            }
            Some(CurrentSledConfig::WaitingForInitialConfig) => Ok(None),
            Some(CurrentSledConfig::Ledgered(config)) => Ok(Some(*config)),
        }
    }

    /// Collect inventory fields relevant to config reconciliation.
    ///
    /// `disk_health` supplies the health reported for each disk.
    pub async fn inventory(
        &self,
        log: &Logger,
        disk_health: &watch::Receiver<Arc<DiskHealthMap>>,
    ) -> Result<ReconcilerInventory, InventoryError> {
        let ledgered_sled_config = self.ledgered_sled_config()?;
        let zpools = self.currently_managed_zpools_rx.to_inventory(log).await;

        let datasets = self
            .dataset_task
            .inventory(zpools.iter().map(|&(name, _, _)| name).collect())
            .await??;

        let (reconciler_status, last_reconciliation) =
            self.reconciler_result_rx.borrow().to_inventory();

        Ok(ReconcilerInventory {
            disks: self.raw_disks_tx.to_inventory(disk_health),
            zpools: zpools
                .into_iter()
                .map(|(name, total_size, health)| InventoryZpool {
                    id: name.id(),
                    total_size,
                    health,
                })
                .collect(),
            datasets,
            ledgered_sled_config,
            reconciler_status,
            last_reconciliation,
        })
    }
}

/// Fields of sled-agent inventory reported by the config reconciler subsystem.
///
/// Note that much like inventory in general, these fields are not collected
/// atomically; if there are active changes being made while this struct is
/// being assembled, different fields may have be populated from different
/// states of the world.
#[derive(Debug)]
pub struct ReconcilerInventory {
    pub disks: Vec<InventoryDisk>,
    pub zpools: Vec<InventoryZpool>,
    pub datasets: Vec<InventoryDataset>,
    pub ledgered_sled_config: Option<OmicronSledConfig>,
    pub reconciler_status: ConfigReconcilerInventoryStatus,
    pub last_reconciliation: Option<ConfigReconcilerInventory>,
}

#[derive(Debug, Clone)]
pub struct AvailableDatasetsReceiver {
    inner: AvailableDatasetsReceiverInner,
}

impl AvailableDatasetsReceiver {
    #[cfg(feature = "testing")]
    pub fn fake_in_tempdir_for_tests(zpool: ZpoolName) -> Self {
        let tempdir = Arc::new(Utf8TempDir::new().expect("created temp dir"));
        std::fs::create_dir_all(tempdir.path().join(U2_DEBUG_DATASET))
            .expect("created test debug dataset directory");
        std::fs::create_dir_all(tempdir.path().join(ZONE_DATASET))
            .expect("created test zone root dataset directory");
        Self {
            inner: AvailableDatasetsReceiverInner::FakeTempDir {
                zpool,
                tempdir,
            },
        }
    }

    #[cfg(feature = "testing")]
    pub fn fake_static(
        pools: impl Iterator<Item = (ZpoolName, Utf8PathBuf)>,
    ) -> Self {
        Self {
            inner: AvailableDatasetsReceiverInner::FakeStatic(pools.collect()),
        }
    }

    /// Wait until the set of available datasets may have changed.
    ///
    /// Returns immediately if the set has changed since this receiver last
    /// observed it, or `Err` if it can never change again because the
    /// config reconciler task is gone. The test variants' datasets never
    /// change, so for them this never returns.
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        match &mut self.inner {
            AvailableDatasetsReceiverInner::Real(receiver) => {
                receiver.changed().await
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeTempDir { .. }
            | AvailableDatasetsReceiverInner::FakeStatic(_) => {
                std::future::pending().await
            }
        }
    }

    pub fn all_mounted_debug_datasets(&self) -> Vec<PathInPool> {
        match &self.inner {
            AvailableDatasetsReceiverInner::Real(receiver) => {
                receiver.borrow().all_mounted_debug_datasets().collect()
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeTempDir { zpool, tempdir } => {
                vec![PathInPool::new_arbitrary_for_tests(
                    *zpool,
                    tempdir.path().join(U2_DEBUG_DATASET),
                )]
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeStatic(pools) => pools
                .iter()
                .map(|(pool, path)| {
                    PathInPool::new_arbitrary_for_tests(
                        *pool,
                        path.join(U2_DEBUG_DATASET),
                    )
                })
                .collect(),
        }
    }

    pub fn all_mounted_zone_root_datasets(&self) -> Vec<PathInPool> {
        match &self.inner {
            AvailableDatasetsReceiverInner::Real(receiver) => {
                receiver.borrow().all_mounted_zone_root_datasets().collect()
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeTempDir { zpool, tempdir } => {
                vec![PathInPool::new_arbitrary_for_tests(
                    *zpool,
                    tempdir.path().join(ZONE_DATASET),
                )]
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeStatic(pools) => pools
                .iter()
                .map(|(pool, path)| {
                    PathInPool::new_arbitrary_for_tests(
                        *pool,
                        path.join(ZONE_DATASET),
                    )
                })
                .collect(),
        }
    }

    pub fn all_mounted_local_storage_datasets(&self) -> Vec<PathInPool> {
        match &self.inner {
            AvailableDatasetsReceiverInner::Real(receiver) => {
                receiver.borrow().all_mounted_local_storage_datasets().collect()
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeTempDir { zpool, tempdir } => {
                vec![PathInPool::new_arbitrary_for_tests(
                    *zpool,
                    tempdir.path().join(DatasetKind::LocalStorage.to_string()),
                )]
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeStatic(pools) => pools
                .iter()
                .map(|(pool, path)| {
                    PathInPool::new_arbitrary_for_tests(
                        *pool,
                        path.join(DatasetKind::LocalStorage.to_string()),
                    )
                })
                .collect(),
        }
    }

    pub fn all_mounted_local_storage_unencrypted_datasets(
        &self,
    ) -> Vec<PathInPool> {
        match &self.inner {
            AvailableDatasetsReceiverInner::Real(receiver) => receiver
                .borrow()
                .all_mounted_local_storage_unencrypted_datasets()
                .collect(),
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeTempDir { zpool, tempdir } => {
                vec![PathInPool::new_arbitrary_for_tests(
                    *zpool,
                    tempdir.path().join(DatasetKind::LocalStorage.to_string()),
                )]
            }
            #[cfg(feature = "testing")]
            AvailableDatasetsReceiverInner::FakeStatic(pools) => pools
                .iter()
                .map(|(pool, path)| {
                    PathInPool::new_arbitrary_for_tests(
                        *pool,
                        path.join(DatasetKind::LocalStorage.to_string()),
                    )
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone)]
enum AvailableDatasetsReceiverInner {
    // The production path: available datasets are based on the results of the
    // most recent reconciliation result.
    Real(watch::Receiver<ReconcilerResult>),
    // Test path: allow tests to place datasets in a temp directory.
    #[cfg(feature = "testing")]
    FakeTempDir {
        zpool: ZpoolName,
        tempdir: Arc<Utf8TempDir>,
    },
    // Test path: allow tests to specify their own directories.
    #[cfg(feature = "testing")]
    FakeStatic(Vec<(ZpoolName, Utf8PathBuf)>),
}
