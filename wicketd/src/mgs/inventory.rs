// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Implementation details for polling MGS for rack inventory details.

use gateway_client::types::SpComponentCaboose;
use gateway_client::types::SpComponentInfo;
use gateway_messages::SpComponent;
use gateway_types::component::SpState;
use gateway_types::ignition::SpIgnition;
use gateway_types::rot::RotImageError;
use gateway_types::rot::RotState;
use slog::Logger;
use slog::warn;
use std::collections::BTreeMap;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task;
use tokio::time::Duration;
use tokio::time::Instant;
use tokio::time::interval;
use tokio_stream::wrappers::ReceiverStream;
use wicket_common::inventory::RotInventory;
use wicket_common::inventory::RotSlot;
use wicket_common::inventory::SpIdentifier;

// Frequency at which we fetch state from our local ignition controller (via our
// local sidecar SP) for the ignition state of all ignition targets in the rack.
const FETCH_FREQ_IGNITION: Duration = Duration::from_secs(5);

// Frequency at which we fetch state from SPs we believe to be present based on
// ignition results.
const FETCH_FREQ_PRESENT_SP: Duration = Duration::from_secs(10);

// Frequency at which we fetch state from SPs we believe are _not_ present based
// on ignition results. We still attempt to fetch state from these SPs (albeit
// less frequently) to account for problems with ignition (either incorrect
// results, which should be extremely rare, or problems getting the state, which
// should also be rare).
const FETCH_FREQ_MISSING_SP: Duration = Duration::from_secs(30);

pub(super) struct FetchedIgnitionState {
    pub(super) sps: BTreeMap<SpIdentifier, SpIgnition>,
    pub(super) mgs_received: Instant,
}

// Handle to the tokio task responsible for fetching ignition state from MGS.
// When dropped, the task created by is `IgnitionStateFetcher::spawn()` is
// cancelled.
pub(super) struct IgnitionStateFetcher {
    task: task::JoinHandle<()>,
    rx: mpsc::Receiver<Result<FetchedIgnitionState, MgsFetchError>>,
    fetch_now_tx: mpsc::Sender<()>,
}

impl Drop for IgnitionStateFetcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl IgnitionStateFetcher {
    /// Spawn the ignition state-fetching task.
    pub(super) fn spawn(
        mgs_client: gateway_client::Client,
        log: Logger,
    ) -> Self {
        // We only want one outstanding ignition request at a time; if our
        // consumer is behind, we don't need to hit MGS until they can handle
        // our results.
        let (tx, rx) = mpsc::channel(1);

        // "Fetch immediately" also only needs a channel depth of 1: if there is
        // already a message in this channel, we're already trying to fetch
        // ASAP.
        let (fetch_now_tx, fetch_now_rx) = mpsc::channel(1);

        let task = tokio::spawn(ignition_fetching_task(
            tx,
            fetch_now_rx,
            mgs_client,
            log,
        ));

        Self { task, rx, fetch_now_tx }
    }

    /// Receive the next result from the ignition state-fetching task.
    pub(super) async fn recv(
        &mut self,
    ) -> Result<FetchedIgnitionState, MgsFetchError> {
        // The task we spawned holds `tx` either until `rx` is dropped (which it
        // obviously is not here, since we're using it!) or it panics, so we can
        // unwrap here. The only way we panic is if our inner task already did.
        self.rx.recv().await.expect("ignition state-fetching task panicked")
    }

    pub(super) fn fetch_now(&self) {
        match self.fetch_now_tx.try_send(()) {
            // If we succeeded or there's already a "fetch now" request sitting
            // in the channel, we're done.
            Ok(()) | Err(mpsc::error::TrySendError::Full(())) => (),
            // If the channel is closed, that means our task has panicked -
            // propogate that panic.
            Err(mpsc::error::TrySendError::Closed(())) => {
                panic!("ignition state-fetching task panicked")
            }
        }
    }
}

async fn ignition_fetching_task(
    tx: mpsc::Sender<Result<FetchedIgnitionState, MgsFetchError>>,
    mut fetch_now_rx: mpsc::Receiver<()>,
    mgs_client: gateway_client::Client,
    log: Logger,
) {
    let mut ticker = interval(FETCH_FREQ_IGNITION);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = ticker.tick() => (),
            _ = fetch_now_rx.recv() => {
                ticker.reset();
            }
        }

        let results = match mgs_client.ignition_list().await {
            Ok(response) => response.into_inner(),
            Err(err) => {
                warn!(
                    log, "Failed to get ignition state from MGS";
                    "err" => %err,
                );
                // Report the failure to the manager (mirroring the per-SP
                // state-fetch error path) instead of only logging it.
                let failure = Err(MgsFetchError::new(&err));
                if tx.send(failure).await.is_err() {
                    warn!(
                        log,
                        "Receiver for ignition state-fetching task is gone"
                    );
                    break;
                }
                continue;
            }
        };

        let mut sps = BTreeMap::new();
        let mgs_received = Instant::now();
        for result in results {
            sps.insert(result.id, result.details);
        }

        let emit = Ok(FetchedIgnitionState { sps, mgs_received });

        // If our receiver is gone, we'll exit - there's no one left for
        // us to send results to!
        if tx.send(emit).await.is_err() {
            warn!(log, "Receiver for ignition state-fetching task is gone");
            break;
        }
    }
}

/// The result of polling a single SP for its inventory.
pub(super) enum SpFetchResult {
    /// The SP's state was fetched successfully.
    ///
    /// There may still be partial failures here, because the follow-up
    /// sub-fetches (for SP components and cabooses) that run after a successful
    /// `sp_get` each record their own outcome as a [`Fetched`] field on the
    /// returned data rather than failing the whole result.
    Data(
        // Boxed because `FetchedSpData` is large relative to the error variant.
        Box<FetchedSpData>,
    ),

    /// The SP state fetch failed.
    StateFetchFailed(MgsFetchError),
}

/// An error that occurred while fetching a single piece of data from MGS.
///
/// This is derived from a `gateway_client::Error`, but we don't store that
/// persistently for two reasons:
///
/// * `gateway_client::Error` is not `Clone`. This is not a large problem
///   since we could `Arc` it. However...
/// * One of the variants holds an unread response body, and we don't want to
///   hold on to an open connection persistently.
#[derive(Clone, Debug)]
pub(crate) struct MgsFetchError {
    pub message: String,
    pub observed_at: Instant,
}

impl MgsFetchError {
    fn new<E: std::fmt::Debug>(err: &gateway_client::Error<E>) -> Self {
        Self {
            // Use progenitor's alternate error formatter, which walks the error
            // chain. `InlineErrorChain` would double-print the first cause here
            // due to the way progenitor's error `Display` works. See the note
            // in `http_helpers::ba_lockstep_error_to_http`.
            message: format!("{err:#}"),
            observed_at: Instant::now(),
        }
    }
}

/// The most recent state fetched for a single SP, minus its identifier.
#[derive(Clone, Debug)]
pub(crate) struct FetchedSpData {
    pub(crate) state: SpState,
    pub(crate) components: Fetched<Vec<SpComponentInfo>>,
    pub(crate) caboose_active: Fetched<SpComponentCaboose>,
    pub(crate) caboose_inactive: Fetched<SpComponentCaboose>,
    pub(crate) rot: RotFetch,
    pub(crate) mgs_received: Instant,
}

/// The outcome of the most recent attempt to fetch one piece of SP data.
#[derive(Clone, Debug)]
pub(crate) enum Fetched<T> {
    /// Not attempted yet, or invalidated by an SP state or ignition change.
    NotRead,
    /// The most recent attempt failed.
    Error(MgsFetchError),
    /// The most recent attempt succeeded.
    Read(T),
}

impl<T: Clone> Fetched<T> {
    fn is_read(&self) -> bool {
        match self {
            Fetched::Read(_) => true,
            Fetched::NotRead | Fetched::Error(_) => false,
        }
    }

    /// Project to the frozen wire representation, which cannot express the
    /// difference between "not read" and "failed".
    pub(super) fn to_option(&self) -> Option<T> {
        match self {
            Fetched::Read(value) => Some(value.clone()),
            Fetched::NotRead | Fetched::Error(_) => None,
        }
    }
}

/// The most recent RoT information for an SP.
///
/// Unlike the other sub-items, the RoT has no separate "not read" state: the
/// SP's `sp_get` response always carries an `SpState.rot`, so the only states
/// are either that the SP cannot reach its RoT or a successful read.
#[derive(Clone, Debug)]
pub(crate) enum RotFetch {
    /// The SP reported it cannot talk to its RoT (from `SpState.rot`).
    CommunicationFailed {
        message: String,
    },
    Read(Box<RotData>),
}

impl RotFetch {
    fn is_read(&self) -> bool {
        match self {
            RotFetch::Read(_) => true,
            RotFetch::CommunicationFailed { .. } => false,
        }
    }

    /// Project to the frozen `RotInventory` wire type. A communication failure
    /// becomes `None`.
    pub(super) fn to_rot_inventory(&self) -> Option<RotInventory> {
        match self {
            RotFetch::CommunicationFailed { .. } => None,
            RotFetch::Read(data) => Some(RotInventory {
                active: data.active,
                caboose_a: data.caboose_a.to_option(),
                caboose_b: data.caboose_b.to_option(),
                caboose_stage0: data.stage0.to_option_option(),
                caboose_stage0next: data.stage0next.to_option_option(),
            }),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RotData {
    pub active: RotSlot,
    pub caboose_a: Fetched<SpComponentCaboose>,
    pub caboose_b: Fetched<SpComponentCaboose>,
    pub stage0: Stage0Fetch,
    pub stage0next: Stage0Fetch,
    /// Image validity as reported by the RoT, if this RoT version reports it.
    pub image_errors: Option<RotImageErrors>,
}

/// Per-slot image validity as reported by an RoT that supports reporting them.
#[derive(Clone, Debug)]
pub(crate) struct RotImageErrors {
    pub slot_a: Option<RotImageError>,
    pub slot_b: Option<RotImageError>,
    pub stage0: Option<RotImageError>,
    pub stage0next: Option<RotImageError>,
}

/// A stage0 (or stage0next) bootloader caboose.
#[derive(Clone, Debug)]
pub(crate) enum Stage0Fetch {
    /// This RoT version (V2) does not report stage0 bootloader cabooses.
    Unsupported,
    Supported(Fetched<SpComponentCaboose>),
}

impl Stage0Fetch {
    /// Project to the frozen wire representation. The outer `Option`
    /// distinguishes "this RoT version has no stage0" (`None`) from "stage0
    /// exists"; the inner `Option` is the fetch outcome.
    pub(super) fn to_option_option(
        &self,
    ) -> Option<Option<SpComponentCaboose>> {
        match self {
            Stage0Fetch::Unsupported => None,
            Stage0Fetch::Supported(fetched) => Some(fetched.to_option()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IgnitionPresence {
    Present,
    Absent,
}

impl IgnitionPresence {
    fn fetch_frequency(self) -> Duration {
        match self {
            IgnitionPresence::Present => FETCH_FREQ_PRESENT_SP,
            IgnitionPresence::Absent => FETCH_FREQ_MISSING_SP,
        }
    }
}

pub(super) struct SpStateFetcher {
    task: task::JoinHandle<()>,
    ignition_presence_tx: watch::Sender<Option<IgnitionPresence>>,
    fetch_now_tx: mpsc::Sender<()>,
}

impl Drop for SpStateFetcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl SpStateFetcher {
    /// Spawn a task responsible for fetching state for a single SP from MGS.
    ///
    /// Returns a handle for interacting with the task and a stream that emits
    /// fetched data.
    pub(super) fn spawn(
        id: SpIdentifier,
        mgs_client: gateway_client::Client,
        log: Logger,
    ) -> (Self, ReceiverStream<SpFetchResult>) {
        // We only want one outstanding request at a time; if our consumer is
        // behind, we don't need to request new state MGS until they can handle
        // our results.
        let (data_tx, data_rx) = mpsc::channel(1);

        // "Fetch immediately" also only needs a channel depth of 1: if there is
        // already a message in this channel, we're already trying to fetch
        // ASAP.
        let (fetch_now_tx, fetch_now_rx) = mpsc::channel(1);

        let (ignition_presence_tx, ignition_presence_rx) = watch::channel(None);

        let task = tokio::spawn(sp_fetching_task(
            id,
            data_tx,
            fetch_now_rx,
            ignition_presence_rx,
            mgs_client,
            log,
        ));

        (
            Self { task, ignition_presence_tx, fetch_now_tx },
            ReceiverStream::new(data_rx),
        )
    }

    pub(super) fn set_ignition_presence(&self, presence: IgnitionPresence) {
        // `tokio::watch::Sender` doesn't check for equality: only send an
        // update if this presence is actually different.
        if *self.ignition_presence_tx.borrow() != Some(presence) {
            match self.ignition_presence_tx.send(Some(presence)) {
                Ok(()) => (),
                Err(_) => panic!("SP state-fetching task panicked"),
            }
        }
    }

    pub(super) fn fetch_now(&self) {
        match self.fetch_now_tx.try_send(()) {
            // If we succeeded or there's already a "fetch now" request sitting
            // in the channel, we're done.
            Ok(()) | Err(mpsc::error::TrySendError::Full(())) => (),
            // If the channel is closed, that means our task has panicked -
            // propogate that panic.
            Err(mpsc::error::TrySendError::Closed(())) => {
                panic!("SP state-fetching task panicked")
            }
        }
    }
}

async fn sp_fetching_task(
    id: SpIdentifier,
    tx: mpsc::Sender<SpFetchResult>,
    mut fetch_now: mpsc::Receiver<()>,
    mut ignition_presence: watch::Receiver<Option<IgnitionPresence>>,
    mgs_client: gateway_client::Client,
    log: Logger,
) {
    let mut ticker = interval(
        ignition_presence
            .borrow()
            .map_or(FETCH_FREQ_PRESENT_SP, IgnitionPresence::fetch_frequency),
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut prev_state = None;
    let mut components = Fetched::NotRead;
    let mut caboose_active = Fetched::NotRead;
    let mut caboose_inactive = Fetched::NotRead;
    // `None` means the RoT cache has not been built yet (never populated, or
    // reset by an ignition change).
    let mut rot = None;

    loop {
        tokio::select! {
            _ = ticker.tick() => (),
            _ = fetch_now.recv() => {
                ticker.reset();
            }
            _ = ignition_presence.changed() => {
                // When our ignition state changes, clear out all cached data
                // and recreate `ticker`.
                prev_state = None;
                components = Fetched::NotRead;
                caboose_active = Fetched::NotRead;
                caboose_inactive = Fetched::NotRead;
                rot = None;

                ticker = interval(
                    ignition_presence
                        .borrow()
                        .map_or(
                            FETCH_FREQ_PRESENT_SP,
                            IgnitionPresence::fetch_frequency,
                        ),
                );
                ticker.set_missed_tick_behavior(
                    tokio::time::MissedTickBehavior::Delay);
                ticker.reset();
            }
        }

        let state = match mgs_client.sp_get(&id.typ, id.slot).await {
            Ok(response) => response.into_inner(),
            Err(err) => {
                warn!(
                    log, "Failed to get state for SP";
                    "sp" => ?id,
                    "err" => %err,
                );
                let failure =
                    SpFetchResult::StateFetchFailed(MgsFetchError::new(&err));
                if tx.send(failure).await.is_err() {
                    warn!(
                        log, "Receiver for SP state-fetching task is gone";
                        "sp" => ?id,
                    );
                    break;
                }
                continue;
            }
        };
        let mut mgs_received = Instant::now();

        // Rebuild the RoT cache when it has not yet resolved to `RotData` (never
        // built, or last resolved to a communication failure) or the state
        // changed. This mirrors the old `rot.is_none() || prev_state != state`
        // condition, since a communication failure used to reset `rot` to
        // `None`.
        if !rot.as_ref().is_some_and(RotFetch::is_read)
            || prev_state.as_ref() != Some(&state)
        {
            match &state.rot {
                RotState::V2 { active, .. } => {
                    rot = Some(RotFetch::Read(Box::new(RotData {
                        active: *active,
                        caboose_a: Fetched::NotRead,
                        caboose_b: Fetched::NotRead,
                        stage0: Stage0Fetch::Unsupported,
                        stage0next: Stage0Fetch::Unsupported,
                        image_errors: None,
                    })));
                }
                RotState::V3 {
                    active,
                    slot_a_error,
                    slot_b_error,
                    stage0_error,
                    stage0next_error,
                    ..
                } => {
                    rot = Some(RotFetch::Read(Box::new(RotData {
                        active: *active,
                        caboose_a: Fetched::NotRead,
                        caboose_b: Fetched::NotRead,
                        stage0: Stage0Fetch::Supported(Fetched::NotRead),
                        stage0next: Stage0Fetch::Supported(Fetched::NotRead),
                        image_errors: Some(RotImageErrors {
                            slot_a: *slot_a_error,
                            slot_b: *slot_b_error,
                            stage0: *stage0_error,
                            stage0next: *stage0next_error,
                        }),
                    })));
                }
                RotState::CommunicationFailed { message } => {
                    warn!(
                        log, "Failed to get RoT state from SP";
                        "message" => message,
                    );
                    rot = Some(RotFetch::CommunicationFailed {
                        message: message.clone(),
                    });
                }
            }
        }

        // For each of our cached items that require additional MGS requests (SP
        // components, SP caboose, RoT caboose), only fetch them if either our
        // state has changed or we previously failed to fetch them after such a
        // state change.

        if prev_state.as_ref() != Some(&state) || !components.is_read() {
            components =
                match mgs_client.sp_component_list(&id.typ, id.slot).await {
                    Ok(response) => {
                        mgs_received = Instant::now();
                        Fetched::Read(response.into_inner().components)
                    }
                    Err(err) => {
                        warn!(
                            log, "Failed to get component list for sp";
                            "sp" => ?id,
                            "err" => %err,
                        );
                        Fetched::Error(MgsFetchError::new(&err))
                    }
                };
        }

        if prev_state.as_ref() != Some(&state) || !caboose_active.is_read() {
            caboose_active = match mgs_client
                .sp_component_caboose_get(
                    &id.typ,
                    id.slot,
                    SpComponent::SP_ITSELF.const_as_str(),
                    0,
                )
                .await
            {
                Ok(response) => {
                    mgs_received = Instant::now();
                    Fetched::Read(response.into_inner())
                }
                Err(err) => {
                    warn!(
                        log, "Failed to get caboose for sp (active slot)";
                        "sp" => ?id,
                        "err" => %err,
                    );
                    Fetched::Error(MgsFetchError::new(&err))
                }
            };
        }

        if prev_state.as_ref() != Some(&state) || !caboose_inactive.is_read() {
            caboose_inactive = match mgs_client
                .sp_component_caboose_get(
                    &id.typ,
                    id.slot,
                    SpComponent::SP_ITSELF.const_as_str(),
                    1,
                )
                .await
            {
                Ok(response) => {
                    mgs_received = Instant::now();
                    Fetched::Read(response.into_inner())
                }
                Err(err) => {
                    warn!(
                        log, "Failed to get caboose for sp (inactive slot)";
                        "sp" => ?id,
                        "err" => %err,
                    );
                    Fetched::Error(MgsFetchError::new(&err))
                }
            };
        }

        if let Some(RotFetch::Read(rot)) = rot.as_mut() {
            if prev_state.as_ref() != Some(&state) || !rot.caboose_a.is_read() {
                rot.caboose_a = match mgs_client
                    .sp_component_caboose_get(
                        &id.typ,
                        id.slot,
                        SpComponent::ROT.const_as_str(),
                        0,
                    )
                    .await
                {
                    Ok(response) => {
                        mgs_received = Instant::now();
                        Fetched::Read(response.into_inner())
                    }
                    Err(err) => {
                        warn!(
                            log, "Failed to get RoT caboose (slot A) for sp";
                            "sp" => ?id,
                            "err" => %err,
                        );
                        Fetched::Error(MgsFetchError::new(&err))
                    }
                };
            }

            if prev_state.as_ref() != Some(&state) || !rot.caboose_b.is_read() {
                rot.caboose_b = match mgs_client
                    .sp_component_caboose_get(
                        &id.typ,
                        id.slot,
                        SpComponent::ROT.const_as_str(),
                        1,
                    )
                    .await
                {
                    Ok(response) => {
                        mgs_received = Instant::now();
                        Fetched::Read(response.into_inner())
                    }
                    Err(err) => {
                        warn!(
                            log, "Failed to get RoT caboose (slot B) for sp";
                            "sp" => ?id,
                            "err" => %err,
                        );
                        Fetched::Error(MgsFetchError::new(&err))
                    }
                };
            }

            if let Stage0Fetch::Supported(caboose_stage0) = &mut rot.stage0 {
                if prev_state.as_ref() != Some(&state)
                    || !caboose_stage0.is_read()
                {
                    *caboose_stage0 = match mgs_client
                        .sp_component_caboose_get(
                            &id.typ,
                            id.slot,
                            SpComponent::STAGE0.const_as_str(),
                            0,
                        )
                        .await
                    {
                        Ok(response) => {
                            mgs_received = Instant::now();
                            Fetched::Read(response.into_inner())
                        }
                        Err(err) => {
                            warn!(
                                log, "Failed to get RoT caboose (stage0) for sp";
                                "sp" => ?id,
                                "err" => %err,
                            );
                            Fetched::Error(MgsFetchError::new(&err))
                        }
                    };
                }
            }

            if let Stage0Fetch::Supported(caboose_stage0next) =
                &mut rot.stage0next
            {
                if prev_state.as_ref() != Some(&state)
                    || !caboose_stage0next.is_read()
                {
                    *caboose_stage0next = match mgs_client
                        .sp_component_caboose_get(
                            &id.typ,
                            id.slot,
                            SpComponent::STAGE0.const_as_str(),
                            1,
                        )
                        .await
                    {
                        Ok(response) => {
                            mgs_received = Instant::now();
                            Fetched::Read(response.into_inner())
                        }
                        Err(err) => {
                            warn!(
                                log, "Failed to get RoT caboose (stage0next) for sp";
                                "sp" => ?id,
                                "err" => %err,
                            );
                            Fetched::Error(MgsFetchError::new(&err))
                        }
                    };
                }
            }
        }

        // The RoT rebuild step above always leaves `rot` populated: it runs
        // whenever `rot` is not already `Some(RotFetch::Read(_))`, and every
        // arm assigns `Some(..)`.
        let rot = rot
            .clone()
            .expect("RoT cache is populated by the rebuild step above");

        prev_state = Some(state.clone());

        let emit = SpFetchResult::Data(Box::new(FetchedSpData {
            state,
            components: components.clone(),
            caboose_active: caboose_active.clone(),
            caboose_inactive: caboose_inactive.clone(),
            rot,
            mgs_received,
        }));

        // If our receiver is gone, we'll exit - there's no one left for
        // us to send results to!
        if tx.send(emit).await.is_err() {
            warn!(
                log, "Receiver for SP state-fetching task is gone";
                "sp" => ?id,
            );
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_client::types::SpComponentList;
    use gateway_types::component::PowerState;
    use gateway_types::component::SpType;
    use httpmock::Method::GET;
    use httpmock::MockServer;
    use omicron_test_utils::dev::test_setup_log;
    use tokio_stream::StreamExt;

    fn sp_state() -> SpState {
        SpState {
            serial_number: "fake-serial".to_string(),
            model: "fake-model".to_string(),
            revision: 0,
            hubris_archive_id: "fake-archive-id".to_string(),
            base_mac_address: [0; 6],
            power_state: PowerState::A0,
            rot: RotState::V3 {
                active: RotSlot::A,
                persistent_boot_preference: RotSlot::A,
                pending_persistent_boot_preference: None,
                transient_boot_preference: None,
                slot_a_fwid: "a".repeat(64),
                slot_b_fwid: "b".repeat(64),
                stage0_fwid: "c".repeat(64),
                stage0next_fwid: "d".repeat(64),
                slot_a_error: None,
                slot_b_error: None,
                stage0_error: None,
                stage0next_error: None,
            },
        }
    }

    fn caboose() -> SpComponentCaboose {
        SpComponentCaboose {
            git_commit: "fake-commit".to_string(),
            board: "fake-board".to_string(),
            name: "fake-name".to_string(),
            version: "fake-version".to_string(),
            sign: None,
            epoch: None,
        }
    }

    /// Answers a request with `body` as JSON.
    fn respond<T: serde::Serialize>(then: httpmock::Then, body: &T) {
        then.status(200)
            .header("content-type", "application/json")
            .body(serde_json::to_string(body).unwrap());
    }

    /// Waits for the task to finish a poll, and checks that the poll read the
    /// SP's state, component list, and SP cabooses.
    async fn expect_poll_result(results: &mut ReceiverStream<SpFetchResult>) {
        let result =
            tokio::time::timeout(Duration::from_secs(30), results.next())
                .await
                .expect("the task sends a result for each poll")
                .expect("the task is still running");
        let SpFetchResult::Data(data) = result else {
            panic!("the poll did not fetch the SP's state");
        };
        assert!(data.components.is_read());
        assert!(data.caboose_active.is_read());
        assert!(data.caboose_inactive.is_read());
    }

    /// When an SP's state is the same on two polls, the second poll reads the
    /// state from MGS and does not read the component list or the cabooses
    /// again.
    #[tokio::test]
    async fn unchanged_sp_state_is_not_refetched() {
        let logctx = test_setup_log("unchanged_sp_state_is_not_refetched");
        let mgs = MockServer::start_async().await;

        let state = mgs
            .mock_async(|when, then| {
                when.method(GET).path("/sp/sled/0");
                respond(then, &sp_state());
            })
            .await;
        let components = mgs
            .mock_async(|when, then| {
                when.method(GET).path("/sp/sled/0/component");
                let list = SpComponentList { components: Vec::new() };
                respond(then, &list);
            })
            .await;
        // One mock for each component. The task reads two slots of each.
        let mut cabooses = Vec::new();
        for component in
            [SpComponent::SP_ITSELF, SpComponent::ROT, SpComponent::STAGE0]
        {
            let component = component.const_as_str().to_string();
            let mock = mgs
                .mock_async(|when, then| {
                    when.method(GET).path(format!(
                        "/sp/sled/0/component/{component}/caboose"
                    ));
                    respond(then, &caboose());
                })
                .await;
            cabooses.push((component, mock));
        }

        let client =
            gateway_client::Client::new(&mgs.base_url(), logctx.log.clone())
                .expect("the MGS client is built");
        let id = SpIdentifier { typ: SpType::Sled, slot: 0 };
        let (fetcher, mut results) =
            SpStateFetcher::spawn(id, client, logctx.log.clone());

        // The task polls once when it starts. `fetch_now` makes it poll again
        // without waiting for its interval.
        expect_poll_result(&mut results).await;
        fetcher.fetch_now();
        expect_poll_result(&mut results).await;

        assert_eq!(state.calls_async().await, 2);
        assert_eq!(components.calls_async().await, 1);
        for (component, mock) in &cabooses {
            assert_eq!(
                mock.calls_async().await,
                2,
                "caboose reads for {component}"
            );
        }

        logctx.cleanup_successful();
    }
}
