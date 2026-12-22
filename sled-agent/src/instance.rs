// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! API for controlling a single instance.

use crate::common::instance::{
    InstanceStates, ObservedPropolisState, PublishedVmmState,
};
use crate::instance_manager::{
    Error as ManagerError, InstanceManagerServices, InstanceTicket,
};
use crate::metrics::MetricsRequestQueue;
use crate::nexus::NexusClient;
use crate::profile::*;

use omicron_common::http_client::internal_http_client_builder;

use chrono::Utc;
use iddqd::IdOrdMap;
use iddqd::id_ord_map::Entry;
use illumos_utils::dladm::Etherstub;
use illumos_utils::link::VnicAllocator;
use illumos_utils::opte::{
    DhcpCfg, EnsureAttachedSubnetResult, PortCreateParams, PortManager,
    cidr_to_net, net_to_cidr,
};
use illumos_utils::running_zone::{RunningZone, ZoneBuilderFactory};
use illumos_utils::zone::PROPOLIS_ZONE_PREFIX;
use omicron_common::api::internal::shared::{
    DelegatedZvol, DhcpConfig, SledIdentifiers,
};
use omicron_common::backoff;
use omicron_common::backoff::BackoffError;
use omicron_common::zpool_name::ZpoolName;
use omicron_otel::opentelemetry::Context;
use omicron_otel::opentelemetry::trace::FutureExt;
use omicron_otel::trace_step;
use omicron_uuid_kinds::{
    GenericUuid, InstanceUuid, OmicronZoneUuid, PropolisUuid,
};
use oxnet::IpNet;
use propolis_api_types::instance::ErrorCode as PropolisErrorCode;
use propolis_client::Client as PropolisClient;
use propolis_client::instance_spec::{Component, SpecKey};
use rand::SeedableRng;
use rand::prelude::IteratorRandom;
use sled_agent_config_reconciler::AvailableDatasetsReceiver;
use sled_agent_config_reconciler::CurrentlyManagedZpoolsReceiver;
use sled_agent_config_reconciler::FormerZoneRootArchiver;
use sled_agent_resolvable_files::ramdisk_file_source;
use sled_agent_types::attached_subnet::{AttachedSubnet, AttachedSubnets};
use sled_agent_types::instance::*;
use sled_agent_types::inventory::NetworkInterface;
use slog::Logger;
use slog_error_chain::InlineErrorChain;
use std::convert::Infallible;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{SetOnce, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

// The depth of the request queue for the instance.
const QUEUE_SIZE: usize = 32;

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error(transparent)]
    WaitForService(#[from] illumos_utils::svc::WaitForServiceError),

    #[error("Propolis HTTP server did not start within {0:?}")]
    PropolisHttpServerTimeout(Duration),

    #[error("Failed to create VNIC")]
    VnicCreation(#[from] illumos_utils::dladm::CreateVnicError),

    #[error("Failure from Propolis Client")]
    Propolis(#[from] PropolisClientError),

    // TODO: Remove this error; prefer to retry notifications.
    #[error("Notifying Nexus failed")]
    Notification(#[source] nexus_client::Error<nexus_client::types::Error>),

    // TODO: This error type could become more specific
    #[error("Error performing a state transition")]
    Transition(#[source] omicron_common::api::external::Error),

    // TODO: Add more specific errors
    #[error("Failure during migration")]
    Migration(#[source] anyhow::Error),

    #[error("requested NIC {0} has no virtio network backend in Propolis spec")]
    NicNotInPropolisSpec(Uuid),

    #[error(transparent)]
    ZoneCommand(#[from] illumos_utils::running_zone::RunCommandError),

    #[error(transparent)]
    ZoneBoot(#[from] illumos_utils::running_zone::BootError),

    #[error(transparent)]
    ZoneEnsureAddress(#[from] illumos_utils::running_zone::EnsureAddressError),

    #[error(transparent)]
    ZoneInstall(#[from] illumos_utils::running_zone::InstallZoneError),

    #[error("serde_json failure")]
    SerdeJsonError(#[from] serde_json::Error),

    #[error(transparent)]
    Opte(#[from] illumos_utils::opte::Error),

    /// Issued by `impl TryFrom<&[u8]> for oxide_vpc::api::DomainName`
    #[error("Invalid hostname: {0}")]
    InvalidHostname(&'static str),

    #[error("Error resolving DNS name")]
    ResolveError(#[from] internal_dns_resolver::ResolveError),

    #[error("Propolis job with ID {0} is registered but not running")]
    VmNotRunning(PropolisUuid),

    #[error("Propolis job with ID {0} already registered")]
    PropolisAlreadyRegistered(PropolisUuid),

    #[error("No U.2 devices found")]
    U2NotFound,

    #[error("I/O error")]
    Io(#[from] std::io::Error),

    #[error("Failed to send request to Instance: Channel closed")]
    FailedSendChannelClosed,

    #[error(
        "Failed to send request to Instance: channel at capacity \
         ({QUEUE_SIZE})"
    )]
    FailedSendChannelFull,

    #[error(
        "Failed to send request from Instance Runner: Client Channel closed"
    )]
    FailedSendClientClosed,

    #[error("Instance dropped our request")]
    RequestDropped(#[from] oneshot::error::RecvError),

    #[error("Instance is terminating")]
    Terminating,

    #[error("The IP subnet {0} is already attached")]
    SubnetAlreadyAttached(IpNet),
}

type PropolisClientError =
    propolis_client::Error<propolis_client::types::Error>;

// Issues read-only, idempotent HTTP requests at propolis until it responds with
// an acknowledgement. This provides a hacky mechanism to "wait until the HTTP
// server is serving requests".
//
// TODO: Plausibly we could use SMF to accomplish this goal in a less hacky way.
async fn wait_for_http_server(
    log: &Logger,
    client: &PropolisClient,
) -> Result<(), Error> {
    // Ten minutes seems like a *really* long time for Propolis to start its
    // HTTP server, but let's try to err on the side of not giving up on a
    // server that has a reasonable chance of starting.
    const TIMEOUT: Duration = Duration::from_mins(10);

    let log_notification_failure = |error: anyhow::Error, requests, elapsed| {
        // Don't start spamming the log until we've waited a reasonable amount
        // of time first.
        const DONT_FREAK_OUT_FOR: Duration = Duration::from_mins(1);
        let error = InlineErrorChain::new(&*error);
        if elapsed <= DONT_FREAK_OUT_FOR {
            debug!(
                log,
                "propolis HTTP server has not yet accepted a request after \
                 {elapsed:?}, will retry...";
                error,
                "requests_sent" => requests,
            )
        } else {
            warn!(
                log,
                "propolis HTTP server has still not yet accepted a request \
                 after {elapsed:?}, will continue retrying...";
                error,
                "requests_sent" => requests,
            );
        }
    };

    backoff::retry_notify_ext(
        backoff::retry_policy_local_timeout(TIMEOUT),
        || async {
            // This request is nonsensical - we don't expect an instance to
            // exist - but getting a response that isn't a connection-based
            // error informs us the HTTP server is alive.
            let request = client.instance_get().send();
            // Note that we wrap the request to Propolis in its own timeout
            // here, because the client we construct in `setup_propolis_zone`
            // uses a `reqwest` client builder without a per-request timeout (so
            // that the HTTP long-polling in the `instance_state_monitor`
            // endpoint can work correctly). That means that if propolis simply
            // never responds to our request here without closing the
            // connection, we can potentially wait forever, despite the retry
            // policy's timeout (which does not cancel the operation future
            // itself). Thus, we add another TIMEOUT to the timeout so you can
            // timeout while you timeout.
            match tokio::time::timeout(TIMEOUT, request).await {
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(value)) => {
                    if value.status().is_some() {
                        // This means the propolis server responded to our
                        // request, instead of a connection error.
                        return Ok(());
                    }
                    return Err(backoff::BackoffError::transient(
                        anyhow::anyhow!(value),
                    ));
                }
                Err(timed_out) => {
                    // Well, that's kinda wild, but let's bail identically here
                    // and let it go through the same logging code.
                    return Err(backoff::BackoffError::transient(
                        anyhow::anyhow!(
                            "a single request to propolis did not complete \
                             within {TIMEOUT:?}: {timed_out:?}"
                        ),
                    ));
                }
            }
        },
        log_notification_failure,
    )
    .await
    .map_err(|_| Error::PropolisHttpServerTimeout(TIMEOUT))
}

fn service_name() -> &'static str {
    "svc:/system/illumos/propolis-server"
}

fn fmri_name() -> String {
    format!("{}:default", service_name())
}

/// Return the expected name of a Propolis zone managing an instance with the
/// provided ID.
pub fn propolis_zone_name(id: &PropolisUuid) -> String {
    format!("{}{}", PROPOLIS_ZONE_PREFIX, id)
}

// State associated with a running instance.
struct RunningState {
    // Connection to Propolis.
    client: Arc<PropolisClient>,
    // Handle to the zone.
    running_zone: RunningZone,
    // Handle to the zpool monitor task, so that it is aborted once the zone
    // no longer exists.
    _zpool_monitor_handle: AbortOnDropHandle<()>,
}

// Requests that can be made of instances
#[derive(strum::Display)]
enum InstanceRequest {
    CurrentState {
        tx: oneshot::Sender<Result<SledVmmState, ManagerError>>,
    },
    PutState {
        state: VmmStateRequested,
        trace_context: Context,
        tx: oneshot::Sender<Result<VmmPutStateResponse, ManagerError>>,
    },
    IssueSnapshotRequest {
        disk_id: Uuid,
        snapshot_id: Uuid,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    AddExternalIp {
        ip: InstanceExternalIpBody,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    DeleteExternalIp {
        ip: InstanceExternalIpBody,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    RefreshExternalIps {
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    JoinMulticastGroup {
        membership: InstanceMulticastMembership,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    LeaveMulticastGroup {
        membership: InstanceMulticastMembership,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    #[allow(dead_code)]
    RefreshMulticastGroups {
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    SetAttachedSubnets {
        subnets: AttachedSubnets,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    ClearAttachedSubnets {
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    AttachSubnet {
        subnet: AttachedSubnet,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
    DetachSubnet {
        subnet: IpNet,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    },
}

impl InstanceRequest {
    /// Handle an error returned by [`mpsc::Sender::try_send`] when attempting
    /// to send a request to the instance.
    ///
    /// This is a bit complex: the returned [`mpsc::error::TrySendError`] will
    /// contain the [`InstanceRequest`] we were trying to send, and thus the
    /// [`oneshot::Sender`] for that request's response. This function handles
    /// the `TrySendError` by inspecting the error to determine whether the
    /// channel has closed or is full, constructing the relevant [`Error`], and
    /// extracting the response oneshot channel from the request, and then
    /// sending back the error over that channel.
    ///
    /// If sending the error back to the client fails, this function returns an
    /// error, so that the client having given up can be logged; otherwise, it returns `Ok(())`.
    fn fail_try_send(
        err: mpsc::error::TrySendError<Self>,
    ) -> Result<(), Error> {
        let (error, this) = match err {
            mpsc::error::TrySendError::Closed(this) => {
                (Error::FailedSendChannelClosed, this)
            }
            mpsc::error::TrySendError::Full(this) => {
                (Error::FailedSendChannelFull, this)
            }
        };

        match this {
            Self::CurrentState { tx } => tx
                .send(Err(error.into()))
                .map_err(|_| Error::FailedSendClientClosed),
            Self::PutState { tx, .. } => tx
                .send(Err(error.into()))
                .map_err(|_| Error::FailedSendClientClosed),
            Self::IssueSnapshotRequest { tx, .. }
            | Self::AddExternalIp { tx, .. }
            | Self::DeleteExternalIp { tx, .. }
            | Self::RefreshExternalIps { tx }
            | Self::JoinMulticastGroup { tx, .. }
            | Self::LeaveMulticastGroup { tx, .. }
            | Self::RefreshMulticastGroups { tx }
            | Self::SetAttachedSubnets { tx, .. }
            | Self::ClearAttachedSubnets { tx }
            | Self::AttachSubnet { tx, .. }
            | Self::DetachSubnet { tx, .. } => tx
                .send(Err(error.into()))
                .map_err(|_| Error::FailedSendClientClosed),
        }
    }
}

/// Identifies the component that's responsible for updating a specific VMM's
/// state.
///
/// Every VMM in the system has a database record (in Nexus) that contains the
/// VMM's current state. Nexus and Sled Agent work together to ensure that only
/// one entity in the system drives an individual VMM's state machine at once.
/// (If this weren't true, updates from multiple sources could race in ways that
/// produce invalid state transitions.) The general rules are:
///
/// - Nexus owns the state machines for newly-defined VMMs that it has not yet
///   asked to start.
/// - Once Nexus asks Sled Agent to start a VM in a Propolis instance, the
///   [`InstanceRunner`] takes over the state machine. The runner can change the
///   VM's state in response to updates from Propolis or other commands issued
///   to Sled Agent.
/// - Some Nexus commands (e.g., forcibly deregistering an instance from Sled
///   Agent) imply that Nexus also wants to reclaim responsibility for driving
///   the VMM state machine. For example, an unwinding instance start saga will
///   want the instance runner to exit without further updating the relevant
///   VMM's state machine (since this will be updated by saga unwind).
///
/// Each instance runner tracks who owns the state machine so that it can avoid
/// publishing unwanted state updates if Nexus reclaims control of a VMM's
/// state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VmmStateOwner {
    /// The [`InstanceRunner`] that manages the VMM is also responsible for
    /// updating its state.
    Runner,

    /// Nexus has indicated to this runner that it (Nexus) will drive future
    /// state changes to this VM.
    Nexus,
}

// A small task which tracks the state of the instance, by constantly querying
// the state of Propolis for updates.
//
// This task communicates with the "InstanceRunner" task to report status.
struct InstanceMonitorRunner {
    client: Arc<PropolisClient>,
    zone_name: String,
    tx_monitor: mpsc::Sender<InstanceMonitorMessage>,
    zones_api: Arc<dyn illumos_utils::zone::Api>,
    log: slog::Logger,
}

impl InstanceMonitorRunner {
    async fn run(self) -> Result<(), anyhow::Error> {
        let mut generation = 0;
        loop {
            let update = backoff::retry_notify(
                backoff::retry_policy_local(),
                || self.monitor(generation),
                |error, delay| {
                    warn!(
                        self.log,
                        "Failed to poll Propolis state";
                        "error" => %error,
                        "retry_in" => ?delay,
                        "generation" => generation,
                    );
                },
            )
            .await?;

            // Update the state generation for the next poll.
            if let InstanceMonitorUpdate::State(ref state) = update {
                generation = state.gen_ + 1;
            }

            // Now that we have the response from Propolis' HTTP server, we
            // forward that to the InstanceRunner.
            //
            // It will decide the new state, provide that info to Nexus,
            // and possibly identify if we should terminate.
            let (tx, rx) = oneshot::channel();
            self.tx_monitor.send(InstanceMonitorMessage { update, tx }).await?;

            if rx.await?.is_break() {
                return Ok(());
            }
        }
    }

    async fn monitor(
        &self,
        generation: u64,
    ) -> Result<InstanceMonitorUpdate, BackoffError<PropolisClientError>> {
        // State monitoring always returns the most recent state/gen pair
        // known to Propolis.
        let result = self
            .client
            .instance_state_monitor()
            .body(propolis_client::types::InstanceStateMonitorRequest {
                gen_: generation,
            })
            .send()
            .await;
        match result {
            Ok(response) => {
                let state = response.into_inner();

                Ok(InstanceMonitorUpdate::State(state))
            }
            // If the channel has closed, then there's nothing left for us to do
            // here. Go die.
            Err(e) if self.tx_monitor.is_closed() => {
                Err(BackoffError::permanent(e))
            }
            // If we couldn't communicate with propolis-server, let's make sure
            // the zone is still there...
            Err(e @ PropolisClientError::CommunicationError(_)) => {
                match self.zones_api.find(&self.zone_name).await {
                    Ok(None) => {
                        // Oh it's GONE!
                        info!(
                            self.log,
                            "Propolis zone is Way Gone!";
                            "zone" => %self.zone_name,
                        );
                        Ok(InstanceMonitorUpdate::ZoneGone)
                    }
                    Ok(Some(zone)) if zone.state() == zone::State::Running => {
                        warn!(
                            self.log,
                            "communication error checking up on Propolis, but \
                             the zone is still running...";
                            "error" => %e,
                            "zone" => %self.zone_name,
                        );
                        Err(BackoffError::transient(e))
                    }
                    Ok(Some(zone)) => {
                        info!(
                            self.log,
                            "Propolis zone is no longer running!";
                            "error" => %e,
                            "zone" => %self.zone_name,
                            "zone_state" => ?zone.state(),
                        );
                        Ok(InstanceMonitorUpdate::ZoneGone)
                    }
                    Err(zoneadm_error) => {
                        // If we couldn't figure out whether the zone is still
                        // running, just keep retrying
                        error!(
                            self.log,
                            "error checking if Propolis zone still exists after \
                             commuication error";
                            "error" => %zoneadm_error,
                            "zone" => %self.zone_name,
                        );
                        Err(BackoffError::transient(e))
                    }
                }
            }
            // Otherwise, was there a known error code from Propolis?
            Err(e) => propolis_error_code(&self.log, &e)
                // If we were able to parse a known error code, send it along to
                // the instance runner task.
                .map(InstanceMonitorUpdate::Error)
                // Otherwise, just keep trying until we see a good state or
                // known error code.
                .ok_or_else(|| BackoffError::transient(e)),
        }
    }
}

enum InstanceMonitorUpdate {
    State(propolis_client::types::InstanceStateMonitorResponse),
    ZoneGone,
    Error(PropolisErrorCode),
}

/// A message sent by an instance monitor to its runner.
struct InstanceMonitorMessage {
    /// The body of the instance monitor's message.
    update: InstanceMonitorUpdate,

    /// After handling an update, the instance runner uses this channel to tell
    /// the monitor whether to continue running.
    tx: oneshot::Sender<ControlFlow<()>>,
}

/// Released in 1984 and starring Arnold Schwarzenegger and Linda Hamilton, _The
/// Terminator_ is an American science fiction film used to request the forceful
/// termination of a Propolis zone. This is used by the `ensure_unregistered`
/// API request, and by the [`zpool_monitor`] task in this module, to signal
/// that the [`InstanceRunner`] must immediately destroy the Propolis zone and
/// shut itself down, *without* first sending a request to gracefully stop the
/// VMM.
///
/// The termination signal is separate from the [`InstanceRunner`]'s normal
/// request channel, because termination must take priority over currently in
/// progress requests. This ensures the zone can always be torn down even if
/// Propolis (and in turn, the `InstanceRunner`) have gotten stuck while
/// handling a currently-in-flight request. This struct consists of two
/// [`tokio::sync::SetOnce`] channels, one of which communicates the termination
/// request to the [`InstanceRunner`], and the other of which signals whether
/// termination has completed. Using [`SetOnce`] ensures that once termination
/// has been requested, it remains requested forever, and (unlike a `mpsc`
/// channel!) there is no queue which can fill up and exert backpressure on
/// callers who all, fundamentally, are really just trying to communicate the
/// same bit of information: "it's time for you to stop".
///
/// Termination is requested by the [`Terminator::request_termination`] method,
/// which takes a [`VmmStateOwner`] that determines whether the termination
/// request came from Nexus or is internal to the sled-agent. The
/// [`VmmStateOwner`] from the *first* request to terminate will determine
/// whether a subsequent state update will be published to Nexus when the VMM
/// finishes shutting down.
///
/// Termination initiated by a Nexus HTTP request
/// [`Instance::request_termination`], whose callers receive an
/// `&Arc<Terminator>` which they may `clone` and await
/// [`Terminator::terminated`] to await the *completion* of the termination
/// sequence and receive the final [`SledVmmState`]. Callers which do not need
/// to await the completion of the termination sequence can simply choose not to
/// do this. The VMM will terminate regardless of whether or not this future is
/// awaited.
pub(crate) struct Terminator {
    // For logging.
    instance_id: InstanceUuid,
    propolis_id: PropolisUuid,
    /// Set when termination of the VMM is requested.
    signalled: SetOnce<VmmStateOwner>,
    /// Set with the final state of the VMM once termination has completed.
    completed: SetOnce<SledVmmState>,
}

impl Terminator {
    fn new(instance_id: InstanceUuid, propolis_id: PropolisUuid) -> Arc<Self> {
        Arc::new(Terminator {
            instance_id,
            propolis_id,
            signalled: SetOnce::new(),
            completed: SetOnce::new(),
        })
    }

    /// Wait for a request to terminate the VMM, returning the new
    /// [`VmmStateOwner`].
    ///
    /// ## Cancellation Safety
    ///
    /// This method is cancel-safe: once termination has been requested, it will
    /// always return a `VmmStateOwner`, even if a previous
    /// `termination_requested()` future was dropped. This allows us to
    /// `select!` over calls to this function in the [`InstanceRunner::run`]
    /// loop without missing a termination signal.
    async fn termination_requested(&self) -> VmmStateOwner {
        *(self.signalled.wait().await)
    }

    /// Wait for the completion of a request to terminate the VMM, returning the
    /// final [`SledVmmState`] published.
    ///
    /// If the VMM has not yet finished terminating, this function will wait
    /// until it has. Once the VMM has terminated, any time this function is
    /// called will return the final [`SledVmmState`].
    ///
    /// Awaiting this function is **not** necessary to ensure that the VMM will
    /// terminate. This function only waits for a signal that fires when the
    /// Propolis zone has been destroyed, and does *not* actually perform the
    /// work of shutting down the instance.
    ///
    /// ## Cancellation Safety
    ///
    /// This method is cancel-safe: once the VMM has completed termination, it
    /// will always return the final [`SledVmmState`].
    pub(crate) async fn terminated(self: Arc<Self>) -> SledVmmState {
        self.completed.wait().await.clone()
    }

    /// Request that this instance's Propolis be rudely terminated (if it has
    /// one). This signals to the [`InstanceRunner`] task that the instance
    /// should transition to the `Failed` state and the Propolis zone should be
    /// destroyed.
    ///
    /// Once this method returns, the termination signal has been sent
    /// successfully, and the `InstanceRunner` will begin the process of
    /// terminating the VMM. To await the *completion* of the termination
    /// sequence, the caller *may* clone and await [`Terminator::terminated()`].
    /// However, awaiting this future is *not* necessary to signal termination
    /// and the VMM will be terminated regardless of whether or not
    /// [`Terminator::terminated()`] is awaited.
    ///
    /// The provided [`VmmStateOwner`] determines whether or not the VMM's final
    /// state is published to Nexus, based on whether termination was requested
    /// *by* Nexus or triggered internally. The first call to this function
    /// determines the state owner for the termination request.
    fn request_termination(
        &self,
        log: &Logger,
        new_state_owner: VmmStateOwner,
    ) {
        if self.signalled.set(new_state_owner).is_err() {
            debug!(
                log,
                "Requested instance termination, but the instance is already \
                 terminating...";
                "instance_id" => %self.instance_id,
                "propolis_id" => %self.propolis_id,
            );
        } else {
            info!(
                log,
                "Requested instance termination";
                "instance_id" => %self.instance_id,
                "propolis_id" => %self.propolis_id,
                "new_state_owner" => ?new_state_owner,
            );
        }
    }
}

struct InstanceRunner {
    log: Logger,

    // Request channel on which most instance requests are made.
    rx: mpsc::Receiver<InstanceRequest>,

    // Request channel on which monitor requests are made.
    tx_monitor: mpsc::Sender<InstanceMonitorMessage>,
    rx_monitor: mpsc::Receiver<InstanceMonitorMessage>,
    monitor_handle: Option<tokio::task::JoinHandle<()>>,

    trace_context: Context,

    // Properties visible to Propolis
    properties: propolis_client::instance_spec::InstanceProperties,

    // The ID of the Propolis server (and zone) running this instance
    propolis_id: PropolisUuid,

    // The socket address of the Propolis server running this instance
    propolis_addr: SocketAddr,

    propolis_spec: VmmSpec,

    // NIC-related properties
    vnic_allocator: VnicAllocator<Etherstub>,

    // Reference to the port manager for creating OPTE ports when starting the
    // instance
    port_manager: PortManager,

    // Guest NIC and OPTE port information
    requested_nics: Vec<NetworkInterface>,
    external_ips: ExternalIpConfig,

    // Multicast groups to which this instance belongs.
    multicast_groups: Vec<InstanceMulticastMembership>,
    firewall_rules: Vec<ResolvedVpcFirewallRule>,
    dhcp_config: DhcpCfg,

    // Effective MTU for the primary NIC's OPTE port. `None` means use the OPTE
    // default (1500). Populated by Nexus based on jumbo-frame opt-in (fleet
    // flag AND instance bit).
    primary_nic_mtu: Option<u32>,

    // Internal State management
    state: InstanceStates,
    running_state: Option<RunningState>,

    // Connection to Nexus
    nexus_client: NexusClient,

    // Available datasets for choosing zone roots
    available_datasets_rx: AvailableDatasetsReceiver,

    // The set of zpools currently managed by this sled-agent. We must watch for
    // changes to the set of currently managed zpools, so that if this VMM's
    // root filesystem is on a zpool that is removed from the set, we can
    // terminate the propolis zone.
    currently_managed_zpools_rx: CurrentlyManagedZpoolsReceiver,

    // Used to create propolis zones
    zone_builder_factory: ZoneBuilderFactory,

    // Queue to notify the sled agent's metrics task about our VNICs.
    metrics_queue: MetricsRequestQueue,

    // Zvols to delegate to the Propolis zone
    delegated_zvols: Vec<DelegatedZvol>,

    // Subnets attached to this instance.
    attached_subnets: IdOrdMap<AttachedSubnet>,

    // Requests that the VMM terminate and publishes the result.
    terminator: Arc<Terminator>,

    // Used to archive the Propolis zone's root dataset when the VMM is
    // terminated.
    former_zone_root_archiver: FormerZoneRootArchiver,
}

fn classify_vmm_state_publish_error(
    err: nexus_client::Error<nexus_client::types::Error>,
) -> BackoffError<Error> {
    match &err {
        // A connection failure while reading an error response body would
        // surface as ResponseBodyError. Treating it as permanent would drop
        // this VMM state update (possibly the final Destroyed), so retry it
        // like CommunicationError.
        //
        // Note that ResponseBodyError doesn't carry a status, so a 4xx whose
        // body read fails is also retried. (This is harmless.)
        nexus_client::Error::CommunicationError(_)
        | nexus_client::Error::ResponseBodyError(_) => {
            BackoffError::transient(Error::Notification(err))
        }
        nexus_client::Error::InvalidRequest(_)
        | nexus_client::Error::InvalidResponsePayload(..)
        | nexus_client::Error::UnexpectedResponse(_)
        | nexus_client::Error::InvalidUpgrade(_)
        | nexus_client::Error::Custom(_) => {
            BackoffError::permanent(Error::Notification(err))
        }
        nexus_client::Error::ErrorResponse(response_value) => {
            let status = response_value.status();

            // TODO(#3238): The call to `cpapi_instance_put`
            // flattens some transient errors into 500
            // Internal Server Error, so this path must be
            // careful not to treat a "masked" transient
            // error as a permanent error. Treat explicit
            // client errors (like Not Found) as permanent,
            // but don't be too discerning with server
            // errors that may have been generated by
            // flattening.
            if status.is_server_error() {
                BackoffError::transient(Error::Notification(err))
            } else {
                BackoffError::permanent(Error::Notification(err))
            }
        }
    }
}

impl InstanceRunner {
    /// How long to wait for VMM shutdown to complete before forcefully
    /// terminating the zone. This is added to the stop request's ACPI
    /// shutdown timeout, if any.
    const STOP_GRACE_PERIOD: Duration = Duration::from_secs(60 * 10);

    #[expect(clippy::too_many_arguments)]
    fn new(
        log: Logger,
        id: InstanceUuid,
        propolis_id: PropolisUuid,
        state: InstanceInitialState,
        services: InstanceManagerServices,
        sled_identifiers: SledIdentifiers,
        metadata: InstanceMetadata,
        rx: mpsc::Receiver<InstanceRequest>,
        tx_monitor: mpsc::Sender<InstanceMonitorMessage>,
        rx_monitor: mpsc::Receiver<InstanceMonitorMessage>,
    ) -> Result<Self, Error> {
        let InstanceInitialState {
            vmm_spec,
            local_config,
            vmm_runtime,
            propolis_addr,
            migration_id,
        } = state;

        let InstanceManagerServices {
            nexus_client,
            vnic_allocator,
            port_manager,
            zone_builder_factory,
            metrics_queue,
            available_datasets_rx,
            currently_managed_zpools_rx,
            former_zone_root_archiver,
        } = services;

        let InstanceSledLocalConfig {
            hostname,
            nics,
            external_ips,
            attached_subnets,
            multicast_groups,
            firewall_rules,
            dhcp_config,
            delegated_zvols,
            primary_nic_mtu,
        } = local_config;
        let DhcpConfig { dns_servers, host_domain, search_domains } =
            dhcp_config;

        let mut dhcp_config = DhcpCfg {
            hostname: Some(
                hostname.as_str().parse().map_err(Error::InvalidHostname)?,
            ),
            host_domain: host_domain
                .map(|domain| domain.parse())
                .transpose()
                .map_err(Error::InvalidHostname)?,
            domain_search_list: search_domains
                .into_iter()
                .map(|domain| domain.parse())
                .collect::<Result<_, _>>()
                .map_err(Error::InvalidHostname)?,
            dns4_servers: Vec::new(),
            dns6_servers: Vec::new(),
        };
        for ip in dns_servers {
            match ip {
                IpAddr::V4(ip) => dhcp_config.dns4_servers.push(ip.into()),
                IpAddr::V6(ip) => dhcp_config.dns6_servers.push(ip.into()),
            }
        }

        // Construct the termination signal and response channel.
        let terminator = Terminator::new(id, propolis_id);

        let metadata = propolis_client::instance_spec::InstanceMetadata {
            project_id: metadata.project_id,
            silo_id: metadata.silo_id,
            sled_id: sled_identifiers.sled_id,
            sled_model: sled_identifiers.model,
            sled_revision: sled_identifiers.revision,
            sled_serial: sled_identifiers.serial,
        };

        Ok(Self {
            log,
            rx,
            tx_monitor,
            rx_monitor,
            monitor_handle: None,
            trace_context: Context::new(),
            properties: propolis_client::instance_spec::InstanceProperties {
                id: id.into_untyped_uuid(),
                name: hostname.to_string(),
                description: "Omicron-managed VM".to_string(),
                metadata,
            },
            propolis_spec: vmm_spec,
            propolis_id,
            propolis_addr,
            vnic_allocator,
            port_manager,
            requested_nics: nics,
            external_ips,
            multicast_groups,
            firewall_rules,
            dhcp_config,
            primary_nic_mtu,
            state: InstanceStates::new(vmm_runtime, migration_id),
            running_state: None,
            nexus_client,
            available_datasets_rx,
            zone_builder_factory,
            metrics_queue,
            delegated_zvols,
            attached_subnets,
            terminator,
            currently_managed_zpools_rx,
            former_zone_root_archiver,
        })
    }

    async fn run(mut self, mut ticket: InstanceTicket) {
        use InstanceRequest::*;

        // Clone the arc around the terminator so that we can await the
        // termination signal even while running an async function that mutably
        // borrows `self`, below.
        let terminator = self.terminator.clone();
        let mut state_owner = VmmStateOwner::Runner;

        // Timeout for stopping the instance gracefully before escalating to
        // forcibly destroying the zone.
        let mut force_stop_timer = UngracefulTermGraceTime::default();

        while !self.is_terminating() {
            tokio::select! {
                biased;

                // Handle messages from our own "Monitor the VMM" task.
                request = self.rx_monitor.recv() => {
                    self.handle_monitor_message(request).await;
                },

                // We are waiting for the VMM to stop, and the grace period has
                // elapsed without us hearing back from Propolis that it has
                // stopped the instance. Time to terminate it violently!
                //
                // Note that this must be a lower priority in the `select!` than
                // instance monitor requests, as we would prefer to honor a
                // message from the instance monitor indicating a successful
                // stop, even if we have reached the timeout.
                time = force_stop_timer.stop_timeout_completed() => {
                    warn!(
                        self.log,
                        "Instance failed to stop within the {}-second \
                        grace period, terminating it violently!",
                        time.as_secs(),
                    );

                    // This looks kind of like a failure condition (the VMM
                    // didn't do what it was asked), but if the instance goes
                    // to Failed as a result of this timeout, Nexus might
                    // automatically restart it even though the user asked for
                    // it to be stopped. To avoid this, move the VMM to
                    // Destroyed here.
                    //
                    // Note that this timeout is only implicated when Nexus
                    // asks to stop an instance (it is not enabled when someone
                    // forcibly terminates a VM).
                    self.state.force_state_to_destroyed();
                    self.terminate().await;
                    break;
                }

                // Requests to terminate the instance take priority over any
                // other request to the instance.
                new_owner = terminator.termination_requested() => {
                    state_owner = new_owner;
                    info!(
                        self.log,
                        "Received request to terminate instance";
                        "new_state_owner" => ?new_owner,
                    );
                    self.fail_vmm_and_terminate().await;
                    break;
                }

                // Handle external requests to act upon the instance.
                request = self.rx.recv() => {
                    let request = match request {
                        Some(r) => r,
                        None => {
                            // This shouldn't happen: it indicates that the
                            // manager has dropped the tx side of this channel
                            // before a final instance state was published! Try
                            // to recover by marking the VMM as Failed and
                            // publishing the corresponding state update.
                            error!(
                                self.log,
                                "instance request channel unexpectedly closed"
                            );

                            self.fail_vmm_and_terminate().await;
                            break;
                        }
                    };

                    let request_variant = request.to_string();
                    // Okay, this is a little bit wacky: if we are waiting for
                    // one of the instance operations we run here to come back,
                    // and a termination request comes in, we want to give up on
                    // the outstanding operation and honor the termination
                    // request immediately. This is in case the instance
                    // operation has gotten stuck: we don't want it to prevent
                    // the instance from terminating because something else is
                    // wedged.
                    //
                    // Therefore, we're going to select between the future that
                    // actually performs the instance op and receiving another
                    // request from the termination  channel.
                    let op = async {
                        match request {
                            CurrentState{ tx } => {
                                tx.send(Ok(self.current_state()))
                                    .map_err(|_| Error::FailedSendClientClosed)
                            },
                            PutState { state, trace_context, tx } => {
                                // If we're going to stop the instance, start
                                // the timeout after which we will forcefully
                                // terminate the VMM.
                                if let VmmStateRequested::Stopped { method } = state {
                                    force_stop_timer.update(method);
                                }

                                self.trace_context = trace_context.clone();
                                let propolis_result = self
                                    .put_state(state)
                                    .with_context(trace_context)
                                    .await;

                                // If we receive a reboot request while a stop
                                // timeout is running that was initiated by an
                                // ACPI shutdown, disarm the timeout, but only
                                // if Propolis was still there and honored the
                                // request (`force_stop_timer.disarm()` checks
                                // that it had been set for an ACPI shutdown).
                                if let (
                                    VmmStateRequested::Reboot { method: _ },
                                    Ok(sled_vmm_state),
                                ) = (state, &propolis_result)
                                {
                                    if sled_vmm_state.vmm_state.state != VmmState::Failed {
                                        force_stop_timer.disarm();
                                    }
                                }

                                tx.send(propolis_result
                                    .map(|r| VmmPutStateResponse { updated_runtime: Some(r) })
                                    .map_err(|e| e.into()))
                                    .map_err(|_| Error::FailedSendClientClosed)
                            },
                            IssueSnapshotRequest { disk_id, snapshot_id, tx } => {
                                tx.send(
                                    self.issue_snapshot_request(
                                        disk_id,
                                        snapshot_id
                                    ).await.map_err(|e| e.into())
                                )
                                .map_err(|_| Error::FailedSendClientClosed)
                            },
                            AddExternalIp { ip, tx } => {
                                tx.send(self.add_external_ip(&ip).map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            },
                            DeleteExternalIp { ip, tx } => {
                                tx.send(self.delete_external_ip(&ip).map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            },
                            RefreshExternalIps { tx } => {
                                tx.send(self.refresh_external_ips().map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            },
                            JoinMulticastGroup { membership, tx } => {
                                tx.send(self.join_multicast_group(&membership).await.map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            },
                            LeaveMulticastGroup { membership, tx } => {
                                tx.send(self.leave_multicast_group(&membership).await.map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            },
                            RefreshMulticastGroups { tx } => {
                                tx.send(self.refresh_multicast_groups().map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            }
                            SetAttachedSubnets { tx, subnets } => {
                                tx.send(self.set_attached_subnets(subnets).map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            }
                            ClearAttachedSubnets { tx } => {
                                tx.send(self.clear_attached_subnets().map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            }
                            AttachSubnet { tx, subnet } => {
                                tx.send(self.attach_subnet(subnet).map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            }
                            DetachSubnet { tx, subnet } => {
                                tx.send(self.detach_subnet(subnet).map_err(|e| e.into()))
                                .map_err(|_| Error::FailedSendClientClosed)
                            }
                        }
                    };
                    tokio::select! {
                        biased;

                        new_owner = terminator.termination_requested() => {
                            state_owner = new_owner;
                            info!(
                                self.log,
                                "Received request to terminate instance while \
                                 waiting on an ongoing request";
                                "request" => %request_variant,
                                "new_state_owner" => ?new_owner,
                            );
                            self.fail_vmm_and_terminate().await;
                            break;
                        }

                        result = op => {
                            if let Err(err) = result {
                                warn!(
                                    self.log,
                                    "Error handling request";
                                    "request" => request_variant,
                                    InlineErrorChain::new(&err),
                                );
                            }
                        }
                    };
                }

            }
        }

        // This is the last opportunity to publish VMM state to Nexus for this
        // VMM, so the VMM had better be in a state that allows Nexus to
        // dissociate it from its instance.
        //
        // It should be possible to assert this property here: all the paths out
        // of the previous loop are supposed either to set a terminal state
        // themselves or ensure that one was observed before setting the "loop
        // should exit" flag. But program defensively anyway, since an assertion
        // failure that takes out sled agent can affect multiple instances,
        // whereas incorrectly removing one VMM from the table will affect only
        // that VMM (and even that VMM's instance will get back on track when
        // Nexus realizes what has happened).
        if !self.state.vmm_is_halted() {
            error!(
                self.log,
                "instance runner exiting with VMM in non-terminal state";
                "state" => ?self.current_state()
            );

            // Assert in tests, at least.
            debug_assert!(self.state.vmm_is_halted());
        } else {
            info!(self.log, "instance runner exited main loop");
        }

        if state_owner == VmmStateOwner::Runner {
            self.publish_state_to_nexus().await;
        }

        // Deregister this instance from the instance manager. This ensures that
        // no more requests will be queued to the runner, which allows this
        // routine to send replies to those requests in an orderly fashion.
        //
        // This needs to be done only after publishing the final VMM state to
        // Nexus so that Nexus is guaranteed to have received notice of the
        // VMM's terminal state before it begins to see "no such VMM" errors
        // from the instance manager. Otherwise it is possible for Nexus to
        // conclude that a cleanly-stopped instance has gone missing and should
        // be restarted.
        ticket.deregister();
        info!(
            self.log,
            "deregistered VMM from instance manager";
            "vmm_id" => ?ticket.id()
        );

        // Okay, now that we've terminated the instance, drain any outstanding
        // requests in the queue, so that they see an error indicating that the
        // instance is going away.
        while let Some(request) = self.rx.recv().await {
            // If the receiver for this request has been dropped, ignore it
            // instead of bailing out, since we still need to drain the rest of
            // the queue,
            let _ = match request {
                CurrentState { tx } => {
                    tx.send(Ok(self.current_state())).map_err(|_| ())
                }
                PutState { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                IssueSnapshotRequest { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                AddExternalIp { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                DeleteExternalIp { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                RefreshExternalIps { tx } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                JoinMulticastGroup { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                LeaveMulticastGroup { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                RefreshMulticastGroups { tx } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                SetAttachedSubnets { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                ClearAttachedSubnets { tx } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                AttachSubnet { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
                DetachSubnet { tx, .. } => {
                    tx.send(Err(Error::Terminating.into())).map_err(|_| ())
                }
            };
        }
    }

    /// Yields this instance's ID.
    fn instance_id(&self) -> InstanceUuid {
        InstanceUuid::from_untyped_uuid(self.properties.id)
    }

    async fn publish_state_to_nexus(&self) {
        // Retry until Nexus acknowledges that it has applied this state update.
        // Note that Nexus may receive this call but then fail while reacting
        // to it. If that failure is transient, Nexus expects this routine to
        // retry the state update.
        let result = backoff::retry_notify(
            backoff::retry_policy_internal_service(),
            || async {
                let state = self.state.sled_instance_state();
                info!(self.log, "Publishing instance state update to Nexus";
                    "instance_id" => %self.instance_id(),
                    "propolis_id" => %self.propolis_id,
                    "state" => ?state,
                );

                self.nexus_client
                    .cpapi_instances_put(&self.propolis_id, &state.into())
                    .await
                    .map_err(classify_vmm_state_publish_error)
            },
            |err: Error, delay| {
                warn!(self.log,
                      "Failed to publish instance state to Nexus: {}",
                      InlineErrorChain::new(&err).to_string();
                      "instance_id" => %self.instance_id(),
                      "propolis_id" => %self.propolis_id,
                      "retry_after" => ?delay);
            },
        )
        .await;

        if let Err(e) = result {
            error!(
                self.log,
                "Failed to publish state to Nexus, will not retry: {}", InlineErrorChain::new(&e);
                "instance_id" => %self.instance_id(),
                "propolis_id" => %self.propolis_id,
            );
        }
    }

    async fn handle_monitor_message(
        &mut self,
        request: Option<InstanceMonitorMessage>,
    ) {
        let Some(request) = request else {
            unreachable!("runner keeps a copy of the monitor tx");
        };

        let InstanceMonitorMessage { update, tx } = request;
        let response = match update {
            InstanceMonitorUpdate::State(state) => {
                self.observe_state(&ObservedPropolisState::new(&state));

                // If Propolis still has an active VM, just publish this state
                // update and resume normal operation. Otherwise, go through the
                // Propolis teardown sequence.
                if !self.state.vmm_is_halted() {
                    let trace_context = self.trace_context.clone();
                    trace_step(
                        format!(
                            "publish_vmm_state {:?}",
                            self.state.vmm().state
                        ),
                        async {
                            self.publish_state_to_nexus().await;
                            Ok::<_, Infallible>(())
                        },
                    )
                    .with_context(trace_context)
                    .await
                    .unwrap();
                    if self.state.vmm().state == VmmState::Running {
                        self.trace_context = Context::new();
                    }
                    ControlFlow::Continue(())
                } else {
                    self.terminate().await;
                    ControlFlow::Break(())
                }
            }
            InstanceMonitorUpdate::ZoneGone => {
                warn!(self.log, "Propolis zone is gone, marking VMM as failed");

                // There's no way to restore the zone at this point, so the
                // runner is now the sole driver of the VMM state machine. Drive
                // the VMM to Failed and go through the termination sequence.
                self.fail_vmm_and_terminate().await;
                ControlFlow::Break(())
            }
            InstanceMonitorUpdate::Error(PropolisErrorCode::NoInstance) => {
                warn!(
                    self.log,
                    "Propolis monitor unexpectedly reported no instance, \
                    marking as failed"
                );

                // This error indicates that Propolis crashed and restarted and
                // lost whatever VM was previously created there. Nothing to do
                // but mark the VMM as failed and tear things down.
                self.fail_vmm_and_terminate().await;
                ControlFlow::Break(())
            }
            InstanceMonitorUpdate::Error(
                code @ PropolisErrorCode::AlreadyRunning
                | code @ PropolisErrorCode::AlreadyInitialized
                | code @ PropolisErrorCode::CreateFailed,
            ) => {
                // These error codes are lifecycle-related errors that the
                // monitor is never expected to return. Put up a warning here
                // but let the monitor continue to see if it recovers.
                warn!(
                    self.log,
                    "Propolis monitor returned unexpected error code";
                    "error_code" => ?code
                );

                ControlFlow::Continue(())
            }
        };

        if tx.send(response).is_err() {
            warn!(
                self.log,
                "failed to send control flow response to instance state monitor"
            );
        }
    }

    /// Processes a Propolis state change observed by the Propolis monitoring
    /// task.
    fn observe_state(&mut self, state: &ObservedPropolisState) {
        info!(self.log, "observed new Propolis state"; "state" => ?state);

        // This shouldn't happen: the monitor can't observe anything before a
        // Propolis zone comes into being, and once the runner decides to
        // discard the active zone, it should stop listening for new requests
        // from the monitor.
        // if self.running_state.is_none() {
        //     error!(
        //         self.log,
        //         "received Propolis state observation without a zone"
        //     );
        //     return;
        // }

        self.state.apply_propolis_observation(state);
        info!(
            self.log,
            "updated state after observing Propolis state change";
            "propolis_id" => %self.propolis_id,
            "new_vmm_state" => ?self.state.vmm()
        );
    }

    /// Sends an instance state PUT request to this instance's Propolis.
    async fn propolis_state_put(
        &self,
        request: propolis_client::types::InstanceStateRequested,
    ) -> Result<(), PropolisClientError> {
        let put = self
            .running_state
            .as_ref()
            .expect("Propolis client should be initialized before usage")
            .client
            .instance_state_put()
            .body(request)
            .send();
        let res = trace_step("propolis instance_state_put", put).await;

        if let Err(e) = &res {
            error!(self.log, "Error from Propolis client: {:?}", e;
               "status" => ?e.status());
        }

        res.map(|_| ())
    }

    /// Sends an instance ensure request to this instance's Propolis using the
    /// information contained in this instance's Propolis VM spec.
    async fn send_propolis_instance_ensure(
        &self,
        client: &PropolisClient,
        running_zone: &RunningZone,
        migrate: Option<InstanceMigrationTargetParams>,
    ) -> Result<(), Error> {
        use propolis_client::{
            instance_spec::ReplacementComponent,
            types::InstanceInitializationMethod,
        };

        let mut spec = self.propolis_spec.clone();
        self.amend_propolis_network_backends(&mut spec, running_zone)?;

        // When a VM migrates, the migration target inherits most of its
        // configuration directly from the migration source. The exceptions are
        // cases where the target VM needs new parameters in order to interface
        // with services on its sled or in the rest of the rack. These include
        //
        // - Crucible disks: the target needs to connect to its downstairs
        //   instances with new generation numbers supplied from Nexus
        // - OPTE ports: the target needs to bind its VNICs to the correct
        //   devices for its new host; those devices may have different names
        //   than their counterparts on the source host
        //
        // If this is a request to migrate, construct a list of source component
        // specifications that this caller intends to replace. Otherwise,
        // construct a complete instance specification for a new VM.
        let request = if let Some(params) = migrate {
            // TODO(#6073): The migration ID is sent in the VMM registration
            // request and isn't part of the migration target params (despite
            // being known when the migration-start request is sent). If it were
            // sent here it would no longer be necessary to read the ID back
            // from the saved VMM/instance state.
            //
            // In practice, Nexus should (by the construction of the instance
            // migration saga) always initialize a migration-destination VMM
            // with a valid migration ID. But since that invariant is
            // technically part of a different component, return an error here
            // instead of unwrapping if it's violated.
            let migration_id = self
                .state
                .migration_in()
                .ok_or_else(|| {
                    Error::Migration(anyhow::anyhow!(
                        "migration requested but no migration ID was \
                            supplied when this VMM was registered"
                    ))
                })?
                .migration_id;

            // Add the new Crucible backends to the list of source instance spec
            // elements that should be replaced in the target's spec.
            let mut elements_to_replace: std::collections::HashMap<_, _> = spec
                .crucible_backends()
                .map(|(id, backend)| {
                    (
                        id.to_string(),
                        ReplacementComponent::CrucibleStorageBackend(
                            backend.clone(),
                        ),
                    )
                })
                .collect();

            // Add new OPTE backend configuration to the replacement list.
            elements_to_replace.extend(spec.viona_backends().map(
                |(id, backend)| {
                    (
                        id.to_string(),
                        ReplacementComponent::VirtioNetworkBackend(
                            backend.clone(),
                        ),
                    )
                },
            ));

            propolis_client::types::InstanceEnsureRequest {
                properties: self.properties.clone(),
                init: InstanceInitializationMethod::MigrationTarget {
                    migration_id,
                    replace_components: elements_to_replace,
                    src_addr: params.src_propolis_addr.to_string(),
                },
            }
        } else {
            propolis_client::types::InstanceEnsureRequest {
                properties: self.properties.clone(),
                init: InstanceInitializationMethod::Spec { spec: spec.0 },
            }
        };

        debug!(self.log, "Sending ensure request to propolis: {:?}", request);
        let result = trace_step(
            "propolis instance_ensure",
            client.instance_ensure().body(request).send(),
        )
        .await;
        info!(self.log, "result of instance_ensure call is {:?}", result);
        result?;
        Ok(())
    }

    /// Amends the network backend entries in the supplied Propolis VM `spec` so
    /// that they map to the correct OPTE ports in the supplied `running_zone`.
    fn amend_propolis_network_backends(
        &self,
        spec: &mut VmmSpec,
        running_zone: &RunningZone,
    ) -> Result<(), Error> {
        for port in running_zone.opte_ports() {
            let nic = self
                .requested_nics
                .iter()
                .find(|nic| nic.slot == port.slot())
                .ok_or(Error::Opte(
                    illumos_utils::opte::Error::NoNicforPort(
                        port.name().into(),
                        port.slot().into(),
                    ),
                ))?;

            // The caller is presumed to have arranged things so that NICs in
            // the requested NIC list appear with the same IDs in the instance
            // spec. Bail if this isn't the case.
            let Some(backend) =
                spec.0.components.get_mut(&SpecKey::Uuid(nic.id))
            else {
                return Err(Error::NicNotInPropolisSpec(nic.id));
            };

            let Component::VirtioNetworkBackend(be) = backend else {
                return Err(Error::NicNotInPropolisSpec(nic.id));
            };

            be.vnic_name = port.name().to_string();
        }

        Ok(())
    }

    /// Given a freshly-created Propolis process, this launches the task needed
    /// to monitor the resulting Propolis VM, and returns a handle to it.
    fn spawn_instance_state_monitor(
        &self,
        state: &RunningState,
    ) -> JoinHandle<()> {
        // Monitor propolis for state changes in the background.
        //
        // This task exits after its associated Propolis has been terminated
        // (either because the task observed a message from Propolis saying that
        // it exited or because the Propolis server was terminated by other
        // means).
        let runner_log =
            self.log.new(o!("instance_runner_task" => "instance_monitor"));
        let runner = InstanceMonitorRunner {
            zone_name: state.running_zone.name().to_string(),
            client: state.client.clone(),
            tx_monitor: self.tx_monitor.clone(),
            zones_api: self.zone_builder_factory.zones_api().clone(),
            log: runner_log.clone(),
        };
        let monitor_handle = tokio::task::spawn(async move {
            let log = runner_log;
            match runner.run().await {
                Err(e) => warn!(log, "State monitoring task failed: {}", e),
                Ok(()) => info!(log, "State monitoring task complete"),
            }
        });
        monitor_handle
    }

    /// Immediately terminates this instance's Propolis zone and cleans up any
    /// runtime objects associated with the instance.
    ///
    /// This routine is safe to call even if the instance's zone was never
    /// started. It is also safe to call multiple times on a single instance.
    ///
    /// # Notes
    ///
    /// This method needs to remain cancel-safe. It's possible for the
    /// `InstanceRunner` to construct a future that calls this, and then have
    /// new termination requests cancel it. (See the construction of the `op`
    /// future in `InstanceRunner::run()`, for example.)
    ///
    /// That means this must be resumable from any internal await point, so take
    /// care when updating this method.
    async fn remove_propolis_zone(&mut self) {
        let zname = propolis_zone_name(&self.propolis_id);

        // First fetch the running state.
        //
        // If there is nothing here, then there is no `RunningZone`, and so
        // there's no zone or resources to clean up at all.
        //
        // See note on the method about cancel-safety, but we don't take out of
        // this option until we're completely finished.
        let Some(running_state) = self.running_state.as_mut() else {
            debug!(
                self.log,
                "InstanceRunner::remove_propolis_zone() called with \
                no running state"
            );
            return;
        };

        // Ask the sled-agent's metrics task to stop tracking statistics for our
        // control VNIC and any OPTE ports in the zone as well.
        match self.metrics_queue.untrack_zone_links(&running_state.running_zone)
        {
            Ok(_) => debug!(
                self.log,
                "stopped tracking zone datalinks";
                "zone_name" => &zname,
            ),
            Err(errors) => error!(
                self.log,
                "failed to stop tracking zone datalinks";
                "zone_name" => &zname,
                "errors" => ?errors,
            ),
        }

        // Make a best-effort attempt to archive the former zone's root dataset.
        if let Some(zone_dataset_root) =
            running_state.running_zone.root().parent()
        {
            self.former_zone_root_archiver
                .archive_former_zone_root(zone_dataset_root.to_owned())
                .await
        } else {
            // This should be impossible.
            warn!(
                self.log,
                "Failed to archive zone root for terminated instance: \
                 non-existent parent (this should be impossible)";
                "zone_name" => &zname,
                "zone_root_path" => %running_state.running_zone.root(),
            );
        }

        // Ensure that no zone exists. This succeeds even if no zone was ever
        // created.
        //
        // NOTE: we call `Zones::halt_and_remove_logged` directly instead of
        // `RunningZone::stop()`, because that cannot be retried (see #7881)
        // on failure.
        warn!(self.log, "Halting and removing zone: {}", zname);
        omicron_common::backoff::retry_notify_ext(
            omicron_common::backoff::retry_policy_local(),
            || async {
                self.zone_builder_factory
                    .zones_api()
                    .halt_and_remove_logged(&self.log, &zname)
                    .await
                    .map_err(BackoffError::transient)
            },
            |e, count, duration| {
                const WARN_DURATION: Duration = Duration::from_mins(2);
                const ERR_DURATION: Duration = Duration::from_mins(5);
                if duration > ERR_DURATION {
                    error!(
                        &self.log,
                        "failed to stop Propolis zone after more than \
                        {ERR_DURATION:?}. Retries will continue, but the \
                        zone could be stuck";
                        "zone_name" => &zname,
                        "attempts" => count,
                        "duration" => ?duration,
                        "error" => InlineErrorChain::new(&e),
                    );
                } else if duration > WARN_DURATION {
                    warn!(
                        &self.log,
                        "failed to stop Propolis zone after more than \
                        {WARN_DURATION:?}, retrying";
                        "zone_name" => &zname,
                        "attempts" => count,
                        "duration" => ?duration,
                        "error" => InlineErrorChain::new(&e),
                    );
                } else {
                    debug!(
                        &self.log,
                        "failed to stop Propolis zone, retrying";
                        "zone_name" => &zname,
                        "attempts" => count,
                        "duration" => ?duration,
                        "error" => InlineErrorChain::new(&e),
                    );
                }
            },
        )
        .await
        .expect("infinite retry loop stopping Propolis zone");

        // See if there are any runtime objects to clean up.
        //
        // We already removed the zone using the "direct" zones API above. While
        // that does actually operate on the zone on the host, it doesn't touch
        // the in-memory state in `running_state`. Calling this again here will
        // update that to reflect the actual state of the zone. This should only
        // fail if something like `zoneadm list` also fails, since the zone must
        // be stopped. But regardless, log an error and continue if it does
        // fail.
        if let Err(e) = running_state.running_zone.stop().await {
            error!(
                &self.log,
                "RunningZone::stop() failed after Propolis \
                zone was already stopped";
                "zone_name" => &zname,
                "error" => e,
            );
        }

        // Remove any OPTE ports from the port manager.
        running_state.running_zone.delete_opte_ports();

        // Now that we're done, we can actually take the running state out of
        // the option.
        //
        // NOTE: No more await points after this line. This method needs to
        // remain cancel-safe.
        let _ = self.running_state.take();
    }

    fn merge_existing_ip_stack_with_request(
        mut config: ExternalIpConfig,
        request: &InstanceExternalIpBody,
    ) -> Result<ExternalIpConfig, Error> {
        // Validate the request against the existing config, possibly adding a
        // new stack to support the requested address.
        match request {
            InstanceExternalIpBody::Ephemeral(IpAddr::V4(ipv4)) => {
                let cfg = config.v4.get_or_insert_with(Default::default);

                // We need to support idempotent attempts to set an ephemeral
                // address, so we return successfully if the contained address
                // is the same as our requested one, and fail otherwise.
                match &cfg.ephemeral_ip {
                    Some(eip) if eip == ipv4 => {}
                    Some(eip) => {
                        return Err(Error::Opte(
                            illumos_utils::opte::Error::ImplicitEphemeralIpDetach(
                                (*ipv4).into(),
                                (*eip).into(),
                            ),
                        ));
                    }
                    None => {
                        cfg.ephemeral_ip = Some(*ipv4);
                    }
                };
            }
            InstanceExternalIpBody::Ephemeral(IpAddr::V6(ipv6)) => {
                let cfg = config.v6.get_or_insert_with(Default::default);

                // We need to support idempotent attempts to set an ephemeral
                // address, so we return successfully if the contained address
                // is the same as our requested one, and fail otherwise.
                match &cfg.ephemeral_ip {
                    Some(eip) if eip == ipv6 => {}
                    Some(eip) => {
                        return Err(Error::Opte(
                            illumos_utils::opte::Error::ImplicitEphemeralIpDetach(
                                (*ipv6).into(),
                                (*eip).into(),
                            ),
                        ));
                    }
                    None => {
                        cfg.ephemeral_ip = Some(*ipv6);
                    }
                };
            }
            InstanceExternalIpBody::Floating(IpAddr::V4(ipv4)) => {
                config.v4.get_or_insert_default().floating_ips.insert(*ipv4);
            }
            InstanceExternalIpBody::Floating(IpAddr::V6(ipv6)) => {
                config.v6.get_or_insert_default().floating_ips.insert(*ipv6);
            }
        }
        Ok(config)
    }

    fn add_external_ip_inner(
        &mut self,
        request: &InstanceExternalIpBody,
    ) -> Result<(), Error> {
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };
        let nic_id = primary_nic.id;
        let nic_kind = primary_nic.kind;

        // Construct the new external IP config necessary to support the
        // incoming request.
        //
        // This fails in a few cases where we can't support the request, such as
        // asking for an Ephemeral IP when we already have a different one
        // attached.
        //
        // It's important that we return a _new_ IP stack here, but don't yet
        // set our own. We'll ask OPTE to actually ensure the addresses, and if
        // that fails, we would need to unwind. We only overwrite our own if the
        // request to OPTE succeeds.
        let new_config = Self::merge_existing_ip_stack_with_request(
            self.external_ips.clone(),
            request,
        )?;
        self.port_manager.external_ips_ensure(nic_id, nic_kind, &new_config)?;
        self.external_ips = new_config;
        Ok(())
    }

    fn refresh_external_ips_inner(&mut self) -> Result<(), Error> {
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };

        self.port_manager
            .external_ips_ensure(
                primary_nic.id,
                primary_nic.kind,
                &self.external_ips,
            )
            .map_err(Error::Opte)
    }

    fn prune_existing_ip_stack_with_request(
        mut config: ExternalIpConfig,
        request: &InstanceExternalIpBody,
    ) -> ExternalIpConfig {
        match request {
            InstanceExternalIpBody::Ephemeral(IpAddr::V4(ipv4)) => {
                if let Some(cfg) = config.v4.as_mut() {
                    // Take out of the option only if it contains the requested
                    // address. If it doesn't, either it's None or has another
                    // address, both of which mean we've "succeeded".
                    cfg.ephemeral_ip.take_if(|eip| eip == ipv4);
                }
            }
            InstanceExternalIpBody::Ephemeral(IpAddr::V6(ipv6)) => {
                if let Some(cfg) = config.v6.as_mut() {
                    cfg.ephemeral_ip.take_if(|eip| eip == ipv6);
                }
            }
            InstanceExternalIpBody::Floating(IpAddr::V4(ipv4)) => {
                if let Some(cfg) = config.v4.as_mut() {
                    cfg.floating_ips.remove(ipv4);
                }
            }
            InstanceExternalIpBody::Floating(IpAddr::V6(ipv6)) => {
                if let Some(cfg) = config.v6.as_mut() {
                    cfg.floating_ips.remove(ipv6);
                }
            }
        }
        config
    }

    fn delete_external_ip_inner(
        &mut self,
        request: &InstanceExternalIpBody,
    ) -> Result<(), Error> {
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };
        let nic_id = primary_nic.id;
        let nic_kind = primary_nic.kind;

        // See note at the top of `add_external_ip_inner()`.
        let new_config = Self::prune_existing_ip_stack_with_request(
            self.external_ips.clone(),
            request,
        );
        self.port_manager.external_ips_ensure(nic_id, nic_kind, &new_config)?;
        self.external_ips = new_config;
        Ok(())
    }

    fn primary_nic(&self) -> Option<&NetworkInterface> {
        self.requested_nics.iter().find(|nic| nic.primary)
    }

    /// Replace the set of attached subnets, setting it to exactly the input.
    fn set_attached_subnets(
        &mut self,
        subnets: AttachedSubnets,
    ) -> Result<(), Error> {
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };

        // NOTE: There are a lot of really annoying conversions here at the API
        // boundary between Omicron, illumos-utils, and OPTE. We want to work
        // with the sled-agent API type, because it uses `oxnet` and we can
        // stuff those types into the `iddqd` map types.
        //
        // But that means we need to convert both on the way in and the way out,
        // since the calls into the OPTE code return the chagnes it actually
        // applied, in _that module's_ native types.
        //
        // https://github.com/oxidecomputer/opte/issues/933 tracks moving OPTE
        // to the `oxnet` types. That will be a bit of a lift, since the kernel
        // context requires some more care, but it's definitely worth it to not
        // have at least 3-4 different "IP network" types floating around here.

        // OPTE itself either inserts a new subnet, or updates the mapping it
        // currently has, so we can "add" the full set here.
        //
        // We do need to compute the set of subnets we want to remove, which are
        // just those we have locally, but not in the requested set.
        let requested = subnets.subnets;
        let to_remove = self
            .attached_subnets
            .iter()
            .filter_map(|s| {
                if requested.contains_key(&s.subnet) {
                    None
                } else {
                    Some(net_to_cidr(s.subnet))
                }
            })
            .collect::<Vec<_>>();
        let to_ensure =
            requested.iter().copied().map(Into::into).collect::<Vec<_>>();
        let nic_id = primary_nic.id;
        let nic_kind = primary_nic.kind;
        let result = self
            .port_manager
            .attached_subnets_ensure(nic_id, nic_kind, to_remove, to_ensure);
        self.update_with_subnet_ensure_result(result)
    }

    /// Delete all attached subnets.
    fn clear_attached_subnets(&mut self) -> Result<(), Error> {
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };
        let nic_id = primary_nic.id;
        let nic_kind = primary_nic.kind;
        let to_remove = self
            .attached_subnets
            .iter()
            .map(|s| net_to_cidr(s.subnet))
            .collect();
        let result = self.port_manager.attached_subnets_ensure(
            nic_id,
            nic_kind,
            to_remove,
            vec![],
        );
        self.update_with_subnet_ensure_result(result)
    }

    fn update_with_subnet_ensure_result(
        &mut self,
        result: EnsureAttachedSubnetResult,
    ) -> Result<(), Error> {
        let EnsureAttachedSubnetResult { diff, error } = result;
        // Update our own set with the result that we _did_ actually apply,
        // since we could have failed partway through.
        for removed in diff.detached.iter().copied().map(cidr_to_net) {
            if self.attached_subnets.remove(&removed).is_none() {
                error!(
                    self.log,
                    "we computed an attached subnet to detach, successfully \
                    removed it from OPTE, but now it appears not to be in \
                    our set!";
                    "removed" => %removed,
                );
            }
        }
        for attached in diff.attached.into_iter().map(Into::into) {
            if let Err(e) = self.attached_subnets.insert_unique(attached) {
                error!(
                    self.log,
                    "we computed a new attached subnet to attach, successfully \
                    added it to OPTE, but now it appears we already had it!";
                    "duplicate" => ?e,
                );
            }
        }
        match error {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// Attach a single subnet.
    ///
    /// This returns an error if a subnet with the matching IP CIDR is already
    /// attached. Detach it first.
    fn attach_subnet(&mut self, subnet: AttachedSubnet) -> Result<(), Error> {
        let Some((nic_id, nic_kind)) =
            self.primary_nic().map(|nic| (nic.id, nic.kind))
        else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };
        let entry = match self.attached_subnets.entry(&subnet.subnet) {
            Entry::Vacant(entry) => entry,
            Entry::Occupied(_) => {
                return Err(Error::SubnetAlreadyAttached(subnet.subnet));
            }
        };
        self.port_manager
            .attach_subnet(nic_id, nic_kind, subnet.into())
            .map_err(Error::from)?;
        entry.insert(subnet);
        Ok(())
    }

    /// Detach a single subnet.
    ///
    /// This is idempotent, returning successfully even if the subnet is gone.
    fn detach_subnet(&mut self, subnet: IpNet) -> Result<(), Error> {
        let Some((nic_id, nic_kind)) =
            self.primary_nic().map(|nic| (nic.id, nic.kind))
        else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };
        let Some(entry) = self.attached_subnets.remove(&subnet) else {
            return Ok(());
        };
        let res = self
            .port_manager
            .detach_subnet(nic_id, nic_kind, net_to_cidr(subnet))
            .map_err(Error::from);
        if res.is_err() {
            let _ = self.attached_subnets.insert_unique(entry);
        }
        res
    }
}

impl Drop for InstanceRunner {
    fn drop(&mut self) {
        // An `InstanceRunner` should really never be dropped without publishing
        // the instance's final state to any callers waiting for it to
        // terminate. The only ways this could happen are if the runner task is
        // forcefully aborted (which we don't do), or if the task panics. The
        // latter will also never happen in production, since we build with
        // `panic = "abort"`, so the whole process would just exit if we
        // panicked. However, if this *did* ever happen, anyone awaiting the
        // termination-completed signal would hang forever, so defensively, we
        // shall ensure that the final state is published here if we have not
        // already published termination completion.
        if self.terminator.completed.set(self.current_state()).is_ok() {
            error!(
                self.log,
                "InstanceRunner dropped without publishing that the instance \
                 has terminated!"
            );
        }
    }
}

fn propolis_error_code(
    log: &slog::Logger,
    error: &PropolisClientError,
) -> Option<PropolisErrorCode> {
    // Is this a structured error response from the Propolis server?
    let propolis_client::Error::ErrorResponse(rv) = &error else {
        return None;
    };

    let code = rv.error_code.as_deref()?;
    match code.parse::<PropolisErrorCode>() {
        Err(parse_error) => {
            warn!(log, "Propolis returned an unknown error code: {code:?}";
                "status" => ?error.status(),
                "error" => %error,
                "code" => ?code,
                "parse_error" => ?parse_error);
            None
        }
        Ok(code) => Some(code),
    }
}

/// Describes a single Propolis server that incarnates a specific instance.
#[derive(Clone)]
pub struct Instance {
    id: InstanceUuid,

    /// Request channel for communicating with the instance task.
    ///
    /// # Extremely Serious Warning
    ///
    /// This channel is used by the `InstanceManager` task to communicate to the
    /// instance task corresponding to each instance on this sled. Note that all
    /// of the methods on this type which send [`InstanceRequest`]s over this
    /// channel use [`mpsc::Sender::try_send`], which fails if the channel is at
    /// capacity, and *not* [`mpsc::Sender::send`], which is an async method
    /// that *waits* until capacity is available. THIS IS VERY IMPORTANT.
    ///
    /// This is because the `InstanceManager` task will call these methods in
    /// its request-processing loop as it receives requests from clients, in
    /// order to forward the request to the relevant instance. If the instance's
    /// channel has filled up because the instance is currently processing a
    /// slow request, `await`ing a call to [`mpsc::Sender::send`] will block the
    /// `InstanceManager`'s main loop from proceeding until the instance task
    /// has finished what it's doing and drained the next request from channel.
    /// Critically, this means that requests to *other, unrelated instances* on
    /// this sled would have to wait until this instance has finished what it's
    /// doing. That means a single deadlocked instance task, which is waiting
    /// for something that never completes, can render *all* instances on this
    /// sled inaccessible.
    ///
    /// Therefore, any time we send requests to the `Instance` over this channel
    /// from code that's called in the `InstanceManager`'s run loop MUST use
    /// [`mpsc::Sender::try_send`] rather than [`mpsc::Sender::send`]. Should
    /// the channel be at capacity, we return an
    /// [`Error::FailedSendChannelFull`], which eventually becomes a 503 Service
    /// Unavailable error when returned to the client. It is acceptable to call
    /// [`mpsc::Sender::send`] on this channel ONLY from code which runs
    /// exclusively in tasks that are not blocking the `InstanceManager`'s run
    /// loop.
    tx: mpsc::Sender<InstanceRequest>,

    /// Requests that the instance terminates and awaits termination.
    terminator: Arc<Terminator>,

    /// This is reference-counted so that the `Instance` struct may be cloned.
    #[allow(dead_code)]
    runner_handle: Arc<tokio::task::JoinHandle<()>>,
}

#[derive(Debug)]
pub(crate) struct InstanceInitialState {
    pub vmm_spec: VmmSpec,
    pub local_config: InstanceSledLocalConfig,
    pub vmm_runtime: VmmRuntimeState,
    pub propolis_addr: SocketAddr,
    /// UUID of the migration in to this VMM, if the VMM is being created as the
    /// target of an active migration.
    pub migration_id: Option<Uuid>,
}

impl Instance {
    /// Creates a new (not yet running) instance object.
    ///
    /// # Arguments
    ///
    /// * `log`: Logger for dumping debug information.
    /// * `id`: UUID of the instance to be created.
    /// * `propolis_id`: UUID for the VMM to be created.
    /// * `ticket`: A ticket that ensures this instance is a member of its
    ///   instance manager's tracking table.
    /// * `state`: The initial state of this instance.
    /// * `services`: A set of instance manager-provided services.
    /// * `sled_identifiers`: Sled-related metadata used to track statistics.
    /// * `metadata`: Instance-related metadata used to track statistics.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        log: Logger,
        id: InstanceUuid,
        propolis_id: PropolisUuid,
        ticket: InstanceTicket,
        state: InstanceInitialState,
        services: InstanceManagerServices,
        sled_identifiers: SledIdentifiers,
        metadata: InstanceMetadata,
    ) -> Result<Self, Error> {
        info!(log, "initializing new Instance";
              "instance_id" => %id,
              "propolis_id" => %propolis_id,
              "migration_id" => ?state.migration_id,
              "state" => ?state);

        let (tx, rx) = mpsc::channel(QUEUE_SIZE);
        let (tx_monitor, rx_monitor) = mpsc::channel(1);

        let runner = InstanceRunner::new(
            log.new(o!("instance_id" => id.to_string())),
            id,
            propolis_id,
            state,
            services,
            sled_identifiers,
            metadata,
            rx,
            tx_monitor,
            rx_monitor,
        )?;
        let terminator = runner.terminator.clone();

        let runner_handle = tokio::task::spawn(runner.run(ticket));

        Ok(Instance {
            id,
            tx,
            runner_handle: Arc::new(runner_handle),
            terminator,
        })
    }

    pub fn id(&self) -> InstanceUuid {
        self.id
    }

    pub fn current_state(
        &self,
        tx: oneshot::Sender<Result<SledVmmState, ManagerError>>,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::CurrentState { tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    /// Attempts to update the current state of the instance by launching a
    /// Propolis process for the instance (if needed) and issuing an appropriate
    /// request to Propolis to change state.
    ///
    /// Returns the instance's state after applying any changes required by this
    /// call. Note that if the instance's Propolis is in the middle of its own
    /// state transition, it may publish states that supersede the state
    /// published by this routine in perhaps-surprising ways. For example, if an
    /// instance begins to stop when Propolis has just begun to handle a prior
    /// request to reboot, the instance's state may proceed from Stopping to
    /// Rebooting to Running to Stopping to Stopped.
    pub fn put_state(
        &self,
        tx: oneshot::Sender<Result<VmmPutStateResponse, ManagerError>>,
        state: VmmStateRequested,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::PutState {
                state,
                trace_context: omicron_otel::current_context(),
                tx,
            })
            .or_else(InstanceRequest::fail_try_send)
    }

    /// Request that this instance's Propolis be rudely terminated (if it has
    /// one), in response to a Nexus HTTP request to terminate the instance.
    /// This signals to the [`InstanceRunner`] task that the instance should
    /// transition to the `Failed` state and the Propolis zone should be
    /// destroyed.
    ///
    /// Once this method returns, the termination signal has been sent
    /// successfully, and the `InstanceRunner` will begin the process of
    /// terminating the VMM. This method returns the [`Terminator`], which the
    /// caller *may* clone and await [`Terminator::terminated()`] to wait for
    /// the termination sequence to complete. However, awaiting this future is
    /// *not* necessary to signal termination and the VMM will be terminated
    /// regardless of whether or not [`Terminator::terminated()`] is awaited.
    pub fn request_termination(&self, log: &Logger) -> &Arc<Terminator> {
        self.terminator.request_termination(log, VmmStateOwner::Nexus);
        &self.terminator
    }

    pub fn issue_snapshot_request(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        disk_id: Uuid,
        snapshot_id: Uuid,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::IssueSnapshotRequest {
                disk_id,
                snapshot_id,
                tx,
            })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub fn add_external_ip(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        ip: &InstanceExternalIpBody,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::AddExternalIp { ip: *ip, tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub fn delete_external_ip(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        ip: &InstanceExternalIpBody,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::DeleteExternalIp { ip: *ip, tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    /// Reinstalls an instance's set of external IPs within OPTE, using
    /// up-to-date IP<->IGW mappings. This will not disrupt existing flows.
    pub fn refresh_external_ips(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::RefreshExternalIps { tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub fn join_multicast_group(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        membership: &InstanceMulticastMembership,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::JoinMulticastGroup {
                membership: membership.clone(),
                tx,
            })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub fn leave_multicast_group(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        membership: &InstanceMulticastMembership,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::LeaveMulticastGroup {
                membership: membership.clone(),
                tx,
            })
            .or_else(InstanceRequest::fail_try_send)
    }

    #[allow(dead_code)]
    pub fn refresh_multicast_groups(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::RefreshMulticastGroups { tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub(crate) fn set_attached_subnets(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        subnets: AttachedSubnets,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::SetAttachedSubnets { subnets, tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub(crate) fn clear_attached_subnets(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::ClearAttachedSubnets { tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub(crate) fn attach_subnet(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        subnet: AttachedSubnet,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::AttachSubnet { subnet, tx })
            .or_else(InstanceRequest::fail_try_send)
    }

    pub(crate) fn detach_subnet(
        &self,
        tx: oneshot::Sender<Result<(), ManagerError>>,
        subnet: IpNet,
    ) -> Result<(), Error> {
        self.tx
            .try_send(InstanceRequest::DetachSubnet { subnet, tx })
            .or_else(InstanceRequest::fail_try_send)
    }
}

// TODO: Move this implementation higher. I'm just keeping it here to make the
// incremental diff smaller.
impl InstanceRunner {
    fn current_state(&self) -> SledVmmState {
        self.state.sled_instance_state()
    }

    /// Idempotently ensures that there is an active Propolis zone and that it
    /// has been asked to create the VM described by this instance struct and
    /// the supplied `migration_params`.
    async fn propolis_ensure(
        &mut self,
        migration_params: Option<InstanceMigrationTargetParams>,
    ) -> Result<(), Error> {
        // If there's already a Propolis zone, send the request there. This
        // allows Propolis to reject requests to initialize a VM with parameters
        // that are incompatible with a previous initialization request.
        if let Some(running_state) = self.running_state.as_ref() {
            info!(
                &self.log,
                "ensuring instance which already has a Propolis zone"
            );

            return self
                .send_propolis_instance_ensure(
                    &running_state.client,
                    &running_state.running_zone,
                    migration_params,
                )
                .await;
        }

        // Otherwise, set up the zone first, then ask Propolis to create the VM.
        //
        // This moves ownership of the zone into the instance now, before
        // requesting that Propolis start it. This requires that callers shutdown
        // the zone explicitly, rather than relying on the drop impl. That's more
        // clear anyway, but the drop impl also spawns a task to actually shutdown
        // the zone, and the asynchrony can allow Nexus to think the zone is gone
        // before it's actually been removed. It could then attempt to create it
        // again, causing conflicts.
        if let Err(e) = self.setup_propolis_zone().await {
            error!(&self.log, "failed to set up Propolis zone"; InlineErrorChain::new(&e));
            return Err(e);
        };
        let state = self.running_state.as_ref().unwrap();

        if let Err(e) = self
            .send_propolis_instance_ensure(
                &state.client,
                &state.running_zone,
                migration_params,
            )
            .await
        {
            error!(&self.log, "failed to create Propolis VM"; InlineErrorChain::new(&e));
            return Err(e);
        }

        // Set up the state monitor for the running instance.
        self.monitor_handle = Some(self.spawn_instance_state_monitor(state));
        Ok(())
    }

    async fn put_state(
        &mut self,
        state: VmmStateRequested,
    ) -> Result<SledVmmState, Error> {
        use propolis_client::types::InstanceStateRequested as PropolisRequest;
        use sled_agent_types::instance::InstanceShutdownPolicy::PowerButton;
        let already_had_zone = self.running_state.is_some();
        let (propolis_request, next_published) = match state {
            VmmStateRequested::MigrationTarget(migration_params) => {
                if let Err(e) =
                    self.propolis_ensure(Some(migration_params)).await
                {
                    // If we didn't already have a zone, i.e., this call to
                    // propolis_ensure added one, then VM creation has failed
                    // entirely and this VMM should be moved to Failed so that
                    // the corresponding instance can be stopped.
                    if !already_had_zone {
                        self.fail_vmm_and_terminate().await;
                        return Err(e);
                    }
                }

                (None, None)
            }
            VmmStateRequested::Running => {
                if let Err(e) = self.propolis_ensure(None).await {
                    // As above, if the ensure call installed a new Propolis
                    // zone, then VM creation has failed entirely and this VMM
                    // should just move to Failed so that the corresponding
                    // instance can be stopped.
                    if !already_had_zone {
                        self.fail_vmm_and_terminate().await;
                        return Err(e);
                    }
                }

                (Some(PropolisRequest::Run), None)
            }
            VmmStateRequested::Stopped { method } => {
                // If there's no running Propolis yet, unregister this instance
                // straightaway. Since nothing will ever send a state update in
                // this case, force the VMM into a terminal Destroyed state,
                // which is what it would have reached if it *had* existed and
                // then stopped in an orderly manner.
                if !already_had_zone {
                    self.state.force_state_to_destroyed();
                    self.terminate().await;
                    (None, None)
                } else {
                    let p = if let PowerButton { timeout_secs: s } = method {
                        PropolisRequest::AcpiStop { timeout_secs: s.into() }
                    } else {
                        PropolisRequest::Stop
                    };
                    (Some(p), Some(PublishedVmmState::Stopping))
                }
            }
            VmmStateRequested::Reboot { method } => {
                if !already_had_zone {
                    return Err(Error::VmNotRunning(self.propolis_id));
                }
                let p = if let PowerButton { timeout_secs: s } = method {
                    PropolisRequest::AcpiReboot { timeout_secs: s.into() }
                } else {
                    PropolisRequest::Reboot
                };
                (Some(p), Some(PublishedVmmState::Rebooting))
            }
        };

        // If `propolis_request` is Some leaving the above match group, there
        // must be a Some `self.running_state`, i.e. if there is a request to
        // send to the propolis process, there must be a propolis process.
        // `propolis_state_put` unwraps `self.running_state` and will panic the
        // sled agent if this is not true.

        if let Some(p) = propolis_request {
            // Since there's an active Propolis zone with an extant VM, it's
            // possible to ask Propolis to drive the VM state machine.
            if let Err(e) = self.propolis_state_put(p).await {
                match propolis_error_code(&self.log, &e) {
                    Some(
                        code @ PropolisErrorCode::NoInstance
                        | code @ PropolisErrorCode::CreateFailed,
                    ) => {
                        // Propolis is alive but thinks there's no VM here,
                        // which implies that it restarted and lost the
                        // previously-created VM. This is grounds to mark the
                        // VMM as Failed.
                        error!(self.log,
                            "Propolis VM is missing, can't change its state";
                            "code" => ?code,
                        );

                        self.fail_vmm_and_terminate().await;

                        // Return the newly-installed Failed state here so it
                        // doesn't get clobbered by the published VMM state
                        // chosen above. (Note that returning `Ok` here means it
                        // is possible for a state change operation to "succeed"
                        // even though the outcome is a failed instance.)
                        return Ok(self.state.sled_instance_state());
                    }
                    _ => {
                        return Err(Error::Propolis(e));
                    }
                }
            }
        }

        if let Some(s) = next_published {
            self.state.transition_vmm(s, Utc::now());
        }

        Ok(self.state.sled_instance_state())
    }

    /// Construct OPTE port-creation parameters for a NIC.
    ///
    /// External IPs, attached subnets, and other "external" data only apply to
    /// the primary NIC. Nexus only sends NAT entries to Dendrite for the
    /// primary, and all updates to things like external IPs are only applied
    /// there as well.
    fn port_create_params<'a>(
        nic: &'a NetworkInterface,
        external_ips: &'a ExternalIpConfig,
        firewall_rules: &'a [ResolvedVpcFirewallRule],
        dhcp_config: &DhcpCfg,
        attached_subnets: &IdOrdMap<AttachedSubnet>,
        primary_mtu: Option<u32>,
    ) -> PortCreateParams<'a> {
        let (external_ips, attached_subnets, mtu) = if nic.primary {
            (
                external_ips,
                attached_subnets.iter().copied().map(Into::into).collect(),
                primary_mtu,
            )
        } else {
            (&ExternalIpConfig { v4: None, v6: None }, vec![], None)
        };
        PortCreateParams {
            nic,
            external_ips,
            firewall_rules,
            dhcp_config: dhcp_config.clone(),
            attached_subnets,
            mtu,
        }
    }

    /// Sets up the Propolis zone that will host this instance's virtual
    /// machine.
    ///
    /// # Important
    ///
    /// As soon as the zone is booted, this stores the `RunningZone` in `self`.
    /// That means that the zone will _not_ be torn down if an internal call in
    /// the function fails after that (e.g., waiting for Propolis's HTTP server
    /// to start). Callers must destroy the instance themselves, though it will
    /// be eventually destroyed by the drop impl on `RunningZone` as a
    /// last-resort.
    ///
    /// This applies even if the future is cancelled, e.g., by a concurrent
    /// request to terminate the instance. In that case, we still need to try to
    /// destroy the zone through the normal termination path, e.g.,
    /// `fail_vmm_and_terminate()`, to ensure that we destroy the zone if
    /// possible.
    ///
    /// It's still possible that this future is cancelled _during_ zone boot. In
    /// that case, we won't store the zone in `self.running_state`, and won't
    /// really have a way to stop the zone either.
    ///
    /// # Panics
    ///
    /// This method panics if called more than once on the same instance.
    async fn setup_propolis_zone(&mut self) -> Result<(), Error> {
        // Create OPTE ports for the instance. We also store the names of all
        // those ports to notify the metrics task to start collecting statistics
        // for them.
        let mut opte_ports = Vec::with_capacity(self.requested_nics.len());
        let mut opte_port_names = Vec::with_capacity(self.requested_nics.len());
        for nic in self.requested_nics.iter() {
            let port = trace_step("create_opte_port", async {
                self.port_manager.create_port(Self::port_create_params(
                    nic,
                    &self.external_ips,
                    &self.firewall_rules,
                    &self.dhcp_config,
                    &self.attached_subnets,
                    self.primary_nic_mtu,
                ))
            })
            .await?;
            opte_port_names.push(port.name().to_string());
            opte_ports.push(port);
        }

        // When delegatng a zvol, delegating the associated rdsk device does
        // _not_ require delegating the parent dataset. Future types of
        // delegated zvol may want to delegate either the parent dataset or
        // some other one.
        let datasets: Vec<zone::Dataset> = vec![];

        // For delegated devices, include the default list plus any for the
        // delegated zvol devices.
        let mut devices = vec![
            zone::Device { name: "/dev/vmm/*".to_string() },
            zone::Device { name: "/dev/vmmctl".to_string() },
            zone::Device { name: "/dev/viona".to_string() },
        ];

        for delegated_zvol in &self.delegated_zvols {
            devices.push(zone::Device { name: delegated_zvol.zvol_device() });
        }

        // Create a zone for the propolis instance, using the previously
        // configured VNICs.
        let zname = propolis_zone_name(&self.propolis_id);
        let mut rng = rand::rngs::StdRng::from_os_rng();

        let zone_root_path = self
            .available_datasets_rx
            .all_mounted_zone_root_datasets()
            .into_iter()
            .choose(&mut rng)
            .ok_or_else(|| Error::U2NotFound)?;
        let filesystem_zpool = zone_root_path.pool();

        let file_source = ramdisk_file_source("propolis-server");
        let install = self
            .zone_builder_factory
            .builder()
            .with_log(self.log.clone())
            .with_underlay_vnic_allocator(&self.vnic_allocator)
            .with_zone_root_path(zone_root_path.into_path())
            .with_file_source(&file_source)
            .with_zone_type("propolis-server")
            .with_unique_name(OmicronZoneUuid::from_untyped_uuid(
                self.propolis_id.into_untyped_uuid(),
            ))
            .with_datasets(&datasets)
            .with_filesystems(&[])
            .with_data_links(&[])
            .with_devices(&devices)
            .with_opte_ports(opte_ports)
            .with_links(vec![])
            .with_limit_priv(vec![])
            .install();
        let installed_zone = trace_step("install_zone", install).await?;

        let gateway = self.port_manager.underlay_ip();
        let config = PropertyGroupBuilder::new("config")
            .add_property(
                "datalink",
                "astring",
                installed_zone.get_control_vnic_name(),
            )
            .add_property("gateway", "astring", &gateway.to_string())
            .add_property(
                "listen_addr",
                "astring",
                &self.propolis_addr.ip().to_string(),
            )
            .add_property(
                "listen_port",
                "astring",
                &self.propolis_addr.port().to_string(),
            )
            // Allow Propolis's `oximeter_producer::Server` to use DNS, based on
            // the underlay IP address supplied in `listen_addr` above.
            .add_property("metric_addr", "astring", "dns");

        let profile = ProfileBuilder::new("omicron").add_service(
            ServiceBuilder::new("system/illumos/propolis-server").add_instance(
                ServiceInstanceBuilder::new("default")
                    .add_property_group(config),
            ),
        );
        trace_step(
            "add_smf_profile",
            profile.add_to_zone(&self.log, &installed_zone),
        )
        .await?;

        let running_zone = RunningZone::boot(installed_zone).await?;
        info!(self.log, "Started propolis in zone: {}", zname);

        // Build the running zone and client to Propolis now.
        let reqwest_client = internal_http_client_builder().build().unwrap();
        let client = Arc::new(PropolisClient::new_with_client(
            &format!("http://{}", self.propolis_addr),
            reqwest_client,
        ));

        // Insert the running state for the zone immediately.
        //
        // This ensures that if we fail to actually start the Propolis server or
        // ensure the instance, we have a zone object to actively attempt to
        // shutdown, rather than relying on the drop impl.
        //
        // Start by spawning a task to monitor for whether the Propolis zone's
        // zpool has gone away.
        let zpool_monitor_handle = {
            let log = self.log.new(o!(
                "instance_runner_task" => "zpool_monitor",
                "zpool_name" => filesystem_zpool.to_string(),
            ));
            let task = tokio::spawn(zpool_monitor(
                log,
                filesystem_zpool,
                self.currently_managed_zpools_rx.clone(),
                self.terminator.clone(),
            ));
            // Once the running zone is destroyed, the zpool monitor task will
            // no longer be needed, so ensure that dropping the running zone
            // aborts it rather than leaking it forever.
            AbortOnDropHandle::new(task)
        };
        let new_state = RunningState {
            client,
            running_zone,
            _zpool_monitor_handle: zpool_monitor_handle,
        };
        let old = self.running_state.replace(new_state);
        assert!(
            old.is_none(),
            "InstanceRunner::setup_propolis_zone called multiple times",
        );
        let running_state = self.running_state.as_ref().unwrap();
        let running_zone = &running_state.running_zone;
        let client = &running_state.client;

        // This isn't strictly necessary - we wait for the HTTP server below -
        // but it helps distinguish "online in SMF" from "responding to HTTP
        // requests".
        let fmri = fmri_name();
        trace_step(
            "wait_for_propolis_service",
            self.zone_builder_factory.zones_api().wait_for_service(
                Some(&zname),
                &fmri,
                self.log.clone(),
            ),
        )
        .await?;
        info!(self.log, "Propolis SMF service is online");

        // Notify the metrics task about the instance zone's datalinks.
        match self.metrics_queue.track_zone_links(&running_zone) {
            Ok(_) => debug!(
                self.log,
                "Started tracking datalinks";
                "zone_name" => running_zone.name(),
            ),
            Err(errors) => error!(
                self.log,
                "Failed to track one or more datalinks in the zone, \
                some metrics will not be produced";
                "errors" => ?errors,
                "zone_name" => running_zone.name(),
            ),
        }

        // Although the instance is online, the HTTP server may not be running
        // yet. Wait for it to respond to requests, so users of the instance
        // don't need to worry about initialization races.
        trace_step(
            "wait_for_propolis_http",
            wait_for_http_server(&self.log, &client),
        )
        .await?;
        info!(self.log, "Propolis HTTP server online");

        Ok(())
    }

    /// Forcibly moves this VMM to the Failed state, then goes through the
    /// runner termination sequence.
    async fn fail_vmm_and_terminate(&mut self) {
        self.state.force_state_to_failed();
        self.terminate().await;
    }

    /// Ensures that no Propolis zone exists for this instance runner, and
    /// publishes the VMM's final state to anyone awaiting its termination.
    /// Calling this will indicate that the runner's main loop should exit.
    async fn terminate(&mut self) {
        self.remove_propolis_zone().await;
        // Make sure everyone who was waiting on us to go die knows we have
        // obliged!
        if self.terminator.completed.set(self.current_state()).is_err() {
            warn!(
                self.log,
                "Tried to publish VMM state after terminating the instance, \
                 but it seems to have already terminated?"
            );
        }
    }

    /// Returns `true` if this `InstanceRunner` has destroyed its Propolis zone
    /// and its run loop should exit.
    fn is_terminating(&self) -> bool {
        self.terminator.completed.initialized()
    }

    async fn issue_snapshot_request(
        &self,
        disk_id: Uuid,
        snapshot_id: Uuid,
    ) -> Result<(), Error> {
        if let Some(running_state) = &self.running_state {
            running_state
                .client
                .instance_issue_crucible_snapshot_request()
                .id(disk_id)
                .snapshot_id(snapshot_id)
                .send()
                .await?;

            Ok(())
        } else {
            Err(Error::VmNotRunning(self.propolis_id))
        }
    }

    fn add_external_ip(
        &mut self,
        ip: &InstanceExternalIpBody,
    ) -> Result<(), Error> {
        // The internal call can either fail on adding the IP
        // to the list, or on the OPTE step.
        // Be cautious and reset state if either fails.
        // Note we don't need to re-ensure port manager/OPTE state
        // since that's the last call we make internally.
        let old_config = self.external_ips.clone();
        let out = self.add_external_ip_inner(ip);
        if out.is_err() {
            self.external_ips = old_config;
        }
        out
    }

    fn delete_external_ip(
        &mut self,
        ip: &InstanceExternalIpBody,
    ) -> Result<(), Error> {
        // Similar logic to `add_external_ip`, except here we
        // need to readd the floating IP if it was removed.
        // OPTE doesn't care about the order of floating IPs.
        let old_config = self.external_ips.clone();
        let out = self.delete_external_ip_inner(ip);
        if out.is_err() {
            self.external_ips = old_config;
        }
        out
    }

    fn refresh_external_ips(&mut self) -> Result<(), Error> {
        self.refresh_external_ips_inner()
    }

    async fn join_multicast_group(
        &mut self,
        membership: &InstanceMulticastMembership,
    ) -> Result<(), Error> {
        // Similar logic to add_external_ip - save state for rollback
        let out = self.join_multicast_group_inner(membership).await;

        if out.is_err() {
            // Rollback state on error
            self.multicast_groups.retain(|m| m != membership);
        }
        out
    }

    async fn leave_multicast_group(
        &mut self,
        membership: &InstanceMulticastMembership,
    ) -> Result<(), Error> {
        // Similar logic to delete_external_ip - save state for rollback
        let out = self.leave_multicast_group_inner(membership).await;

        if out.is_err() {
            // Rollback state on error - readd the membership if it was removed
            if !self.multicast_groups.contains(membership) {
                self.multicast_groups.push(membership.clone());
            }
        }
        out
    }

    fn refresh_multicast_groups(&mut self) -> Result<(), Error> {
        self.refresh_multicast_groups_inner()
    }

    async fn join_multicast_group_inner(
        &mut self,
        membership: &InstanceMulticastMembership,
    ) -> Result<(), Error> {
        // Check for duplicate membership (idempotency)
        if self.multicast_groups.contains(membership) {
            return Ok(());
        }

        // Add to local state
        self.multicast_groups.push(membership.clone());

        // Update OPTE configuration
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };

        // Convert InstanceMulticastMembership to MulticastGroupCfg
        let multicast_cfg: Vec<illumos_utils::opte::MulticastGroupCfg> = self
            .multicast_groups
            .iter()
            .map(|membership| illumos_utils::opte::MulticastGroupCfg {
                group_ip: membership.group_ip,
                sources: membership.sources.clone(),
            })
            .collect();

        // Validate multicast configuration with OPTE
        self.port_manager.multicast_groups_ensure(
            primary_nic.id,
            primary_nic.kind,
            &multicast_cfg,
        )?;

        // TODO: Configure underlay multicast group addresses on the zone's vNIC.
        // This should add the multicast group addresses to the zone's network
        // interface so it can receive underlay multicast traffic (physical
        // network layer). Rack-wide dataplane forwarding is handled by the
        // RPW reconciler + DPD.
        // See also: port_manager.rs multicast_groups_ensure() TODO about
        // configuring OPTE port-level multicast group membership.

        Ok(())
    }

    async fn leave_multicast_group_inner(
        &mut self,
        membership: &InstanceMulticastMembership,
    ) -> Result<(), Error> {
        // Remove from local state
        self.multicast_groups.retain(|m| m != membership);

        // Update OPTE configuration
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };

        // Convert InstanceMulticastMembership to MulticastGroupCfg
        let multicast_cfg: Vec<illumos_utils::opte::MulticastGroupCfg> = self
            .multicast_groups
            .iter()
            .map(|membership| illumos_utils::opte::MulticastGroupCfg {
                group_ip: membership.group_ip,
                sources: membership.sources.clone(),
            })
            .collect();

        self.port_manager.multicast_groups_ensure(
            primary_nic.id,
            primary_nic.kind,
            &multicast_cfg,
        )?;

        Ok(())
    }

    fn refresh_multicast_groups_inner(&mut self) -> Result<(), Error> {
        // Update OPTE configuration
        let Some(primary_nic) = self.primary_nic() else {
            return Err(Error::Opte(illumos_utils::opte::Error::NoPrimaryNic));
        };

        // Convert InstanceMulticastMembership to MulticastGroupCfg
        let multicast_cfg: Vec<illumos_utils::opte::MulticastGroupCfg> = self
            .multicast_groups
            .iter()
            .map(|membership| illumos_utils::opte::MulticastGroupCfg {
                group_ip: membership.group_ip,
                sources: membership.sources.clone(),
            })
            .collect();

        self.port_manager.multicast_groups_ensure(
            primary_nic.id,
            primary_nic.kind,
            &multicast_cfg,
        )?;

        Ok(())
    }
}

async fn zpool_monitor(
    log: Logger,
    zpool_name: ZpoolName,
    mut currently_managed_zpools_rx: CurrentlyManagedZpoolsReceiver,
    terminator: Arc<Terminator>,
) {
    loop {
        let current_zpools = currently_managed_zpools_rx.current_and_update();

        // Is the sled-agent still managing the zpool on which this Propolis
        // zone's root filesystem resides?
        if !current_zpools.contains(&zpool_name) {
            info!(
                log,
                "Propolis zone's root filesystem zpool is no longer managed, \
                 terminating it!"
            );
            terminator.request_termination(&log, VmmStateOwner::Runner);

            // We do not need to sit around and wait for the termination to
            // complete once it has been signalled, and can exit immediately.
            return;
        }

        if currently_managed_zpools_rx.changed().await.is_err() {
            warn!(log, "currently-managed zpool receiver closed!");
            return;
        }
    }
}

/// Timeout for stopping the instance gracefully.
///
/// When we send Propolis a put-state request to transition to
/// `Stopped`, we start this timer. If Propolis does not report back
/// that it has stopped the instance within `STOP_GRACE_PERIOD`
/// (plus any additional time spent waiting for the instance's configured
/// ACPI shutdown policy, where applicable), we will forcibly terminate
/// the VMM. This is to ensure that a totally stuck VMM does not prevent
/// the Propolis zone from being cleaned up.
///
/// The timeout is abandoned if a reboot request is accepted by propolis
/// while the instance was still gracefully stopping from a prior ACPI
/// shutdown request.
///
/// If a stop request *without* an ACPI shutdown timeout is received
/// while a prior ACPI shutdown timeout is running, the timeout becomes
/// the shorter of itself or `STOP_GRACE_PERIOD`.
#[derive(Default)]
struct UngracefulTermGraceTime(Option<UngracefulTermGraceTimeInner>);

struct UngracefulTermGraceTimeInner {
    timeout_duration: std::time::Duration,
    stop_timeout: Pin<Box<tokio::time::Sleep>>,
    method: InstanceShutdownPolicy,
}

impl UngracefulTermGraceTime {
    fn update(&mut self, method: InstanceShutdownPolicy) {
        let acpi_timeout = match method {
            InstanceShutdownPolicy::HardOff => 0u64,
            InstanceShutdownPolicy::PowerButton { timeout_secs } => {
                timeout_secs.into()
            }
        };

        let duration = Duration::from_secs(acpi_timeout)
            + InstanceRunner::STOP_GRACE_PERIOD;

        let new_sleep = Box::pin(tokio::time::sleep(duration));

        // Only start the stop timeout if there isn't one already, so that
        // additional requests to stop coming in don't reset the clock,
        // *unless* the prior timeout was for an ACPI shutdown and this is
        // a hard-stop request that would terminate sooner.
        if let Some(UngracefulTermGraceTimeInner {
            stop_timeout: old_sleep,
            method: old_method,
            ..
        }) = &self.0
        {
            if *old_method == InstanceShutdownPolicy::HardOff
                || method != InstanceShutdownPolicy::HardOff
                || new_sleep.deadline() > old_sleep.deadline()
            {
                return;
            }
        }

        self.0 = Some(UngracefulTermGraceTimeInner {
            method,
            stop_timeout: new_sleep,
            timeout_duration: duration,
        });
    }

    fn disarm(&mut self) {
        if let Some(UngracefulTermGraceTimeInner {
            method: InstanceShutdownPolicy::PowerButton { .. },
            ..
        }) = &self.0
        {
            self.0 = None;
        }
    }

    async fn stop_timeout_completed(&mut self) -> Duration {
        if let Some(UngracefulTermGraceTimeInner {
            stop_timeout,
            timeout_duration,
            ..
        }) = &mut self.0
        {
            stop_timeout.await;
            *timeout_duration
        } else {
            std::future::pending().await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fakes::nexus::{FakeNexusServer, ServerContext};
    use crate::instance_manager::VmmRegistrationDisallowedReason;
    use crate::metrics;
    use crate::nexus::make_nexus_client_with_port;
    use crate::vmm_reservoir::VmmReservoirManagerHandle;
    use assert_matches::assert_matches;
    use camino::Utf8PathBuf;
    use camino_tempfile::Utf8TempDir;
    use dropshot::HttpServer;
    use internal_dns_resolver::Resolver;
    use omicron_common::FileKv;
    use omicron_common::api::external::Hostname;
    use omicron_common::api::internal::shared::{
        DhcpConfig, PrivateIpConfig, SledIdentifiers,
    };
    use omicron_generation_kinds::Generation;

    use omicron_otel::trace_root;
    use omicron_test_utils::dev::poll::{CondCheckError, wait_for_condition};
    use omicron_uuid_kinds::ExternalZpoolUuid;
    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use propolis_client::ClientInfo;
    use propolis_client::types::{
        InstanceMigrateStatusResponse, InstanceStateMonitorResponse,
    };
    use sled_agent_config_reconciler::CurrentlyManagedZpoolsReceiver;
    use sled_agent_config_reconciler::UpdateDispositionReceiver;
    use sled_agent_types::attached_subnet::AttachedSubnetKind;
    use sled_agent_types::instance::ExternalIpv4Config;
    use sled_agent_types::instance::ExternalIpv6Config;
    use sled_agent_types::instance::InstanceEnsureBody;
    use sled_agent_types::instance::InstanceShutdownPolicy;
    use sled_agent_types::inventory::InstanceManagerStatus;
    use sled_agent_types::inventory::OmicronSledUpdateDisposition;
    use sled_agent_types::inventory::SourceNatConfigV6;
    use sled_agent_types::inventory::{
        CurrentUpdateDisposition, NetworkInterfaceKind,
    };
    use sled_agent_types_versions::v1;
    use std::collections::BTreeSet;
    use std::net::SocketAddrV6;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4};
    use std::str::FromStr;
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::watch::Receiver;
    use tokio::time::timeout;
    use transient_dns_server::TransientDnsServer;

    const TIMEOUT_DURATION: tokio::time::Duration =
        tokio::time::Duration::from_secs(30);

    // Make the Propolis ID const, so we can refer to it in tests that check the
    // zone name is included in requests to track the zone's links.
    const PROPOLIS_ID: Uuid =
        uuid::uuid!("e8e95a60-2aaf-4453-90e4-e0e58f126762");

    #[derive(Default, Clone, Debug)]
    enum ReceivedInstanceState {
        #[default]
        None,
        InstancePut(SledVmmState),
    }

    struct NexusServer {
        observed_runtime_state:
            tokio::sync::watch::Sender<ReceivedInstanceState>,
    }
    impl FakeNexusServer for NexusServer {
        fn cpapi_instances_put(
            &self,
            _propolis_id: PropolisUuid,
            new_runtime_state: v1::instance::SledVmmState,
        ) -> Result<(), omicron_common::api::external::Error> {
            // useless `Into`/`From` conversion is allowed here because
            // `v1::instance::SledVmmState` and `latest::instance::SledVmmState`
            // are *currently* the same type, but may not be forever...
            #[allow(clippy::useless_conversion)]
            let state = SledVmmState::from(new_runtime_state);
            self.observed_runtime_state
                .send(ReceivedInstanceState::InstancePut(state))
                .map_err(|_| {
                    omicron_common::api::external::Error::internal_error(
                        "couldn't send SledInstanceState to test driver",
                    )
                })
        }
    }

    struct FakeNexusParts {
        nexus_client: NexusClient,
        _nexus_server: HttpServer<ServerContext>,
        state_rx: Receiver<ReceivedInstanceState>,
        _dns_server: TransientDnsServer,
    }

    impl FakeNexusParts {
        async fn new(log: &Logger) -> Self {
            let (state_tx, state_rx) =
                tokio::sync::watch::channel(ReceivedInstanceState::None);

            let _nexus_server = crate::fakes::nexus::start_test_server(
                log.new(o!("component" => "FakeNexusServer")),
                Box::new(NexusServer { observed_runtime_state: state_tx }),
            );

            let _dns_server =
                crate::fakes::nexus::start_dns_server(&log, &_nexus_server)
                    .await;

            let resolver = Arc::new(
                Resolver::new_from_addrs(
                    log.clone(),
                    &_dns_server
                        .dns_server
                        .local_addresses()
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            );

            let nexus_client = make_nexus_client_with_port(
                &log,
                resolver,
                _nexus_server.local_addr().port(),
            );

            Self { nexus_client, _nexus_server, state_rx, _dns_server }
        }
    }

    // note the "mock" here is different from the vnic/zone contexts above.
    // this is actually running code for a dropshot server from propolis.
    // TODO: factor out, this is also in sled-agent-sim.
    fn propolis_mock_server(
        log: &Logger,
    ) -> (propolis_mock_server::Server, PropolisClient) {
        let propolis_bind_address =
            SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0); // allocate port
        let dropshot_config = propolis_mock_server::Config {
            bind_address: propolis_bind_address,
            ..Default::default()
        };
        info!(log, "Starting mock propolis-server...");

        let srv = propolis_mock_server::start(dropshot_config, log.clone())
            .expect("couldn't create mock propolis-server");
        let client = propolis_client::Client::new(&format!(
            "http://{}",
            srv.local_addr()
        ))
        .expect("failed to create propolis-client for mock propolis-server");

        (srv, client)
    }

    async fn propolis_mock_set_mode(
        client: &PropolisClient,
        mode: propolis_mock_server::MockMode,
    ) {
        let url = format!("{}/mock/mode", client.baseurl());
        client
            .client()
            .put(url)
            .json(&mode)
            .send()
            .await
            .expect("setting mock mode failed unexpectedly");
    }

    async fn propolis_mock_step(client: &PropolisClient) {
        let url = format!("{}/mock/step", client.baseurl());
        client
            .client()
            .put(url)
            .send()
            .await
            .expect("single-stepping mock server failed unexpectedly");
    }

    async fn instance_struct(
        log: &Logger,
        propolis_addr: SocketAddr,
        nexus_client: NexusClient,
        zones: Arc<illumos_utils::fakes::zone::Zones>,
        temp_dir: &str,
    ) -> (Instance, MetricsRx, ArchivedZoneRoots) {
        let id = InstanceUuid::new_v4();
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);

        let ticket = InstanceTicket::new_without_manager_for_test(propolis_id);

        let initial_state = fake_instance_initial_state(propolis_addr);

        let (services, rx, archived_zone_roots) =
            fake_instance_manager_services(log, nexus_client, zones, temp_dir)
                .await;

        let metadata = InstanceMetadata {
            silo_id: Uuid::new_v4(),
            project_id: Uuid::new_v4(),
        };
        let sled_identifiers = SledIdentifiers {
            rack_id: Uuid::new_v4(),
            sled_id: Uuid::new_v4(),
            model: "fake-model".into(),
            revision: 1,
            serial: "fake-serial".into(),
        };

        let instance = Instance::new(
            log.new(o!("component" => "Instance")),
            id,
            propolis_id,
            ticket,
            initial_state,
            services,
            sled_identifiers,
            metadata,
        )
        .unwrap();
        (instance, rx, archived_zone_roots)
    }

    fn fake_instance_initial_state(
        propolis_addr: SocketAddr,
    ) -> InstanceInitialState {
        use propolis_client::instance_spec::{
            Board, CpuTopology, InstanceSpec,
        };
        let spec = VmmSpec(InstanceSpec {
            board: Board {
                cpus: 1,
                memory_mb: 1024,
                chipset: Default::default(),
                guest_hv_interface: Default::default(),
                cpuid: None,
                cpu_topology: CpuTopology::legacy_single_thread_sockets(1),
            },
            components: Default::default(),
            smbios: None,
        });

        let external_ips = ExternalIpConfig {
            v6: Some(ExternalIpv6Config {
                source_nat: Some(
                    SourceNatConfigV6::new(Ipv6Addr::UNSPECIFIED, 0, 16383)
                        .unwrap(),
                ),
                ..Default::default()
            }),
            v4: None,
        };
        let local_config = InstanceSledLocalConfig {
            hostname: Hostname::from_str("bert").unwrap(),
            nics: vec![],
            external_ips,
            multicast_groups: vec![],
            firewall_rules: vec![],
            dhcp_config: DhcpConfig {
                dns_servers: vec![],
                host_domain: None,
                search_domains: vec![],
            },
            delegated_zvols: vec![],
            attached_subnets: IdOrdMap::new(),
            primary_nic_mtu: None,
        };

        InstanceInitialState {
            vmm_spec: spec,
            local_config,
            vmm_runtime: VmmRuntimeState {
                state: VmmState::Starting,
                generation: Generation::new(),
                time_updated: Default::default(),
            },
            propolis_addr,
            migration_id: None,
        }
    }

    /// Build an `InstanceEnsureBody` (and matching `SledIdentifiers`) suitable
    /// for registering a VMM with an `InstanceManager`.
    fn fake_instance_ensure_body(
        instance_id: InstanceUuid,
        propolis_addr: SocketAddr,
    ) -> (InstanceEnsureBody, SledIdentifiers) {
        let InstanceInitialState {
            vmm_spec,
            local_config,
            vmm_runtime,
            propolis_addr,
            migration_id: _,
        } = fake_instance_initial_state(propolis_addr);

        let metadata = InstanceMetadata {
            silo_id: Uuid::new_v4(),
            project_id: Uuid::new_v4(),
        };
        let sled_identifiers = SledIdentifiers {
            rack_id: Uuid::new_v4(),
            sled_id: Uuid::new_v4(),
            model: "fake-model".into(),
            revision: 1,
            serial: "fake-serial".into(),
        };

        (
            InstanceEnsureBody {
                vmm_spec,
                local_config,
                instance_id,
                migration_id: None,
                vmm_runtime,
                propolis_addr,
                metadata,
            },
            sled_identifiers,
        )
    }

    /// A propolis address for tests that never start their VMMs. Neither
    /// registering a VMM nor terminating a never-started VMM contact propolis.
    fn dummy_propolis_addr() -> SocketAddr {
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 12400, 0, 0))
    }

    // Helper alias for the receive-side of the metrics request queue.
    type MetricsRx = mpsc::Receiver<metrics::Message>;

    type ArchivedZoneRoots = Arc<std::sync::Mutex<Vec<Utf8PathBuf>>>;

    async fn fake_instance_manager_services(
        log: &Logger,
        nexus_client: NexusClient,
        zones: Arc<illumos_utils::fakes::zone::Zones>,
        temp_dir: &str,
    ) -> (InstanceManagerServices, MetricsRx, ArchivedZoneRoots) {
        let vnic_allocator = VnicAllocator::new(
            "Instance",
            Etherstub("mystub".to_string()),
            illumos_utils::fakes::dladm::Dladm::new(),
        );
        let port_manager = PortManager::new(
            log.new(o!("component" => "PortManager")),
            Ipv6Addr::new(0xfd00, 0x1de, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01),
        );

        let fake_zpool = ZpoolName::External(ExternalZpoolUuid::new_v4());
        let available_datasets_rx =
            AvailableDatasetsReceiver::fake_in_tempdir_for_tests(fake_zpool);

        let (metrics_queue, rx) = MetricsRequestQueue::for_test();
        let (former_zone_root_archiver, archived_zone_roots) =
            FormerZoneRootArchiver::recording(log);
        let services = InstanceManagerServices {
            nexus_client,
            vnic_allocator,
            port_manager,
            available_datasets_rx,
            zone_builder_factory: ZoneBuilderFactory::fake(
                Some(temp_dir),
                zones,
            ),
            metrics_queue,
            currently_managed_zpools_rx:
                CurrentlyManagedZpoolsReceiver::fake_static(std::iter::once(
                    fake_zpool,
                )),
            former_zone_root_archiver,
        };
        (services, rx, archived_zone_roots)
    }

    /// Holds assorted objects that are needed to test an Instance and its
    /// interactions with other parts of the system (e.g. Nexus and metrics).
    #[allow(dead_code)]
    struct InstanceTestObjects {
        nexus: FakeNexusParts,
        _temp_guard: Utf8TempDir,
        instance_manager: crate::instance_manager::InstanceManager,
        metrics_rx: MetricsRx,
    }

    impl InstanceTestObjects {
        async fn new(log: &slog::Logger) -> Self {
            Self::new_with_disposition_rx(
                log,
                UpdateDispositionReceiver::fake_static(
                    OmicronSledUpdateDisposition::Available,
                ),
            )
            .await
        }

        async fn new_with_disposition_rx(
            log: &slog::Logger,
            update_disposition_rx: UpdateDispositionReceiver,
        ) -> Self {
            let nexus = FakeNexusParts::new(&log).await;
            let temp_guard = Utf8TempDir::new().unwrap();
            let (services, metrics_rx, _archived_zone_roots) =
                fake_instance_manager_services(
                    log,
                    nexus.nexus_client.clone(),
                    illumos_utils::fakes::zone::Zones::new(),
                    temp_guard.path().as_str(),
                )
                .await;

            let InstanceManagerServices {
                nexus_client,
                vnic_allocator,
                port_manager,
                available_datasets_rx,
                zone_builder_factory,
                metrics_queue,
                currently_managed_zpools_rx,
                former_zone_root_archiver,
            } = services;

            let vmm_reservoir_manager =
                VmmReservoirManagerHandle::stub_for_test();
            let instance_manager =
                crate::instance_manager::InstanceManager::new_inner(
                    log.new(o!("component" => "InstanceManager")),
                    nexus_client,
                    vnic_allocator,
                    port_manager,
                    currently_managed_zpools_rx,
                    available_datasets_rx,
                    zone_builder_factory,
                    vmm_reservoir_manager,
                    metrics_queue,
                    update_disposition_rx,
                    former_zone_root_archiver,
                )
                .unwrap();

            Self {
                nexus,
                _temp_guard: temp_guard,
                instance_manager,
                metrics_rx,
            }
        }
    }

    #[tokio::test]
    async fn test_instance_create_events_normal() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_create_events_normal",
        );
        let log = logctx.log.new(o!(FileKv));

        let (propolis_server, _propolis_client) = propolis_mock_server(&log);
        let propolis_addr = propolis_server.local_addr();

        let FakeNexusParts {
            nexus_client,
            mut state_rx,
            _dns_server,
            _nexus_server,
        } = FakeNexusParts::new(&log).await;

        let temp_guard = Utf8TempDir::new().unwrap();

        let (inst, mut metrics_rx, _archived_zone_roots) = timeout(
            TIMEOUT_DURATION,
            instance_struct(
                &log,
                propolis_addr,
                nexus_client,
                illumos_utils::fakes::zone::Zones::new(),
                temp_guard.path().as_str(),
            ),
        )
        .await
        .expect("timed out creating Instance struct");

        let (put_tx, put_rx) = oneshot::channel();

        // pretending we're InstanceManager::ensure_state, start our "instance"
        // (backed by fakes and propolis_mock_server)
        inst.put_state(put_tx, VmmStateRequested::Running)
            .expect("failed to send Instance::put_state");

        // even though we ignore this result at instance creation time in
        // practice (to avoid request timeouts), in this test let's make sure
        // it actually completes.
        timeout(TIMEOUT_DURATION, put_rx)
            .await
            .expect("timed out waiting for Instance::put_state result")
            .expect("failed to receive Instance::put_state result")
            .expect("Instance::put_state failed");

        timeout(
            TIMEOUT_DURATION,
            state_rx.wait_for(|maybe_state| match maybe_state {
                ReceivedInstanceState::InstancePut(sled_inst_state) => {
                    sled_inst_state.vmm_state.state == VmmState::Running
                }
                _ => false,
            }),
        )
        .await
        .expect("timed out waiting for InstanceState::Running in FakeNexus")
        .expect("failed to receive FakeNexus' InstanceState");

        // We should have received exactly one message on the metrics request
        // queue, for the control VNIC. The instance has no OPTE ports.
        let message =
            metrics_rx.try_recv().expect("Should have received a message");
        let zone_name =
            propolis_zone_name(&PropolisUuid::from_untyped_uuid(PROPOLIS_ID));
        assert_eq!(
            message,
            metrics::Message::TrackVnic {
                zone_name,
                name: "oxControlInstance0".into(),
            },
            "Expected instance zone to send a message on its metrics \
            request queue, asking to track its control VNIC",
        );
        metrics_rx
            .try_recv()
            .expect_err("The metrics request queue should have one message");

        logctx.cleanup_successful();
    }

    // tests around dropshot request timeouts during the blocking propolis setup
    #[test]
    fn test_instance_create_timeout_while_starting_propolis() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_create_timeout_while_starting_propolis",
        );
        let log = logctx.log.new(o!(FileKv));
        let temp_guard = Utf8TempDir::new().unwrap();

        // Use a manual runtime so that `temp_guard` outlives it.
        //
        // The runner task's `setup_propolis_zone` calls `tokio::fs::write`
        // (which uses `spawn_blocking`) to write zone config files. This
        // test times out before the runner finishes, so the blocking write
        // may still be in-flight when the test drops its locals. If
        // `temp_guard` drops while the blocking thread is writing,
        // `remove_dir_all` can race and fail silently, leaking files.
        //
        // Dropping the runtime first drains the blocking thread pool,
        // ensuring the write completes before `temp_guard` cleans up.
        //
        // See: https://github.com/oxidecomputer/omicron/issues/10063
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let FakeNexusParts {
                nexus_client,
                state_rx,
                _dns_server,
                _nexus_server,
            } = FakeNexusParts::new(&log).await;

            let (inst, _, _) = timeout(
                TIMEOUT_DURATION,
                instance_struct(
                    &log,
                    // we want to test propolis not ever coming up
                    SocketAddr::V6(SocketAddrV6::new(
                        Ipv6Addr::LOCALHOST,
                        1,
                        0,
                        0,
                    )),
                    nexus_client,
                    illumos_utils::fakes::zone::Zones::new(),
                    temp_guard.path().as_str(),
                ),
            )
            .await
            .expect("timed out creating Instance struct");

            let (put_tx, put_rx) = oneshot::channel();

            tokio::time::pause();

            // pretending we're InstanceManager::ensure_state, try in vain
            // to start our "instance", but no propolis server is running
            inst.put_state(put_tx, VmmStateRequested::Running)
                .expect("failed to send Instance::put_state");

            let timeout_fut = timeout(TIMEOUT_DURATION, put_rx);

            tokio::time::advance(TIMEOUT_DURATION).await;

            tokio::time::resume();

            timeout_fut.await.expect_err(
                "*should've* timed out waiting for \
                 Instance::put_state, but didn't?",
            );

            if let ReceivedInstanceState::InstancePut(SledVmmState {
                vmm_state: VmmRuntimeState { state: VmmState::Running, .. },
                ..
            }) = state_rx.borrow().to_owned()
            {
                panic!(
                    "Nexus's InstanceState should never have reached \
                     running if zone creation timed out"
                );
            }
        });

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_instance_start_trace() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_start_trace",
        );
        let log = logctx.log.new(o!(FileKv));
        let exporter = InMemorySpanExporter::default();
        omicron_otel::install(
            SdkTracerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .build(),
        )
        .unwrap();

        let test_objects = InstanceTestObjects::new(&log).await;
        let (propolis_server, _propolis_client) =
            propolis_mock_server(&logctx.log);
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);
        let (ensure_body, sled_identifiers) = fake_instance_ensure_body(
            InstanceUuid::new_v4(),
            propolis_server.local_addr(),
        );
        let manager = &test_objects.instance_manager;
        manager
            .ensure_registered(propolis_id, ensure_body, sled_identifiers)
            .await
            .unwrap();
        trace_root("root", async {
            manager
                .ensure_state(propolis_id, VmmStateRequested::Running)
                .await
                .unwrap();
            Ok(())
        })
        .await
        .unwrap();

        let running = "publish_vmm_state Running";
        wait_for_condition(
            || async {
                let spans = exporter.get_finished_spans().unwrap();
                if spans.iter().any(|span| span.name == running) {
                    Ok(())
                } else {
                    Err(CondCheckError::<()>::NotYet { status: None })
                }
            },
            &Duration::from_millis(10),
            &TIMEOUT_DURATION,
        )
        .await
        .unwrap();

        let spans = exporter.get_finished_spans().unwrap();
        let find = |name| {
            spans
                .iter()
                .find(|span| span.name == name)
                .unwrap_or_else(|| panic!("missing span {name:?}"))
        };
        for (name, parent) in [
            ("install_zone", "root"),
            ("boot_zone", "root"),
            ("zoneadm boot", "boot_zone"),
            ("wait_for_single_user", "boot_zone"),
            ("wait_for_propolis_http", "root"),
            ("propolis instance_ensure", "root"),
            ("propolis instance_state_put", "root"),
            (running, "root"),
        ] {
            assert_eq!(
                find(name).parent_span_id,
                find(parent).span_context.span_id()
            );
        }

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_instance_manager_creation() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_creation",
        );
        let log = logctx.log.new(o!(FileKv));

        let mut test_objects = InstanceTestObjects::new(&log).await;

        let (propolis_server, _propolis_client) =
            propolis_mock_server(&logctx.log);
        let propolis_addr = propolis_server.local_addr();

        let instance_id = InstanceUuid::new_v4();
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);
        let (ensure_body, sled_identifiers) =
            fake_instance_ensure_body(instance_id, propolis_addr);

        test_objects
            .instance_manager
            .ensure_registered(propolis_id, ensure_body, sled_identifiers)
            .await
            .unwrap();

        test_objects
            .instance_manager
            .ensure_state(propolis_id, VmmStateRequested::Running)
            .await
            .unwrap();

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Running
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect("timed out waiting for InstanceState::Running in FakeNexus")
        .expect("failed to receive FakeNexus' InstanceState");

        // We should have received exactly one message on the metrics request
        // queue, for the control VNIC. The instance has no OPTE ports.
        let message = test_objects
            .metrics_rx
            .try_recv()
            .expect("Should have received a message");
        let zone_name = propolis_zone_name(&propolis_id);
        assert_eq!(
            message,
            metrics::Message::TrackVnic {
                zone_name,
                name: "oxControlInstance0".into(),
            },
            "Expected instance zone to send a message on its metrics \
            request queue, asking to track its control VNIC",
        );
        test_objects
            .metrics_rx
            .try_recv()
            .expect_err("The metrics request queue should have one message");

        logctx.cleanup_successful();
    }

    // Tests a scenario in which a propolis-server process fails to stop in a
    // timely manner (i.e. it's gotten stuck somehow). This test asserts that
    // the sled-agent will eventually forcibly terminate the VMM process, tear
    // down the zone, and tell Nexus that the VMM has been destroyed, even
    // if Propolis can't shut itself down nicely.
    #[tokio::test]
    async fn test_instance_manager_stop_timeout() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_stop_timeout",
        );
        let log = logctx.log.new(o!(FileKv));

        let mut test_objects = InstanceTestObjects::new(&log).await;

        let (propolis_server, propolis_client) =
            propolis_mock_server(&logctx.log);
        let propolis_addr = propolis_server.local_addr();

        let instance_id = InstanceUuid::new_v4();
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);
        let (ensure_body, sled_identifiers) =
            fake_instance_ensure_body(instance_id, propolis_addr);

        test_objects
            .instance_manager
            .ensure_registered(propolis_id, ensure_body, sled_identifiers)
            .await
            .unwrap();

        test_objects
            .instance_manager
            .ensure_state(propolis_id, VmmStateRequested::Running)
            .await
            .unwrap();

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Running
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect("timed out waiting for InstanceState::Running in FakeNexus")
        .expect("failed to receive VmmState' InstanceState");

        // Place the mock propolis in single-step mode.
        propolis_mock_set_mode(
            &propolis_client,
            propolis_mock_server::MockMode::SingleStep,
        )
        .await;

        // Request the VMM stop
        test_objects
            .instance_manager
            .ensure_state(
                propolis_id,
                VmmStateRequested::Stopped {
                    method: InstanceShutdownPolicy::HardOff,
                },
            )
            .await
            .unwrap();

        // Single-step once.
        propolis_mock_step(&propolis_client).await;

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Stopping
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect("timed out waiting for VmmState::Stopping in FakeNexus")
        .expect("failed to receive FakeNexus' InstanceState");

        // NOW WE STOP ADVANCING THE MOCK PROPOLIS STATE MACHINE --- IT WILL
        // NEVER REACH `Stopped`.

        // Now, pause time and advance the Tokio clock past the stop grace
        // period. This should cause the stop timeout to fire, without requiring
        // the test to actually wait for ten minutes.
        tokio::time::pause();
        tokio::time::advance(
            super::InstanceRunner::STOP_GRACE_PERIOD + Duration::from_secs(1),
        )
        .await;
        tokio::time::resume();

        // The timeout should now fire and sled-agent will murder propolis,
        // allowing the zone to be destroyed.

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Destroyed
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect("timed out waiting for VmmState::Destroyed in FakeNexus")
        .expect("failed to receive FakeNexus' InstanceState");

        logctx.cleanup_successful();
    }

    // Tests a scenario in which an ACPI shutdown is followed by a Reboot.
    // This test asserts that the sled-agent will *not* forcibly terminate
    // the VMM process if we have made its post-shutdown fate a reboot.
    #[tokio::test]
    async fn test_instance_manager_disarm_acpistop_timeout_on_reboot() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_acpistop_timeout_on_reboot",
        );
        let log = logctx.log.new(o!(FileKv));

        let mut test_objects = InstanceTestObjects::new(&log).await;

        let (propolis_server, propolis_client) =
            propolis_mock_server(&logctx.log);
        let propolis_addr = propolis_server.local_addr();

        let instance_id = InstanceUuid::new_v4();
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);
        let (ensure_body, sled_identifiers) =
            fake_instance_ensure_body(instance_id, propolis_addr);

        test_objects
            .instance_manager
            .ensure_registered(propolis_id, ensure_body, sled_identifiers)
            .await
            .unwrap();

        test_objects
            .instance_manager
            .ensure_state(propolis_id, VmmStateRequested::Running)
            .await
            .unwrap();

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Running
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect("timed out waiting for InstanceState::Running in FakeNexus")
        .expect("failed to receive VmmState' InstanceState");

        // Place the mock propolis in single-step mode.
        propolis_mock_set_mode(
            &propolis_client,
            propolis_mock_server::MockMode::SingleStep,
        )
        .await;

        // Request the VMM stop, with a timeout
        test_objects
            .instance_manager
            .ensure_state(
                propolis_id,
                VmmStateRequested::Stopped {
                    method: InstanceShutdownPolicy::PowerButton {
                        timeout_secs: 1.try_into().unwrap(),
                    },
                },
            )
            .await
            .unwrap();

        // Single-step once.
        propolis_mock_step(&propolis_client).await;

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Stopping
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect("timed out waiting for VmmState::Stopping in FakeNexus")
        .expect("failed to receive FakeNexus' InstanceState");

        // NOW WE STOP ADVANCING THE MOCK PROPOLIS STATE MACHINE --- IT WILL
        // NEVER REACH `Stopped`.

        // Request the VMM reboot that should abandon the stop timeout
        test_objects
            .instance_manager
            .ensure_state(
                propolis_id,
                VmmStateRequested::Reboot {
                    method: InstanceShutdownPolicy::HardOff,
                },
            )
            .await
            .expect("failed to send reboot request");

        // Now, pause time and advance the Tokio clock past the stop grace
        // period. This *would* cause the stop timeout to fire, without requiring
        // the test to actually wait for ten minutes.
        tokio::time::pause();
        tokio::time::advance(
            super::InstanceRunner::STOP_GRACE_PERIOD + Duration::from_secs(2),
        )
        .await;
        tokio::time::resume();

        timeout(
            TIMEOUT_DURATION,
            test_objects.nexus.state_rx.wait_for(
                |maybe_state| match maybe_state {
                    ReceivedInstanceState::InstancePut(sled_inst_state) => {
                        sled_inst_state.vmm_state.state == VmmState::Destroyed
                    }
                    _ => false,
                },
            ),
        )
        .await
        .expect_err(
            "Should have timed out waiting for VmmState::Destroyed \
            in FakeNexus (after canceled stop timeout)",
        );

        logctx.cleanup_successful();
    }

    /// Register (or idempotently re-register) a VMM with the test objects'
    /// `InstanceManager`, using a dummy propolis address.
    async fn try_ensure_registered(
        test_objects: &InstanceTestObjects,
        propolis_id: PropolisUuid,
        instance_id: InstanceUuid,
    ) -> Result<SledVmmState, crate::instance_manager::Error> {
        let (ensure_body, sled_identifiers) =
            fake_instance_ensure_body(instance_id, dummy_propolis_addr());
        test_objects
            .instance_manager
            .ensure_registered(propolis_id, ensure_body, sled_identifiers)
            .await
    }

    /// Wait (with a timeout) until the `InstanceManager`'s status satisfies
    /// `pred`.
    async fn wait_for_status(
        instance_manager: &crate::instance_manager::InstanceManager,
        pred: fn(&InstanceManagerStatus) -> bool,
    ) {
        wait_for_condition(
            || async {
                let status = instance_manager.status();
                if pred(&status) {
                    Ok(())
                } else {
                    Err(CondCheckError::<()>::NotYet {
                        status: Some(format!("current status: {status:?}")),
                    })
                }
            },
            &Duration::from_millis(100),
            &TIMEOUT_DURATION,
        )
        .await
        .expect("timed out waiting for expected job status");
    }

    #[tokio::test]
    async fn test_instance_manager_rejects_registration_while_evacuating() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_rejects_registration_while_evacuating",
        );
        let log = logctx.log.new(o!(FileKv));

        let (disposition_rx, _disposition_tx) =
            UpdateDispositionReceiver::fake_dynamic(
                CurrentUpdateDisposition::Known(
                    OmicronSledUpdateDisposition::Evacuating,
                ),
            );
        let test_objects =
            InstanceTestObjects::new_with_disposition_rx(&log, disposition_rx)
                .await;

        let err = try_ensure_registered(
            &test_objects,
            PropolisUuid::new_v4(),
            InstanceUuid::new_v4(),
        )
        .await
        .expect_err("registration should be rejected while evacuating");
        assert_matches!(
            err,
            crate::instance_manager::Error::VmmRegistrationDisallowed(
                VmmRegistrationDisallowedReason::SledEvacuating
            )
        );

        let status = test_objects.instance_manager.status();
        assert_eq!(status.num_registered_vmms, 0);
        assert_eq!(
            status.update_disposition,
            CurrentUpdateDisposition::Known(
                OmicronSledUpdateDisposition::Evacuating
            )
        );

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_instance_manager_rejects_registration_before_config_loaded() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_rejects_registration_before_config_loaded",
        );
        let log = logctx.log.new(o!(FileKv));

        let (disposition_rx, disposition_tx) =
            UpdateDispositionReceiver::fake_dynamic(
                CurrentUpdateDisposition::ConfigNotAvailable,
            );
        let test_objects =
            InstanceTestObjects::new_with_disposition_rx(&log, disposition_rx)
                .await;

        let propolis_id = PropolisUuid::new_v4();
        let instance_id = InstanceUuid::new_v4();

        let err =
            try_ensure_registered(&test_objects, propolis_id, instance_id)
                .await
                .expect_err(
                    "registration should be rejected before a config loads",
                );
        assert_matches!(
            err,
            crate::instance_manager::Error::VmmRegistrationDisallowed(
                VmmRegistrationDisallowedReason::ConfigNotYetLoaded
            )
        );

        // "Load" a config marking the sled available, then wait until the
        // runner has observed it before retrying: the disposition change is
        // asynchronous relative to the request queue.
        disposition_tx.set(CurrentUpdateDisposition::Known(
            OmicronSledUpdateDisposition::Available,
        ));
        wait_for_status(&test_objects.instance_manager, |status| {
            status.update_disposition
                == CurrentUpdateDisposition::Known(
                    OmicronSledUpdateDisposition::Available,
                )
        })
        .await;

        try_ensure_registered(&test_objects, propolis_id, instance_id)
            .await
            .expect("registration should succeed once the sled is available");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 1
        })
        .await;

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_instance_manager_allows_existing_vmm_while_evacuating() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_allows_existing_vmm_while_evacuating",
        );
        let log = logctx.log.new(o!(FileKv));

        let (disposition_rx, disposition_tx) =
            UpdateDispositionReceiver::fake_dynamic(
                CurrentUpdateDisposition::Known(
                    OmicronSledUpdateDisposition::Available,
                ),
            );
        let test_objects =
            InstanceTestObjects::new_with_disposition_rx(&log, disposition_rx)
                .await;

        let propolis_id_a = PropolisUuid::new_v4();
        let instance_id_a = InstanceUuid::new_v4();
        try_ensure_registered(&test_objects, propolis_id_a, instance_id_a)
            .await
            .expect("registration should succeed while available");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 1
        })
        .await;

        disposition_tx.set(CurrentUpdateDisposition::Known(
            OmicronSledUpdateDisposition::Evacuating,
        ));
        wait_for_status(&test_objects.instance_manager, |status| {
            status.update_disposition
                == CurrentUpdateDisposition::Known(
                    OmicronSledUpdateDisposition::Evacuating,
                )
        })
        .await;

        // Idempotent re-registration of an existing VMM must still succeed
        // while evacuating...
        try_ensure_registered(&test_objects, propolis_id_a, instance_id_a)
            .await
            .expect("re-registration should succeed while evacuating");
        assert_eq!(
            test_objects.instance_manager.status().num_registered_vmms,
            1
        );

        // ...but a new VMM must be rejected.
        let propolis_id_b = PropolisUuid::new_v4();
        let instance_id_b = InstanceUuid::new_v4();
        let err =
            try_ensure_registered(&test_objects, propolis_id_b, instance_id_b)
                .await
                .expect_err(
                    "new registration should be rejected while evacuating",
                );
        assert_matches!(
            err,
            crate::instance_manager::Error::VmmRegistrationDisallowed(
                VmmRegistrationDisallowedReason::SledEvacuating
            )
        );
        assert_eq!(
            test_objects.instance_manager.status().num_registered_vmms,
            1
        );

        // Flip back to available; the new VMM can now register.
        disposition_tx.set(CurrentUpdateDisposition::Known(
            OmicronSledUpdateDisposition::Available,
        ));
        wait_for_status(&test_objects.instance_manager, |status| {
            status.update_disposition
                == CurrentUpdateDisposition::Known(
                    OmicronSledUpdateDisposition::Available,
                )
        })
        .await;
        try_ensure_registered(&test_objects, propolis_id_b, instance_id_b)
            .await
            .expect("registration should succeed once available again");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 2
        })
        .await;

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_instance_manager_vmm_count_tracks_registration() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_vmm_count_tracks_registration",
        );
        let log = logctx.log.new(o!(FileKv));

        let test_objects = InstanceTestObjects::new(&log).await;

        let propolis_id_a = PropolisUuid::new_v4();
        let instance_id_a = InstanceUuid::new_v4();
        try_ensure_registered(&test_objects, propolis_id_a, instance_id_a)
            .await
            .expect("registration A should succeed");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 1
        })
        .await;

        let propolis_id_b = PropolisUuid::new_v4();
        try_ensure_registered(
            &test_objects,
            propolis_id_b,
            InstanceUuid::new_v4(),
        )
        .await
        .expect("registration B should succeed");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 2
        })
        .await;

        // Idempotent re-registration doesn't change the count.
        try_ensure_registered(&test_objects, propolis_id_a, instance_id_a)
            .await
            .expect("re-registration A should succeed");
        assert_eq!(
            test_objects.instance_manager.status().num_registered_vmms,
            2
        );

        test_objects
            .instance_manager
            .ensure_unregistered(propolis_id_a)
            .await
            .expect("unregistration A should succeed");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 1
        })
        .await;

        test_objects
            .instance_manager
            .ensure_unregistered(propolis_id_b)
            .await
            .expect("unregistration B should succeed");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 0
        })
        .await;

        logctx.cleanup_successful();
    }

    /// Concurrent unregistrations of the same VMM must all complete
    /// successfully, and must not hang forever.
    #[tokio::test]
    async fn test_instance_manager_concurrent_unregister() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_instance_manager_concurrent_unregister",
        );
        let log = logctx.log.new(o!(FileKv));

        let test_objects = InstanceTestObjects::new(&log).await;

        let propolis_id = PropolisUuid::new_v4();
        try_ensure_registered(
            &test_objects,
            propolis_id,
            InstanceUuid::new_v4(),
        )
        .await
        .expect("registration should succeed");
        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 1
        })
        .await;

        let manager = &test_objects.instance_manager;
        let (rsp1, rsp2) = tokio::time::timeout(TIMEOUT_DURATION, async {
            tokio::join!(
                manager.ensure_unregistered(propolis_id),
                manager.ensure_unregistered(propolis_id),
            )
        })
        .await
        .expect("concurrent ensure_unregistered requests must all complete");

        let states = [rsp1, rsp2].map(|rsp| {
            rsp.expect("both ensure_unregistered requests should succeed")
                .updated_runtime
                .map(|state| state.vmm_state.state)
        });

        // Whether or not a final state was received will depend on whether the
        // `InstanceManager` has received the request to unregister the VMM's
        // `InstanceTicket` or not. It's fine if *one* of the requests only
        // arrived after that occurred, but the one that won the race and
        // actually resulted in the VMM's termination should get to see its
        // terminal state.
        assert!(
            states.iter().any(Option::is_some),
            "at least one ensure_unregistered request must receive the VMM's \
             terminal state: {states:?}"
        );
        for state in states.iter().flatten() {
            assert_eq!(*state, VmmState::Failed, "states: {states:?}");
        }

        wait_for_status(&test_objects.instance_manager, |status| {
            status.num_registered_vmms == 0
        })
        .await;

        // Once the VMM is gone, unregistering it again is a no-op.
        let rsp = manager
            .ensure_unregistered(propolis_id)
            .await
            .expect("unregistering an absent VMM should succeed");
        assert!(rsp.updated_runtime.is_none());

        logctx.cleanup_successful();
    }

    struct TestInstanceRunner {
        runner_task: tokio::task::JoinHandle<()>,
        state_rx: tokio::sync::watch::Receiver<ReceivedInstanceState>,
        terminator: Arc<Terminator>,
        monitor_tx: mpsc::Sender<InstanceMonitorMessage>,
        cmd_tx: mpsc::Sender<InstanceRequest>,
        remove_rx: mpsc::UnboundedReceiver<
            crate::instance_manager::InstanceDeregisterRequest,
        >,

        // Hold onto all of the test doubles that the instance runner will end
        // up communicating with, even though the tests may not interact with
        // them directly.
        _nexus_server: HttpServer<ServerContext>,
        _dns_server: TransientDnsServer,
    }

    impl TestInstanceRunner {
        async fn new(log: &slog::Logger) -> Self {
            let FakeNexusParts {
                nexus_client,
                _nexus_server,
                state_rx,
                _dns_server,
            } = FakeNexusParts::new(&log).await;

            let temp_guard = Utf8TempDir::new().unwrap();
            let (services, _metrics_rx, _archived_zone_roots) =
                fake_instance_manager_services(
                    &log,
                    nexus_client,
                    illumos_utils::fakes::zone::Zones::new(),
                    temp_guard.path().as_str(),
                )
                .await;
            let propolis_id = PropolisUuid::new_v4();
            let instance_id = InstanceUuid::new_v4();
            let propolis_addr = SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::new(127, 0, 0, 1),
                12400,
            ));

            let initial_state = fake_instance_initial_state(propolis_addr);

            let (monitor_tx, monitor_rx) = mpsc::channel(1);
            let (cmd_tx, cmd_rx) = mpsc::channel(QUEUE_SIZE);
            let (remove_tx, remove_rx) = mpsc::unbounded_channel();
            let ticket = InstanceTicket::new(propolis_id, remove_tx);

            let metadata = InstanceMetadata {
                silo_id: Uuid::new_v4(),
                project_id: Uuid::new_v4(),
            };
            let sled_identifiers = SledIdentifiers {
                rack_id: Uuid::new_v4(),
                sled_id: Uuid::new_v4(),
                model: "fake-model".into(),
                revision: 1,
                serial: "fake-serial".into(),
            };
            let runner_log = log.new(o!(
                "component" => "TestInstanceRunner",
                "instance_id" => instance_id.to_string(),
                "propolis_id" => propolis_id.to_string(),
            ));
            let runner = InstanceRunner::new(
                runner_log,
                instance_id,
                propolis_id,
                initial_state,
                services,
                sled_identifiers,
                metadata,
                cmd_rx,
                monitor_tx.clone(),
                monitor_rx,
            )
            .expect("constructed instance runner");
            let terminator = runner.terminator.clone();

            let runner_task = tokio::spawn(runner.run(ticket));

            Self {
                runner_task,
                state_rx,
                terminator,
                monitor_tx,
                cmd_tx,
                remove_rx,
                _nexus_server,
                _dns_server,
            }
        }
    }

    #[tokio::test]
    async fn test_destroy_published_when_instance_removed() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_destroy_published_before_instanced_removed",
        );
        let log = logctx.log.new(o!(FileKv));

        let TestInstanceRunner {
            runner_task,
            state_rx,
            terminator: _terminator,
            monitor_tx,
            cmd_tx,
            mut remove_rx,
            _nexus_server,
            _dns_server,
        } = TestInstanceRunner::new(&log).await;

        let (resp_tx, resp_rx) = oneshot::channel();
        monitor_tx
            .send(InstanceMonitorMessage {
                update: InstanceMonitorUpdate::State(
                    InstanceStateMonitorResponse {
                        gen_: 5,
                        migration: InstanceMigrateStatusResponse {
                            migration_in: None,
                            migration_out: None,
                        },
                        state: propolis_client::types::InstanceState::Destroyed,
                    },
                ),
                tx: resp_tx,
            })
            .await
            .unwrap();

        // Since the fake VMM is gone, the monitor should be told to exit...
        let resp = resp_rx.await.unwrap();
        assert!(resp.is_break());

        // ...and the runner should advise the instance manager to remove this
        // instance from its table before it tries to return.
        assert!(remove_rx.recv().await.is_some());

        // By the time the "remove this instance" message arrives, the runner
        // should have published the Destroyed VM state.
        //
        // NOTE: Strictly speaking the expected behavior is that the runner will
        // publish state to Nexus *before* it removes the instance from the
        // table, so that there is no window where the instance is gone but
        // Nexus has yet to be told about the terminal VMM state. But these
        // messages are sent to different channels, so it's possible here that
        // the runner requested removal and then published the Destroyed state
        // quickly enough to satisfy this check. But this at least tests that
        // this window, if it exists, is very small.
        let state = state_rx.borrow().clone();
        let ReceivedInstanceState::InstancePut(state) = state else {
            panic!("unexpected ReceivedInstanceState variant {state:?}");
        };

        assert_eq!(state.vmm_state.state, VmmState::Destroyed);

        // Make sure the runner actually runs to completion once its command
        // channel is dropped. (This simulates what happens when the "real"
        // instance manager is asked to remove a record from its VMM table.)
        drop(cmd_tx);
        let _ = runner_task.await;

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_failed_published_when_zone_gone() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_failed_published_when_zone_gone",
        );
        let log = logctx.log.new(o!(FileKv));

        let TestInstanceRunner {
            runner_task: _rt,
            state_rx,
            terminator: _terminator,
            monitor_tx,
            cmd_tx: _ct,
            mut remove_rx,
            _nexus_server,
            _dns_server,
        } = TestInstanceRunner::new(&log).await;

        let (resp_tx, resp_rx) = oneshot::channel();
        monitor_tx
            .send(InstanceMonitorMessage {
                update: InstanceMonitorUpdate::ZoneGone,
                tx: resp_tx,
            })
            .await
            .unwrap();

        // The "zone gone" message should cause the VMM to be moved to Failed
        // and removed from the instance table.
        let resp = resp_rx.await.unwrap();
        assert!(resp.is_break());
        assert!(remove_rx.recv().await.is_some());
        let state = state_rx.borrow().clone();
        let ReceivedInstanceState::InstancePut(state) = state else {
            panic!("unexpected ReceivedInstanceState variant {state:?}");
        };

        assert_eq!(state.vmm_state.state, VmmState::Failed);
        logctx.cleanup_successful();
    }

    // Test that we correctly clean up a running zone if we fail to start an
    // instance.
    //
    // This is a regression test for
    // https://github.com/oxidecomputer/omicron/issues/7726. It ensures that we
    // correctly destroy a running zone under the following circumstances:
    //
    // - We've created and booted the zone
    // - We've started Propolis, and the HTTP server is running
    // - We fail to send an instance ensure request to Propolis.
    #[tokio::test]
    async fn test_cleanup_zone_when_failing_to_start_instance() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_cleanup_zone_when_failing_to_start_instance",
        );
        let log = logctx.log.new(o!(FileKv));

        let (propolis_server, propolis_client) = propolis_mock_server(&log);
        let propolis_addr = propolis_server.local_addr();

        let FakeNexusParts {
            nexus_client,
            mut state_rx,
            _dns_server,
            _nexus_server,
        } = FakeNexusParts::new(&log).await;

        let temp_guard = Utf8TempDir::new().unwrap();

        // Handle to the zones API, for messing with the state.
        let (zones, mut handle) =
            illumos_utils::fakes::zone::Zones::new_with_halt_control();

        // Create an instance but don't start it.
        let (inst, _metrics_rx, archived_zone_roots) = timeout(
            TIMEOUT_DURATION,
            instance_struct(
                &log,
                propolis_addr,
                nexus_client,
                zones,
                temp_guard.path().as_str(),
            ),
        )
        .await
        .expect("timed out creating Instance struct");

        // Make a channel to get state updates.
        let (put_tx, mut put_rx) = oneshot::channel();

        // Intentionally send a bad request to Propolis.
        //
        // This sends an out-of-band instance-ensure request directly to
        // Propolis, with intentionally different instance properties. This
        // causes Propolis to make a record of this _incorrect_ instance, so
        // that when we call `Instance::put_state()`, that fails when we send
        // the instance ensure request to Propolis inside. This simulates an
        // error where we started the Propolis zone and HTTP server, but then
        // failed to send the instance_ensure request.
        let temp = fake_instance_initial_state(propolis_addr);
        let bad_instance_ensure =
            propolis_client::types::InstanceEnsureRequest {
                init:
                    propolis_client::types::InstanceInitializationMethod::Spec {
                        spec: temp.vmm_spec.0,
                    },
                properties: propolis_api_types::instance::InstanceProperties {
                    id: inst.id.into_untyped_uuid(),
                    name: String::from("ernie"),
                    description: String::from("front-running is my jam"),
                    metadata: propolis_api_types::instance::InstanceMetadata {
                        silo_id: Uuid::new_v4(),
                        project_id: Uuid::new_v4(),
                        sled_id: Uuid::new_v4(),
                        sled_serial: String::from("abcdef"),
                        sled_revision: 1,
                        sled_model: String::from("ghijkl"),
                    },
                },
            };
        propolis_client
            .instance_ensure()
            .body(bad_instance_ensure)
            .send()
            .await
            .expect("Able to send instance_ensure to mock Propolis");

        // Now, actually put the state directly from the instance runner.
        inst.put_state(put_tx, VmmStateRequested::Running)
            .expect("able to queue put_state request");

        // Wait until the zone actually starts halting.
        let zname = timeout(TIMEOUT_DURATION, handle.halt_started())
            .await
            .expect("timed out waiting for zone halt to start")
            .expect("zone did not start halting");
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);
        assert_eq!(zname, propolis_zone_name(&propolis_id));

        // The zone's logs must have been archived *before* the zone began
        // halting, since uninstalling the zone removes its root filesystem.
        let archived = archived_zone_roots.lock().unwrap().clone();
        assert_eq!(
            archived.iter().map(|path| path.file_name()).collect::<Vec<_>>(),
            [Some(zname.as_str())],
            "expected the Propolis zone's dataset root to be archived exactly \
             once before the zone is halted. instead, we archived: {archived:?}",
        );

        // We should still have no response on the instance state channel.
        match put_rx.try_recv() {
            Ok(Ok(state)) => panic!(
                "Expected no response, but found \
                an actual instance state response: {state:#?}"
            ),
            Ok(Err(e)) => panic!(
                "Expected no response, but found an error \
                setting the instance state: {e:#?}",
            ),
            Err(oneshot::error::TryRecvError::Closed) => {
                panic!("Expected no response, but the channel is closed")
            }
            Err(oneshot::error::TryRecvError::Empty) => {}
        }

        // Nexus should still not have received a state update, since the zone
        // is in the middle of halting.
        assert_matches!(
            *state_rx.borrow_and_update(),
            ReceivedInstanceState::None
        );

        // Let the zone continue halting.
        handle.release();

        // Now we should have an error on the instance state channel.
        let err = timeout(TIMEOUT_DURATION, put_rx)
            .await
            .expect("didn't receive state update within timeout")
            .expect("put_rx failed to recv")
            .expect_err("Should have failed to set the instance state");
        assert_matches!(
            err,
            ManagerError::Instance(Error::Propolis(_)),
            "Should have received a Propolis error kind"
        );

        // Now we _should_ have updated Nexus at some point.
        timeout(TIMEOUT_DURATION, state_rx.changed())
            .await
            .expect("timed out waiting for Nexus state change")
            .expect("failed to recv Nexus state change");
        let state = state_rx.borrow();
        let ReceivedInstanceState::InstancePut(state) = &*state else {
            panic!(
                "Expected Nexus to get an InstancePut response, \
                but found none"
            );
        };
        let SledVmmState { vmm_state, migration_in, migration_out } = state;
        assert!(migration_in.is_none());
        assert!(migration_out.is_none());
        let VmmRuntimeState { state, .. } = vmm_state;
        assert_eq!(state, &VmmState::Failed);

        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_multiple_terminations_cancel_in_progress_zone_shutdown() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_multiple_terminations_cancel_in_progress_zone_shutdown",
        );
        let log = logctx.log.new(o!(FileKv));

        let (propolis_server, propolis_client) = propolis_mock_server(&log);
        let propolis_addr = propolis_server.local_addr();

        let FakeNexusParts {
            nexus_client,
            state_rx,
            _dns_server,
            _nexus_server,
        } = FakeNexusParts::new(&log).await;

        let temp_guard = Utf8TempDir::new().unwrap();

        // Handle to the zones API, for messing with the state.
        let (zones, mut handle) =
            illumos_utils::fakes::zone::Zones::new_with_halt_control();

        // Create an instance but don't start it.
        let (inst, _metrics_rx, _archived_zone_roots) = timeout(
            TIMEOUT_DURATION,
            instance_struct(
                &log,
                propolis_addr,
                nexus_client,
                zones,
                temp_guard.path().as_str(),
            ),
        )
        .await
        .expect("timed out creating Instance struct");

        // Make a channel to get state updates.
        let (put_tx, put_rx) = oneshot::channel();

        // Intentionally send a bad request to Propolis.
        //
        // This sends an out-of-band instance-ensure request directly to
        // Propolis, with intentionally different instance properties. This
        // causes Propolis to make a record of this _incorrect_ instance, so
        // that when we call `Instance::put_state()`, that fails when we send
        // the instance ensure request to Propolis inside. This simulates an
        // error where we started the Propolis zone and HTTP server, but then
        // failed to send the instance_ensure request.
        let temp = fake_instance_initial_state(propolis_addr);
        let bad_instance_ensure =
            propolis_client::types::InstanceEnsureRequest {
                init:
                    propolis_client::types::InstanceInitializationMethod::Spec {
                        spec: temp.vmm_spec.0,
                    },
                properties: propolis_api_types::instance::InstanceProperties {
                    id: inst.id.into_untyped_uuid(),
                    name: String::from("ernie"),
                    description: String::from("front-running is my jam"),
                    metadata: propolis_api_types::instance::InstanceMetadata {
                        silo_id: Uuid::new_v4(),
                        project_id: Uuid::new_v4(),
                        sled_id: Uuid::new_v4(),
                        sled_serial: String::from("abcdef"),
                        sled_revision: 1,
                        sled_model: String::from("ghijkl"),
                    },
                },
            };
        propolis_client
            .instance_ensure()
            .body(bad_instance_ensure)
            .send()
            .await
            .expect("Able to send instance_ensure to mock Propolis");

        // Now, actually put the state directly from the instance runner.
        inst.put_state(put_tx, VmmStateRequested::Running)
            .expect("able to queue put_state request");

        // Wait until the zone actually starts halting.
        let zname = timeout(TIMEOUT_DURATION, handle.halt_started())
            .await
            .expect("timed out waiting for zone halt to start")
            .expect("zone did not start halting");
        let propolis_id = PropolisUuid::from_untyped_uuid(PROPOLIS_ID);
        assert_eq!(zname, propolis_zone_name(&propolis_id));

        // The zone is now shutting down, but stuck there until we release it.
        // If we send _another_ request to terminate the zone, that should cause
        // the first one to be dropped since it's awaiting the rest of zone
        // shutdown. We're making sure that, in this case, we still continue to
        // delete the zone.
        let terminated =
            tokio::spawn(inst.request_termination(&log).clone().terminated());

        // We should get a second attempt to start halting the zone.
        //
        // This comes from the second call to `remove_propolis_zone()` that
        // results from the termination bit being set.
        let zname = timeout(TIMEOUT_DURATION, handle.halt_started())
            .await
            .expect("timed out waiting for zone halt to start")
            .expect("zone did not start halting");
        assert_eq!(zname, propolis_zone_name(&propolis_id));

        // We shouldn't get anything on the state rx channel from above, since
        // the future that owns the sending half is dropped.
        let _ = timeout(TIMEOUT_DURATION, put_rx)
            .await
            .expect("should have recv'd something")
            .expect_err("should have gotten a recv error");

        // The task we spawned to request the instance's termination and then
        // await it shouldn't be done yet. That's because the completion bit is
        // only set at the _end_ of the actual instance termination method.
        assert!(
            !terminated.is_finished(),
            "The termination SetOnce should only be signaled after finishing \
            the zone shutdown and removal, and we haven't done that."
        );

        // Now let the zone continue to shutdown.
        handle.release();

        // But the terminated future should resolve now, to the failed state.
        let state = timeout(TIMEOUT_DURATION, terminated)
            .await
            .expect("timed out waiting for termination future to complete")
            .expect("terminated future should not panic");
        let SledVmmState { vmm_state, migration_in, migration_out } = state;
        assert!(migration_in.is_none());
        assert!(migration_out.is_none());
        let VmmRuntimeState { state, .. } = vmm_state;
        assert_eq!(state, VmmState::Failed);

        // We still don't get an update to Nexus, because when the instance is
        // terminated, it changes the "state owner".
        let Instance { tx, runner_handle, .. } = inst;
        drop(tx);
        let runner =
            Arc::try_unwrap(runner_handle).expect("Should be the only handle");
        timeout(TIMEOUT_DURATION, runner).await.unwrap().unwrap();
        assert!(!state_rx.has_changed().unwrap());
        assert_matches!(*state_rx.borrow(), ReceivedInstanceState::None);

        logctx.cleanup_successful();
    }

    /// Test forceful termination with Nexus as the state owner.
    #[tokio::test]
    async fn test_terminate_nexus_owned() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_terminate_nexus_owned",
        );
        let log = logctx.log.new(o!(FileKv));

        let published =
            terminate_with_state_owner(&log, VmmStateOwner::Nexus).await;
        assert!(
            matches!(published, ReceivedInstanceState::None),
            "if Nexus is the VMM state owner, then no terminal state should be \
             published, but we received: {published:?}"
        );

        logctx.cleanup_successful();
    }

    /// Test forceful termination with the InstanceRunner as the state owner.
    #[tokio::test]
    async fn test_terminate_runner_owned() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_terminate_runner_owned",
        );
        let log = logctx.log.new(o!(FileKv));

        let published =
            terminate_with_state_owner(&log, VmmStateOwner::Runner).await;
        let ReceivedInstanceState::InstancePut(published) = published else {
            panic!(
                "if InstanceRunner is the VMM state owner, the terminal state \
                 should be published to Nexus",
            );
        };
        assert_eq!(published.vmm_state.state, VmmState::Failed);

        logctx.cleanup_successful();
    }

    /// Helper for tests that request instance termination with a
    /// `VmmStateOwner`, returning the instance state that was published to
    /// nexus.
    async fn terminate_with_state_owner(
        log: &Logger,
        owner: VmmStateOwner,
    ) -> ReceivedInstanceState {
        let TestInstanceRunner {
            runner_task,
            state_rx,
            terminator,
            monitor_tx: _mt,
            cmd_tx,
            mut remove_rx,
            _nexus_server,
            _dns_server,
        } = TestInstanceRunner::new(log).await;

        terminator
            .signalled
            .set(owner)
            .expect("nothing else has signalled this runner to terminate");
        let state =
            tokio::time::timeout(TIMEOUT_DURATION, terminator.terminated())
                .await
                .expect("runner should complete termination");

        assert_eq!(state.vmm_state.state, VmmState::Failed);

        assert!(
            remove_rx.recv().await.is_some(),
            "terminated instance should request removal"
        );
        drop(cmd_tx);
        tokio::time::timeout(TIMEOUT_DURATION, runner_task)
            .await
            .expect("runner should exit after its command channel closes")
            .expect("runner task should not panic");

        state_rx.borrow().clone()
    }

    /// A request to terminate a VMM that has already stopped should complete
    /// with the VMM's final state.
    #[tokio::test]
    async fn test_terminate_already_destroyed_vmm() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_terminate_already_destroyed_vmm",
        );
        let log = logctx.log.new(o!(FileKv));

        let TestInstanceRunner {
            runner_task,
            state_rx: _sr,
            terminator,
            monitor_tx,
            cmd_tx,
            mut remove_rx,
            _nexus_server,
            _dns_server,
        } = TestInstanceRunner::new(&log).await;

        // Let's say that the Propolis process has exited, advancing the VMM's
        // state to `Destroyed`.
        let (resp_tx, resp_rx) = oneshot::channel();
        monitor_tx
            .send(InstanceMonitorMessage {
                update: InstanceMonitorUpdate::State(
                    InstanceStateMonitorResponse {
                        gen_: 5,
                        migration: InstanceMigrateStatusResponse {
                            migration_in: None,
                            migration_out: None,
                        },
                        state: propolis_client::types::InstanceState::Destroyed,
                    },
                ),
                tx: resp_tx,
            })
            .await
            .unwrap();
        assert!(resp_rx.await.unwrap().is_break());
        assert!(remove_rx.recv().await.is_some());

        // Let the runner exit completely before anyone asks it to terminate.
        drop(cmd_tx);
        tokio::time::timeout(TIMEOUT_DURATION, runner_task)
            .await
            .expect("runner should exit after its command channel closes")
            .expect("runner task should not panic");

        // A late termination request (say, one where the HTTP request was
        // received before Propolis exited, but not sent to the `InstanceRunner`
        // until after the monitor reported Propolis was gone) should succeed
        // and receive the final state.
        terminator
            .signalled
            .set(VmmStateOwner::Nexus)
            .expect("nothing else has signalled this runner to terminate");
        let state =
            // This is the part where we don't want to hang forever!
            tokio::time::timeout(TIMEOUT_DURATION, terminator.terminated())
                .await
                .expect("termination of an exited runner should complete");
        assert_eq!(state.vmm_state.state, VmmState::Destroyed);

        logctx.cleanup_successful();
    }

    #[test]
    fn test_multicast_membership_equality() {
        let membership1 = InstanceMulticastMembership {
            group_ip: IpAddr::V4(Ipv4Addr::new(239, 1, 1, 1)),
            sources: vec![],
        };

        let membership2 = InstanceMulticastMembership {
            group_ip: IpAddr::V4(Ipv4Addr::new(239, 1, 1, 1)),
            sources: vec![],
        };

        let membership3 = InstanceMulticastMembership {
            group_ip: IpAddr::V4(Ipv4Addr::new(239, 1, 1, 2)),
            sources: vec![],
        };

        assert_eq!(membership1, membership2);
        assert_ne!(membership1, membership3);
    }

    #[test]
    fn add_ephemeral_ip_with_no_ip_stack_at_all() {
        let expected_stack = ExternalIpConfig {
            v4: Some(ExternalIpv4Config {
                ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 1)),
                ..Default::default()
            }),
            v6: None,
        };
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            ExternalIpConfig::default(),
            &InstanceExternalIpBody::Ephemeral(
                Ipv4Addr::new(10, 0, 0, 1).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn add_floating_ip_with_no_ip_stack_at_all() {
        let expected_stack =
            ExternalIpConfig::new_floating_ipv4(Ipv4Addr::new(10, 0, 0, 1));
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            ExternalIpConfig::default(),
            &InstanceExternalIpBody::Floating(
                Ipv4Addr::new(10, 0, 0, 1).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn add_floating_ip_with_existing_ephemeral_ip() {
        let expected_stack = ExternalIpConfig {
            v4: Some(ExternalIpv4Config {
                ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 2)),
                floating_ips: BTreeSet::from([Ipv4Addr::new(10, 0, 0, 1)]),
                ..Default::default()
            }),
            v6: None,
        };
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            ExternalIpConfig {
                v4: Some(ExternalIpv4Config {
                    ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 2)),
                    ..Default::default()
                }),
                v6: None,
            },
            &InstanceExternalIpBody::Floating(
                Ipv4Addr::new(10, 0, 0, 1).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn add_ephemeral_ip_with_existing_floating_ip() {
        let expected_stack = ExternalIpConfig {
            v4: Some(ExternalIpv4Config {
                ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 2)),
                floating_ips: BTreeSet::from([Ipv4Addr::new(10, 0, 0, 1)]),
                ..Default::default()
            }),
            v6: None,
        };
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            ExternalIpConfig::new_floating_ipv4(Ipv4Addr::new(10, 0, 0, 1)),
            &InstanceExternalIpBody::Ephemeral(
                Ipv4Addr::new(10, 0, 0, 2).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn add_ephemeral_ip_of_different_ip_version() {
        let expected_stack = ExternalIpConfig {
            v4: Some(ExternalIpv4Config {
                ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 1)),
                ..Default::default()
            }),
            v6: Some(ExternalIpv6Config {
                ephemeral_ip: Some(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1)),
                ..Default::default()
            }),
        };
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            ExternalIpConfig {
                v4: Some(ExternalIpv4Config {
                    ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 1)),
                    ..Default::default()
                }),
                v6: None,
            },
            &InstanceExternalIpBody::Ephemeral(
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn add_floating_ip_of_different_ip_version() {
        let expected_stack = ExternalIpConfig {
            v4: Some(ExternalIpv4Config {
                ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 1)),
                ..Default::default()
            }),
            v6: Some(ExternalIpv6Config {
                floating_ips: BTreeSet::from([Ipv6Addr::new(
                    0xfd00, 0, 0, 0, 0, 0, 0, 1,
                )]),
                ..Default::default()
            }),
        };
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            ExternalIpConfig {
                v4: Some(ExternalIpv4Config {
                    ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 1)),
                    ..Default::default()
                }),
                v6: None,
            },
            &InstanceExternalIpBody::Floating(
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn add_new_floating_ip() {
        let existing = ExternalIpConfig::new_floating_ipv6(Ipv6Addr::new(
            0xfd00, 0, 0, 0, 0, 0, 0, 1,
        ));
        let expected_stack = ExternalIpConfig {
            v6: Some(ExternalIpv6Config {
                floating_ips: BTreeSet::from([
                    Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1),
                    Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 2),
                ]),
                ..Default::default()
            }),
            v4: None,
        };
        let new_stack = InstanceRunner::merge_existing_ip_stack_with_request(
            existing,
            &InstanceExternalIpBody::Floating(
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 2).into(),
            ),
        )
        .unwrap();
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn prune_existing_ephemeral_ipv4_address() {
        let v4 = ExternalIpConfig {
            v4: Some(ExternalIpv4Config {
                ephemeral_ip: Some(Ipv4Addr::new(10, 0, 0, 1)),
                ..Default::default()
            }),
            v6: None,
        };
        let new_stack = InstanceRunner::prune_existing_ip_stack_with_request(
            v4,
            &InstanceExternalIpBody::Ephemeral(
                Ipv4Addr::new(10, 0, 0, 1).into(),
            ),
        );
        let Some(new_v4) = new_stack.v4.as_ref() else {
            panic!("Expected an IPv4 config, found: {new_stack:?}");
        };
        println!("{new_v4:?}");
        assert!(new_v4.ephemeral_ip.is_none());
    }

    #[test]
    fn prune_existing_ephemeral_ipv6_address() {
        let v6 = ExternalIpConfig {
            v6: Some(ExternalIpv6Config {
                ephemeral_ip: Some(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1)),
                ..Default::default()
            }),
            v4: None,
        };
        let new_stack = InstanceRunner::prune_existing_ip_stack_with_request(
            v6,
            &InstanceExternalIpBody::Ephemeral(
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1).into(),
            ),
        );
        let Some(new_v6) = new_stack.v6.as_ref() else {
            panic!("Expected an IPv6 config, found: {new_stack:?}");
        };
        println!("{new_v6:?}");
        assert!(new_v6.ephemeral_ip.is_none());
    }

    #[test]
    fn prune_existing_floating_ip() {
        let v6 = ExternalIpConfig {
            v6: Some(ExternalIpv6Config {
                floating_ips: BTreeSet::from([
                    Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1),
                    Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 2),
                ]),
                ..Default::default()
            }),
            v4: None,
        };
        let expected_stack = ExternalIpConfig::new_floating_ipv6(
            Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1),
        );
        let new_stack = InstanceRunner::prune_existing_ip_stack_with_request(
            v6,
            &InstanceExternalIpBody::Floating(
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 2).into(),
            ),
        );
        assert_eq!(new_stack, expected_stack);
    }

    #[test]
    fn only_primary_nic_gets_external_ips_and_attached_subnets() {
        let create_nic =
            |name: &str, ip: &str, mac: &str, primary, slot| NetworkInterface {
                id: Uuid::new_v4(),
                kind: NetworkInterfaceKind::Instance { id: Uuid::new_v4() },
                name: name.parse().unwrap(),
                ip_config: PrivateIpConfig::new_ipv6(
                    ip.parse().unwrap(),
                    "fd00::/64".parse().unwrap(),
                )
                .unwrap(),
                mac: mac.parse().unwrap(),
                vni: 77.try_into().unwrap(),
                primary,
                slot,
            };
        let nics = [
            create_nic("net0", "fd00::10", "a8:40:25:01:01:01", true, 0),
            create_nic("net1", "fd00::11", "a8:40:25:01:01:02", false, 1),
        ];
        let external_ips = ExternalIpConfig {
            v6: Some(ExternalIpv6Config {
                source_nat: Some(
                    SourceNatConfigV6::new(Ipv6Addr::UNSPECIFIED, 0, 16383)
                        .unwrap(),
                ),
                ..Default::default()
            }),
            v4: None,
        };
        let mut attached_subnets = IdOrdMap::new();
        attached_subnets
            .insert_unique(AttachedSubnet {
                subnet: IpNet::V6("fd00::1/64".parse().unwrap()),
                kind: AttachedSubnetKind::External,
            })
            .unwrap();
        let dhcp_config = DhcpCfg {
            hostname: None,
            host_domain: None,
            domain_search_list: vec![],
            dns4_servers: vec![],
            dns6_servers: vec![],
        };
        let mtu = Some(9000);

        for nic in nics.iter() {
            let params = InstanceRunner::port_create_params(
                nic,
                &external_ips,
                &[],
                &dhcp_config,
                &attached_subnets,
                mtu,
            );
            if nic.primary {
                assert_eq!(params.external_ips, &external_ips);
                assert_eq!(
                    params.attached_subnets.len(),
                    attached_subnets.len()
                );
                assert_eq!(params.mtu, mtu);
            } else {
                assert_eq!(params.external_ips, &ExternalIpConfig::default());
                assert!(params.attached_subnets.is_empty());
                assert!(params.mtu.is_none());
            }
        }
    }

    #[tokio::test]
    async fn test_publish_error_reading_response_body() {
        let logctx = omicron_test_utils::dev::test_setup_log(
            "test_publish_error_reading_response_body",
        );
        let log = &logctx.log;

        let listener = tokio::net::TcpListener::bind("[::1]:0")
            .await
            .expect("bound a listener on localhost");
        let addr = listener.local_addr().expect("listener has an address");

        let server = tokio::spawn(async move {
            // We construct an HTTP server by hand rather than use httptest.
            // That's because httptest cannot simulate a truncated body, because
            // it uses hyper underneath, which panics if the Content-Length
            // doesn't match the actual body length. See
            // https://github.com/hyperium/hyper/blob/8abd0b4873f5a5fc3a9d16e72c0fda90dc70dd66/src/proto/h1/role.rs#L733-L737.
            let (mut stream, _) =
                listener.accept().await.expect("accepted a connection");
            // Read the whole request so that closing it sends FIN rather than
            // RST (unread data triggers RST). This ensures that the client's
            // failure is always a deterministic mid-body EOF.
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            let headers_end = loop {
                let n = stream.read(&mut buf).await.expect("read request");
                assert!(n > 0, "client closed before sending headers");
                request.extend_from_slice(&buf[..n]);
                if let Some(pos) =
                    request.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    break pos + 4;
                }
            };
            let headers = std::str::from_utf8(&request[..headers_end])
                .expect("request headers are UTF-8")
                .to_ascii_lowercase();
            let content_length: usize = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .expect("request has a content-length header")
                .trim()
                .parse()
                .expect("content-length is a number");
            while request.len() < headers_end + content_length {
                let n = stream.read(&mut buf).await.expect("read request");
                assert!(n > 0, "client closed before sending its body");
                request.extend_from_slice(&buf[..n]);
            }

            stream
                .write_all(
                    b"HTTP/1.1 500 Internal Server Error\r\n\
                      content-type: application/json\r\n\
                      content-length: 4096\r\n\
                      \r\n\
                      {\"request_id\":",
                )
                .await
                .expect("wrote truncated response");
            stream.shutdown().await.expect("shut down the connection");
        });

        let nexus_client = NexusClient::new_with_client(
            &format!("http://{addr}"),
            omicron_common::http_client::internal_http_client(),
            log.clone(),
        );
        let state = SledVmmState {
            vmm_state: VmmRuntimeState {
                state: VmmState::Destroyed,
                generation: Generation::new(),
                time_updated: Utc::now(),
            },
            migration_in: None,
            migration_out: None,
        };
        let err = timeout(
            TIMEOUT_DURATION,
            nexus_client
                .cpapi_instances_put(&PropolisUuid::new_v4(), &state.into()),
        )
        .await
        .expect("request to the truncating server completed")
        .expect_err("request to the truncating server failed");
        server.await.expect("truncating server task completed");

        match classify_vmm_state_publish_error(err) {
            BackoffError::Transient {
                err:
                    Error::Notification(nexus_client::Error::ResponseBodyError(_)),
                retry_after: None,
            } => {}
            other => {
                panic!("expected a transient ResponseBodyError, got {other:?}")
            }
        }

        logctx.cleanup_successful();
    }
}
