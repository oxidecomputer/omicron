// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_client::types::IgnitionCommand;
use gateway_types::component::PowerState;
use gateway_types::component::SpIdentifier;
use gateway_types::component::SpType;
use iddqd::IdHashMap;
use iddqd::IdOrdMap;
use nexus_types::sled_expunge::CubbyUnidentified;
use nexus_types::sled_expunge::IgnitionCommandFailure;
use nexus_types::sled_expunge::SledCubbyIgnition;
use omicron_common::backoff::{self, BackoffError};
use omicron_common::http_client::internal_http_client;
use omicron_uuid_kinds::RackUuid;
use parallel_task_set::ParallelTaskSet;
use sled_agent_types::early_networking::SwitchSlot;
use sled_hardware_types::BaseboardId;
use slog::info;
use slog::warn;
use slog::{Logger, o};
use slog_error_chain::InlineErrorChain;
use std::net::SocketAddrV6;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct GatewayClient {
    pub addr: SocketAddrV6,
    pub client: gateway_client::Client,
}

#[derive(Debug, thiserror::Error)]
pub enum RackIdError {
    #[error("this MGS' rack ID has not been set")]
    RackIdNotSet,
    #[error(transparent)]
    Other(#[from] GatewayClientError),
}

pub type GatewayClientError =
    gateway_client::Error<gateway_client::types::Error>;

impl GatewayClient {
    pub fn from_addr(log: &Logger, addr: SocketAddrV6) -> Self {
        let url = format!("http://{addr}");
        let log = log
            .new(o!("gateway_url" => url.clone(), "addr" => addr.to_string()));
        let client = gateway_client::Client::new_with_client(
            &url,
            internal_http_client(),
            log,
        );
        GatewayClient { addr, client }
    }

    pub async fn resolve_all_gateways<'l>(
        log: &'l Logger,
        resolver: &internal_dns_resolver::Resolver,
    ) -> Result<impl Iterator<Item = Self> + 'l, anyhow::Error> {
        let addrs = resolver
            .lookup_all_socket_v6(
                internal_dns_types::names::ServiceName::ManagementGatewayService,
            )
            .await?;

        anyhow::ensure!(!addrs.is_empty(), "no MGS addresses resolved");

        Ok(addrs.into_iter().map(move |addr| Self::from_addr(log, addr)))
    }

    /// Attempt to determine this gateway's rack ID. This method returns an
    /// error if the gateway cannot be contacted within `timeout`, or
    /// immediately if the gateway indicates that it does not yet have a rack
    /// ID.
    pub async fn discover_rack_id(
        &self,
        log: &Logger,
        timeout: Duration,
    ) -> Result<RackUuid, RackIdError> {
        let client = &self.client;
        backoff::retry_notify_ext(
            backoff::retry_policy_internal_service_timeout(timeout),
            || async move {
                client
                    .rack_id_get()
                    .await
                    .map(|rsp| rsp.into_inner().rack_id)
                    .map_err(|e| match e {
                        // If this gateway has indicated affirmatively that it
                        // does not have a rack ID, don't bother retrying any
                        // longer.
                        GatewayClientError::ErrorResponse(rsp)
                            if rsp.error_code.as_deref()
                                == Some("RackIdNotSet") =>
                        {
                            BackoffError::permanent(RackIdError::RackIdNotSet)
                        }
                        e => BackoffError::transient(RackIdError::Other(e)),
                    })
            },
            |e, count, duration| {
                if matches!(e, RackIdError::RackIdNotSet) {
                    slog::debug!(
                        log,
                        "MGS {} has not had its rack ID set", self.addr;
                        "addr" => %self.addr,
                        "attempts" => count,
                        "elapsed" => ?duration,
                        "timeout" => ?timeout,
                    );
                    return;
                }
                const MSG: &str = "failed to determine rack ID for MGS; \
                    retrying...";
                if duration < timeout / 2 {
                    slog::debug!(
                        log,
                        "{MSG}";
                        "error" => InlineErrorChain::new(&e),
                        "addr" => %self.addr,
                        "attempts" => count,
                        "elapsed" => ?duration,
                        "timeout" => ?timeout,
                    );
                } else {
                    slog::warn!(
                        log,
                        "{MSG}";
                        "error" => InlineErrorChain::new(&e),
                        "addr" => %self.addr,
                        "attempts" => count,
                        "elapsed" => ?duration,
                        "timeout" => ?timeout,
                    );
                }
            },
        )
        .await
    }

    /// Read the baseboard and power state of the SP of type `sp_type` in
    /// slot `slot` through this MGS.
    pub async fn read_sp(
        &self,
        sp_type: SpType,
        slot: u16,
    ) -> Result<SpReading, GatewaySpError> {
        let state = self.client.sp_get(&sp_type, slot).await?.into_inner();
        let baseboard_id = BaseboardId {
            part_number: state.model,
            serial_number: state.serial_number,
        };
        Ok(SpReading { baseboard_id, power_state: state.power_state })
    }

    /// Sends an Ignition power-off to the SP of type `sp_type` in slot `slot`
    /// through this MGS.
    pub async fn ignition_power_off(
        &self,
        sp_type: SpType,
        slot: u16,
    ) -> Result<(), GatewayIgnitionError> {
        self.client
            .ignition_command(&sp_type, slot, IgnitionCommand::PowerOff)
            .await?;
        Ok(())
    }

    // TODO-RAINCLAUDE: Fetches the sled cubbies' entries in this MGS's
    // ignition list, in the order MGS returned them. A cubby that MGS lists
    // more than once is returned more than once, so that the caller can reject
    // the list.
    pub async fn fetch_sled_cubby_ignition(
        &self,
        log: &Logger,
    ) -> Result<Vec<SledCubbyIgnition>, String> {
        match self.client.ignition_list().await {
            Ok(response) => {
                info!(
                    log,
                    "fetched the rack's ignition state";
                    "mgs_addr" => %self.addr,
                );
                Ok(response
                    .into_inner()
                    .into_iter()
                    .filter_map(|info| match info.id.typ {
                        SpType::Sled => Some(SledCubbyIgnition {
                            slot: info.id.slot,
                            ignition: info.details,
                        }),
                        SpType::Switch | SpType::Power => None,
                    })
                    .collect())
            }
            Err(error) => {
                let error = InlineErrorChain::new(&error).to_string();
                warn!(
                    log,
                    "failed to fetch the rack's ignition state";
                    "mgs_addr" => %self.addr,
                    "error" => &error,
                );
                Err(error)
            }
        }
    }
}

impl iddqd::IdOrdItem for GatewayClient {
    type Key<'k> = &'k SocketAddrV6;
    fn key(&self) -> Self::Key<'_> {
        &self.addr
    }

    iddqd::id_upcast!();
}

impl iddqd::IdHashItem for GatewayClient {
    type Key<'k> = &'k SocketAddrV6;
    fn key(&self) -> Self::Key<'_> {
        &self.addr
    }

    iddqd::id_upcast!();
}

pub fn local_switch_slot(
    id: &SpIdentifier,
) -> Result<SwitchSlot, LocalSwitchSlotError> {
    match (id.typ, id.slot) {
        (SpType::Switch, 0) => Ok(SwitchSlot::Switch0),
        (SpType::Switch, 1) => Ok(SwitchSlot::Switch1),
        (SpType::Switch, slot) => {
            Err(LocalSwitchSlotError::NoSuchSwitchSlot { slot })
        }
        (typ @ (SpType::Sled | SpType::Power), slot) => {
            Err(LocalSwitchSlotError::NotASwitch { typ, slot })
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LocalSwitchSlotError {
    #[error(
        "MGS reported its local switch as switch slot {slot}, but a rack has \
         only switch slots 0 and 1"
    )]
    NoSuchSwitchSlot { slot: u16 },
    #[error(
        "MGS reported its local switch as {typ:?} slot {slot}, which is not a \
         switch"
    )]
    NotASwitch { typ: SpType, slot: u16 },
}

/// A map of [`RackUuid`]s to [`GatewayClient`]s.
#[derive(Debug)]
pub struct GatewaysByRack {
    by_rack: IdHashMap<RackGateways>,
    unknown: IdOrdMap<UnknownGateway>,
}

impl GatewaysByRack {
    pub async fn resolve_all_gateways(
        log: &Logger,
        resolver: &internal_dns_resolver::Resolver,
    ) -> Result<Self, anyhow::Error> {
        let gateways = GatewayClient::resolve_all_gateways(log, resolver)
            .await?
            // The DNS resolution may have returned the same gateway address
            // multiple times, so de-duplicate them now.
            .collect::<IdHashMap<_>>();

        // Now that we've resolved all the gateways, ask them what racks they
        // are part of. We'll do this in parallel, with a concurrency limit. The
        // default limit from `ParallelTaskSet` ought to be plenty.
        let mut tasks = ParallelTaskSet::new();
        let mut this = Self {
            by_rack: IdHashMap::default(),
            unknown: IdOrdMap::default(),
        };
        for gateway in gateways {
            let log = log.clone();
            let joined = tasks
                .spawn(async move {
                    // Bound the amount of time we will spend retrying our
                    // attempt to determine the gateway's rack ID. We set a
                    // fairly short timeout here because we don't want one
                    // discovered gateway we are unable to communicate with to
                    // block discovering other, healthy gateways for too long.
                    let maybe_id = gateway
                        .discover_rack_id(&log, Duration::from_secs(5))
                        .await;
                    (maybe_id, gateway)
                })
                .await;
            if let Some((maybe_id, gateway)) = joined {
                this.insert_discovery_result(maybe_id, gateway);
            }
        }

        // wait for the last set of tasks to come back...
        while let Some((maybe_id, gateway)) = tasks.join_next().await {
            this.insert_discovery_result(maybe_id, gateway);
        }

        anyhow::ensure!(
            !this.by_rack.is_empty(),
            "no gateways had their rack IDs discovered ({} were resolved but \
             have unknown rack IDs)",
            this.unknown.len()
        );

        Ok(this)
    }

    /// Inserts the result of the attempt to discover the rack ID of a given
    /// gateway client. Note that this function expects that multiple discovery
    /// results are not inserted for the same gateway address, which is upheld
    /// by `GatewaysByRack::resolve_all_gateways`.
    fn insert_discovery_result(
        &mut self,
        rack_id: Result<RackUuid, RackIdError>,
        gateway: GatewayClient,
    ) {
        match rack_id {
            Ok(rack_id) => {
                self.by_rack
                    .entry(&rack_id)
                    .or_insert_with(|| RackGateways {
                        rack_id,
                        gateways: Vec::new(),
                    })
                    .gateways
                    .push(gateway);
            }
            Err(error) => {
                self.unknown.insert_overwrite(UnknownGateway {
                    client: gateway,
                    error,
                });
            }
        }
    }

    /// Borrows the discovered gateway clients for the given rack ID, if any
    /// were discovered.
    pub fn for_rack(&self, rack_id: &RackUuid) -> Option<&[GatewayClient]> {
        self.by_rack.get(rack_id).map(|r| &r.gateways[..])
    }

    /// Returns a borrowing iterator over all racks for which one or more
    /// gateway client was discovered.
    ///
    /// Note that the iteration order here is intentionally non-deterministic,
    /// since the clients are stored in an `iddqd::IdHashMap` keyed by the rack
    /// ID. In general, we try to use deterministic ordering for maps. Here, we
    /// *intentionally* do the opposite, since this is used by background tasks
    /// that perform operations on all racks in the cluster, and we would like
    /// these background tasks to start at different positions to evenly
    /// distribute load.
    pub fn all_discovered(&self) -> impl Iterator<Item = &RackGateways> + '_ {
        self.by_rack.iter()
    }

    /// Returns an iterator over all racks for which one or more gateway client
    /// was discovered, by value.
    ///
    /// Note that the iteration order here is intentionally non-deterministic,
    /// since the clients are stored in an `iddqd::IdHashMap` keyed by the rack
    /// ID. In general, we try to use deterministic ordering for maps. Here, we
    /// *intentionally* do the opposite, since this is used by background tasks
    /// that perform operations on all racks in the cluster, and we would like
    /// these background tasks to start at different positions to evenly
    /// distribute load.
    pub fn into_discovered(self) -> impl Iterator<Item = RackGateways> {
        self.by_rack.into_iter()
    }

    /// Borrows the set of resolved clients for which the rack ID is unknown,
    /// along with the last error encountered while trying to discover the rack
    /// ID.
    pub fn unknown(&self) -> &IdOrdMap<UnknownGateway> {
        &self.unknown
    }
}

#[derive(Debug)]
pub struct RackGateways {
    pub rack_id: RackUuid,
    pub gateways: Vec<GatewayClient>,
}

impl iddqd::IdHashItem for RackGateways {
    type Key<'k> = &'k RackUuid;

    fn key(&self) -> Self::Key<'_> {
        &self.rack_id
    }

    iddqd::id_upcast! {}
}

/// A gateway client for which the rack ID could not be determined.
///
/// [`UnknownGateway::error`] contains the last error encountered while trying
/// to discover this gateway's rack ID.
#[derive(Debug)]
pub struct UnknownGateway {
    pub client: GatewayClient,
    pub error: RackIdError,
}

impl iddqd::IdOrdItem for UnknownGateway {
    type Key<'k> = &'k SocketAddrV6;

    fn key(&self) -> Self::Key<'_> {
        self.client.key()
    }

    iddqd::id_upcast! {}
}

/// Data read from an SP.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpReading {
    /// The baseboard ID.
    pub baseboard_id: BaseboardId,
    /// Power information.
    pub power_state: PowerState,
}

/// Why a request to MGS about an SP failed.
#[derive(Debug, thiserror::Error)]
pub enum GatewaySpError {
    /// We were able to reach MGS successfully, but the SP didn't answer the
    /// request.
    #[error("SP unreachable")]
    SpUnreachable(#[source] GatewayClientError),
    /// We were unable to reach MGS successfully.
    #[error("MGS request failed")]
    MgsRequestFailed(#[source] GatewayClientError),
    // TODO: detect invalid/non-retryable requests?
}

impl From<GatewayClientError> for GatewaySpError {
    fn from(error: GatewayClientError) -> Self {
        match &error {
            GatewayClientError::ErrorResponse(response)
                if response.error_code.as_deref()
                    == Some("SpCommunicationFailed") =>
            {
                GatewaySpError::SpUnreachable(error)
            }
            GatewayClientError::ErrorResponse(_)
            | GatewayClientError::InvalidRequest(_)
            | GatewayClientError::CommunicationError(_)
            | GatewayClientError::InvalidUpgrade(_)
            | GatewayClientError::ResponseBodyError(_)
            | GatewayClientError::InvalidResponsePayload(_, _)
            | GatewayClientError::UnexpectedResponse(_)
            | GatewayClientError::Custom(_) => {
                GatewaySpError::MgsRequestFailed(error)
            }
        }
    }
}

impl From<&GatewaySpError> for CubbyUnidentified {
    fn from(error: &GatewaySpError) -> Self {
        match error {
            GatewaySpError::SpUnreachable(source) => {
                CubbyUnidentified::SpUnreachable {
                    error: InlineErrorChain::new(source).to_string(),
                }
            }
            GatewaySpError::MgsRequestFailed(source) => {
                CubbyUnidentified::MgsRequestFailed {
                    error: InlineErrorChain::new(source).to_string(),
                }
            }
        }
    }
}

/// Why an Ignition request through MGS failed.
///
/// This has slightly different semantics from [`GatewaySpError`], because MGS
/// sends Ignition requests to the SP on its own switch (which runs the Ignition
/// controller), not to the target's SP.
#[derive(Debug, thiserror::Error)]
pub enum GatewayIgnitionError {
    /// We reached MGS, but its request to its switch's SP failed.
    #[error("request to the switch's SP failed")]
    SwitchSpRequestFailed(#[source] GatewayClientError),
    /// We were unable to reach MGS successfully.
    #[error("MGS request failed")]
    MgsRequestFailed(#[source] GatewayClientError),
}

impl From<GatewayClientError> for GatewayIgnitionError {
    fn from(error: GatewayClientError) -> Self {
        match &error {
            GatewayClientError::ErrorResponse(response)
                if response.error_code.as_deref()
                    == Some("SpCommunicationFailed") =>
            {
                GatewayIgnitionError::SwitchSpRequestFailed(error)
            }
            GatewayClientError::ErrorResponse(_)
            | GatewayClientError::InvalidRequest(_)
            | GatewayClientError::CommunicationError(_)
            | GatewayClientError::InvalidUpgrade(_)
            | GatewayClientError::ResponseBodyError(_)
            | GatewayClientError::InvalidResponsePayload(_, _)
            | GatewayClientError::UnexpectedResponse(_)
            | GatewayClientError::Custom(_) => {
                GatewayIgnitionError::MgsRequestFailed(error)
            }
        }
    }
}

impl From<&GatewayIgnitionError> for IgnitionCommandFailure {
    fn from(error: &GatewayIgnitionError) -> Self {
        match error {
            GatewayIgnitionError::SwitchSpRequestFailed(source) => {
                IgnitionCommandFailure::SwitchSpRequestFailed {
                    error: InlineErrorChain::new(source).to_string(),
                }
            }
            GatewayIgnitionError::MgsRequestFailed(source) => {
                IgnitionCommandFailure::MgsRequestFailed {
                    error: InlineErrorChain::new(source).to_string(),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_client::ResponseValue;
    use reqwest::StatusCode;
    use reqwest::header::HeaderMap;

    // --- MGS errors ---

    #[test]
    fn test_gateway_sp_error_from_client_error() {
        let response = |error_code: Option<&str>| {
            GatewayClientError::ErrorResponse(ResponseValue::new(
                gateway_client::types::Error {
                    error_code: error_code.map(str::to_string),
                    message: String::new(),
                    request_id: String::new(),
                },
                StatusCode::SERVICE_UNAVAILABLE,
                HeaderMap::new(),
            ))
        };
        let sp_unreachable = response(Some("SpCommunicationFailed"));
        let message = InlineErrorChain::new(&sp_unreachable).to_string();
        match GatewaySpError::from(sp_unreachable) {
            GatewaySpError::SpUnreachable(error) => {
                assert_eq!(InlineErrorChain::new(&error).to_string(), message);
            }
            other @ GatewaySpError::MgsRequestFailed(_) => {
                panic!("SpCommunicationFailed is SpUnreachable: {other:?}");
            }
        }
        let mgs_request_failed = [
            response(Some("DiscoveryNotYetComplete")),
            response(Some("Timeout")),
            response(None),
            GatewayClientError::InvalidRequest(String::new()),
        ];
        for error in mgs_request_failed {
            let message = InlineErrorChain::new(&error).to_string();
            match GatewaySpError::from(error) {
                GatewaySpError::MgsRequestFailed(error) => {
                    assert_eq!(
                        InlineErrorChain::new(&error).to_string(),
                        message,
                    );
                }
                other @ GatewaySpError::SpUnreachable(_) => {
                    panic!("{message} is MgsRequestFailed: {other:?}");
                }
            }
        }
    }
}
