// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_client::ClientInfo;
use gateway_client::SpComponent;
use gateway_client::types::IgnitionCommand;
use gateway_client::types::SpComponentResetError;
use gateway_types::component::PowerState;
use gateway_types::component::SpIdentifier;
use gateway_types::component::SpType;
use gateway_types::ignition::SpIgnitionInfo;
use iddqd::IdHashMap;
use iddqd::IdOrdMap;
use nexus_types::sled_expunge::CubbyUnidentifiedReason;
use nexus_types::sled_expunge::IgnitionCommandFailure;
use omicron_common::backoff::{self, BackoffError};
use omicron_common::http_client::internal_http_client;
use omicron_common::http_client::internal_http_client_builder;
use omicron_uuid_kinds::RackUuid;
use parallel_task_set::ParallelTaskSet;
use sled_agent_types::early_networking::SwitchSlot;
use sled_hardware_types::BaseboardId;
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

    /// Resets the SP of type `sp_type` in slot `slot` through this MGS.
    ///
    /// For a sled, resetting the SP also resets the host.
    pub async fn sp_reset(
        &self,
        sp_type: SpType,
        slot: u16,
    ) -> Result<(), GatewaySpResetError> {
        // MGS waits up to 60 seconds for an SP to come back from a reset
        // (`max_attempts_reset` times `per_attempt_timeout_millis` in its
        // config). With the usual 15-second timeout, we'd report a reset that
        // succeeded as a failure. mgs-updates uses 75 seconds for the same
        // reason.
        const SP_RESET_TIMEOUT: Duration = Duration::from_secs(75);
        let http_client = internal_http_client_builder()
            .connect_timeout(SP_RESET_TIMEOUT)
            .timeout(SP_RESET_TIMEOUT)
            .build()
            .expect("built an HTTP client for the MGS reset request");
        let client = gateway_client::Client::new_with_client(
            self.client.baseurl(),
            http_client,
            self.client.inner().clone(),
        );
        client
            .sp_component_reset(
                &sp_type,
                slot,
                SpComponent::SP_ITSELF.const_as_str(),
            )
            .await
            .map_err(GatewaySpResetError::from_reset_request)?;
        Ok(())
    }

    /// Fetches this MGS's ignition list.
    pub async fn ignition_list(
        &self,
    ) -> Result<IdOrdMap<SpIgnitionInfo>, GatewayIgnitionError> {
        let ignition = self
            .client
            .ignition_list()
            .await
            .map_err(GatewayIgnitionError::from_ignition_request)?
            .into_inner();
        Ok(ignition)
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
            .await
            .map_err(GatewayIgnitionError::from_ignition_request)?;
        Ok(())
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
    /// The HTTP request to MGS failed. MGS may have been unreachable, it may
    /// have returned an HTTP error, or another client error may have occurred.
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

impl From<&GatewaySpError> for CubbyUnidentifiedReason {
    fn from(error: &GatewaySpError) -> Self {
        match error {
            GatewaySpError::SpUnreachable(source) => {
                CubbyUnidentifiedReason::SpUnreachable {
                    error: InlineErrorChain::new(source).to_string(),
                }
            }
            GatewaySpError::MgsRequestFailed(source) => {
                CubbyUnidentifiedReason::MgsRequestFailed {
                    error: InlineErrorChain::new(source).to_string(),
                }
            }
        }
    }
}

/// Why a request to reset an SP through MGS failed.
///
/// The variants are split by whether the reset could have reached the SP,
/// because a caller can only try another MGS if it definitely didn't.
#[derive(Debug, thiserror::Error)]
pub enum GatewaySpResetError {
    #[error("MGS refused to reset the SP, so the reset was not sent")]
    Refused(#[source] SpResetRefusal),
    /// The request failed in a way that doesn't rule out the SP having been
    /// reset.
    ///
    /// This includes failures where MGS never sent the reset, because the
    /// client can't tell them apart from failures where it did.
    #[error("MGS reset request failed, so the SP may or may not have reset")]
    MayHaveReset(#[source] gateway_client::Error<SpComponentResetError>),
}

impl GatewaySpResetError {
    /// Classifies a failed reset request by whether the reset could have
    /// reached the SP.
    ///
    /// mgs-updates classifies the same refusals, in its `RetryableMgsError`
    /// impl for `GatewaySpComponentResetError`. That code also tries the next
    /// MGS after a communication error, which works for updates because they're
    /// retried as a whole. A reboot can't do the same, because it must not send
    /// a second reset.
    fn from_reset_request(
        error: gateway_client::Error<SpComponentResetError>,
    ) -> Self {
        match &error {
            gateway_client::Error::ErrorResponse(response) => {
                match response.as_ref() {
                    SpComponentResetError::ResetSpOfLocalSled => {
                        GatewaySpResetError::Refused(SpResetRefusal::LocalSled)
                    }
                    SpComponentResetError::ResetSpOfLocalSwitch => {
                        GatewaySpResetError::Refused(
                            SpResetRefusal::LocalSwitch,
                        )
                    }
                    SpComponentResetError::Other { .. } => {
                        GatewaySpResetError::MayHaveReset(error)
                    }
                }
            }
            gateway_client::Error::InvalidRequest(_)
            | gateway_client::Error::CommunicationError(_)
            | gateway_client::Error::InvalidUpgrade(_)
            | gateway_client::Error::ResponseBodyError(_)
            | gateway_client::Error::InvalidResponsePayload(_, _)
            | gateway_client::Error::UnexpectedResponse(_)
            | gateway_client::Error::Custom(_) => {
                GatewaySpResetError::MayHaveReset(error)
            }
        }
    }
}

/// Why MGS refused to reset an SP.
///
/// In production, MGS won't reset the SP of its own sled or switch. After an
/// update, the reset arms a watchdog that MGS has to disarm once the SP is
/// back, and an MGS that has reset its own sled isn't running to disarm it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SpResetRefusal {
    #[error("MGS won't reset the SP of the sled it runs on")]
    LocalSled,
    #[error("MGS won't reset the SP of its own switch")]
    LocalSwitch,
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
    /// The HTTP request to MGS failed. MGS may have been unreachable, it may
    /// have returned an HTTP error, or another client error may have occurred.
    #[error("MGS request failed")]
    MgsRequestFailed(#[source] GatewayClientError),
}

impl GatewayIgnitionError {
    /// Classifies an error from an Ignition request.
    ///
    /// This is private rather than a `From` impl because only Ignition requests
    /// have these semantics. A `?` on any other MGS request should not produce
    /// this type.
    fn from_ignition_request(error: GatewayClientError) -> Self {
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
    fn test_gateway_sp_reset_error_from_reset_request() {
        let response = |error: SpComponentResetError| {
            gateway_client::Error::ErrorResponse(ResponseValue::new(
                error,
                StatusCode::BAD_REQUEST,
                HeaderMap::new(),
            ))
        };

        for (error, expected) in [
            (
                SpComponentResetError::ResetSpOfLocalSled,
                SpResetRefusal::LocalSled,
            ),
            (
                SpComponentResetError::ResetSpOfLocalSwitch,
                SpResetRefusal::LocalSwitch,
            ),
        ] {
            match GatewaySpResetError::from_reset_request(response(error)) {
                GatewaySpResetError::Refused(refusal) => {
                    assert_eq!(refusal, expected);
                }
                other @ GatewaySpResetError::MayHaveReset(_) => {
                    panic!("a local reset refusal is Refused: {other:?}");
                }
            }
        }

        // With any other failure, the reset may have reached the SP, so the
        // failure must never be classified as a refusal. A refusal lets the
        // caller send the reset again through another MGS.
        for error in [
            response(SpComponentResetError::Other {
                error_code: Some("SpCommunicationFailed".to_owned()),
                message: String::new(),
            }),
            gateway_client::Error::InvalidRequest(String::new()),
        ] {
            match GatewaySpResetError::from_reset_request(error) {
                GatewaySpResetError::MayHaveReset(_) => {}
                other @ GatewaySpResetError::Refused(_) => {
                    panic!("other reset failures are MayHaveReset: {other:?}");
                }
            }
        }
    }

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
