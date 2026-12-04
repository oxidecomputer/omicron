// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_client::types::IgnitionCommand;
use gateway_types::component::PowerState;
use gateway_types::component::SpIdentifier;
use gateway_types::component::SpType;
use nexus_types::inventory::CubbyUnidentified;
use nexus_types::sled_expunge::MgsPowerOffFailure;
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
use std::collections::BTreeSet;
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

        // XXX eliza is going to dedup addresses in a better way in
        // https://github.com/oxidecomputer/omicron/pull/12026
        let mut seen = BTreeSet::new();
        Ok(addrs
            .into_iter()
            .filter(move |addr| seen.insert(*addr))
            .map(move |addr| Self::from_addr(log, addr)))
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

    /// Read the baseboard and power state of the sled in sled cubby `slot`
    /// through this MGS.
    pub async fn read_sled_cubby(
        &self,
        log: &Logger,
        slot: u16,
    ) -> Result<SledCubbyReading, CubbyUnidentified> {
        let state = match self.client.sp_get(&SpType::Sled, slot).await {
            Ok(response) => response.into_inner(),
            Err(error) => {
                return Err(classify_sp_get_error(
                    log, self.addr, slot, &error,
                ));
            }
        };
        let baseboard_id = BaseboardId {
            part_number: state.model,
            serial_number: state.serial_number,
        };
        Ok(SledCubbyReading { baseboard_id, power_state: state.power_state })
    }

    /// Sends an ignition power-off to the sled in sled cubby `slot` through
    /// this MGS.
    ///
    /// On success, the cubby's power is already cut.
    pub async fn ignition_power_off_sled(
        &self,
        log: &Logger,
        slot: u16,
    ) -> Result<(), MgsPowerOffFailure> {
        match self
            .client
            .ignition_command(&SpType::Sled, slot, IgnitionCommand::PowerOff)
            .await
        {
            Ok(_) => {
                info!(
                    log,
                    "powered off sled through ignition";
                    "mgs_addr" => %self.addr,
                    "slot" => slot,
                );
                Ok(())
            }
            Err(error) => {
                let error = InlineErrorChain::new(&error).to_string();
                warn!(
                    log,
                    "failed to power off sled through ignition";
                    "mgs_addr" => %self.addr,
                    "slot" => slot,
                    "error" => &error,
                );
                Err(MgsPowerOffFailure::IgnitionPowerOffFailed { error })
            }
        }
    }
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
    by_rack: iddqd::IdHashMap<RackGateways>,
    unknown: Vec<(GatewayClient, RackIdError)>,
}

impl GatewaysByRack {
    pub async fn resolve_all_gateways(
        log: &Logger,
        resolver: &internal_dns_resolver::Resolver,
    ) -> Result<Self, anyhow::Error> {
        let gateways =
            GatewayClient::resolve_all_gateways(log, resolver).await?;

        // Now that we've resolved all the gateways, ask them what racks they
        // are part of. We'll do this in parallel, with a concurrency limit. The
        // default limit from `ParallelTaskSet` ought to be plenty.
        let mut tasks = ParallelTaskSet::new();
        let mut this =
            Self { by_rack: iddqd::IdHashMap::default(), unknown: Vec::new() };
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
            Err(e) => {
                self.unknown.push((gateway, e));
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
    pub fn unknown(&self) -> &[(GatewayClient, RackIdError)] {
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SledCubbyReading {
    pub baseboard_id: BaseboardId,
    pub power_state: PowerState,
}

fn classify_sp_get_error(
    log: &Logger,
    mgs_addr: SocketAddrV6,
    slot: u16,
    error: &GatewayClientError,
) -> CubbyUnidentified {
    let message = InlineErrorChain::new(error).to_string();
    match error {
        GatewayClientError::ErrorResponse(response)
            if response.error_code.as_deref()
                == Some("SpCommunicationFailed") =>
        {
            // This is the only error we classify as `SpUnreachable`.
            info!(
                log,
                "MGS could not reach the sled's SP";
                "mgs_addr" => %mgs_addr,
                "slot" => slot,
                "error" => &message,
            );
            CubbyUnidentified::SpUnreachable { error: message }
        }
        // All other errors are classified as `MgsRequestFailed`.
        GatewayClientError::ErrorResponse(_)
        | GatewayClientError::InvalidRequest(_)
        | GatewayClientError::CommunicationError(_)
        | GatewayClientError::InvalidUpgrade(_)
        | GatewayClientError::ResponseBodyError(_)
        | GatewayClientError::InvalidResponsePayload(_, _)
        | GatewayClientError::UnexpectedResponse(_)
        | GatewayClientError::Custom(_) => {
            warn!(
                log,
                "reading the sled's SP state through MGS failed";
                "mgs_addr" => %mgs_addr,
                "slot" => slot,
                "error" => &message,
            );
            CubbyUnidentified::MgsRequestFailed { error: message }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_client::ResponseValue;
    use omicron_test_utils::dev::test_setup_log;
    use reqwest::StatusCode;
    use reqwest::header::HeaderMap;
    use std::net::Ipv6Addr;

    // --- MGS errors ---

    #[test]
    fn test_classify_sp_get_error() {
        let logctx = test_setup_log("test_classify_sp_get_error");
        let log = &logctx.log;
        let mgs_addr = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 12225, 0, 0);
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
        assert_eq!(
            classify_sp_get_error(log, mgs_addr, 0, &sp_unreachable),
            CubbyUnidentified::SpUnreachable {
                error: InlineErrorChain::new(&sp_unreachable).to_string(),
            },
        );
        let mgs_request_failed = [
            response(Some("DiscoveryNotYetComplete")),
            response(Some("Timeout")),
            response(None),
            GatewayClientError::InvalidRequest(String::new()),
        ];
        for error in mgs_request_failed {
            assert_eq!(
                classify_sp_get_error(log, mgs_addr, 0, &error),
                CubbyUnidentified::MgsRequestFailed {
                    error: InlineErrorChain::new(&error).to_string(),
                },
                "{error}",
            );
        }
        logctx.cleanup_successful();
    }
}
