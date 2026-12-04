// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use gateway_types::component::SpIdentifier;
use gateway_types::component::SpType;
use iddqd::IdHashMap;
use iddqd::IdOrdMap;
use omicron_common::backoff::{self, BackoffError};
use omicron_common::http_client::internal_http_client;
use omicron_uuid_kinds::RackUuid;
use parallel_task_set::ParallelTaskSet;
use sled_agent_types::early_networking::SwitchSlot;
use slog::{Logger, o};
use slog_error_chain::InlineErrorChain;
use std::collections::HashMap;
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
    Other(#[from] ClientError),
}

type ClientError = gateway_client::Error<gateway_client::types::Error>;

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
                        ClientError::ErrorResponse(ref rsp)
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
}

impl iddqd::IdOrdItem for GatewayClient {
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
    /// A map of gateway addresses to rack IDs. This is *mostly* used for
    /// de-duplication in the case that DNS gives us the same address more than
    /// once, but it also allows us to, given an IP address, determine what rack
    /// that address would let us talk to. Which is maybe something someone
    /// might have a use for, at some point?
    ///
    /// N.B. that this is only ever used for looking stuff up, and never
    /// iterated over, so it need not be a BTreeMap.
    rack_by_addr: HashMap<SocketAddrV6, RackUuid>,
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
        let mut this = Self {
            by_rack: IdHashMap::default(),
            unknown: IdOrdMap::default(),
            rack_by_addr: HashMap::default(),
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

    fn insert_discovery_result(
        &mut self,
        rack_id: Result<RackUuid, RackIdError>,
        gateway: GatewayClient,
    ) {
        match rack_id {
            Ok(rack_id) => {
                if self.rack_by_addr.insert(gateway.addr, rack_id).is_some() {
                    // Oh, we already discovered the rack ID for this gateway
                    // address. This could happen if the DNS lookup may have
                    // returned this MGS address multiple times. Nothing else to
                    // do here, in that case!
                    return;
                }
                // Again, because we may have already resolved this address, we
                // may have previously recorded that we *couldn't* discover the
                // rack ID for this address. If we did so, un-record the error.
                let _ = self.unknown.remove(&gateway.addr);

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
                // The DNS lookup may have returned this MGS address multiple
                // times. If we have successfully determined the rack ID for
                // this address, the error can be disregarded.
                if !self.rack_by_addr.contains_key(&gateway.addr) {
                    self.unknown.insert_overwrite(UnknownGateway {
                        client: gateway,
                        error,
                    });
                }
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

    /// Looks up the rack ID for the gateway with the provided `addr`. The
    /// returned `GatewayDiscoveryResult` indicates whether the address
    /// corresponds to a discovered gateway, and, if so, the rack ID of that
    /// gateway.
    pub fn rack_for_addr(
        &self,
        addr: SocketAddrV6,
    ) -> GatewayDiscoveryResult<'_> {
        // Do we have a discovered gateway with this address? If so, return its
        // rack ID.
        if let Some(rack_id) = self.rack_by_addr.get(&addr).copied() {
            return GatewayDiscoveryResult::RackId(rack_id);
        }

        // Okay, we don't know its rack ID. But, is this a gateway we weren't
        // able to learn the rack ID for?
        if let Some(UnknownGateway { error, .. }) = self.unknown.get(&addr) {
            return GatewayDiscoveryResult::RackIdUnknown(error);
        }

        // Guess not!
        GatewayDiscoveryResult::NoSuchGateway
    }
}

/// Return value of
pub enum GatewayDiscoveryResult<'err> {
    /// The DNS resolution did not return the provided address.
    NoSuchGateway,
    /// The address corresponds to a real gateway, but that gateway's rack ID
    /// could not be determined.
    RackIdUnknown(&'err RackIdError),
    /// The address corresponds to a gateway for `rack_id`.
    RackId(RackUuid),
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
