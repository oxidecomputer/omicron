// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Well-known DNS names and related types for internal DNS (see RFD 248)

use omicron_uuid_kinds::{OmicronZoneUuid, SledUuid};
use strum::{EnumIter, IntoEnumIterator};

/// Name for the special boundary NTP DNS name
///
/// chrony does not support SRV records. This name resolves to AAAA records for
/// each boundary NTP zone, and then we can point internal NTP chrony instances
/// at this name for it to find the boundary NTP zones.
pub const BOUNDARY_NTP_DNS_NAME: &str = "boundary-ntp";

/// Name for the special OpenTelemetry collector DNS name
///
/// CockroachDB does not support SRV records for its trace collector address.
/// This name resolves to AAAA records for each collector zone.
pub const OTEL_COLLECTOR_DNS_NAME: &str = "otel-collector";

/// Name for the control plane DNS zone
pub const DNS_ZONE: &str = "control-plane.oxide.internal";

/// Name for the delegated external DNS zone that's used in testing and
/// development
pub const DNS_ZONE_EXTERNAL_TESTING: &str = "oxide-dev.test";

/// Label for records associated with a zone itself, rather than any names
/// inside it.
///
/// This string is not part of a valid DNS name; no query can actually be
/// issued for `@.<ZONE>`. The string is chosen to match with what users might
/// expect with the prior experience of zone files for more traditional DNS
/// servers - in cases where zone files are actual literal text files either
/// manually or programmatically constructed, records of this nature are
/// typically described with the name "@".
pub const ZONE_APEX_NAME: &str = "@";

/// Names of services within the control plane
#[derive(
    Clone, Copy, Debug, Hash, Eq, Ord, PartialEq, PartialOrd, EnumIter,
)]
pub enum ServiceName {
    /// The HTTP interface to a single-node ClickHouse server.
    Clickhouse,
    /// The HTTP interface for managing clickhouse keepers
    ClickhouseAdminKeeper,
    /// The HTTP interface for managing replicated clickhouse servers
    ClickhouseAdminServer,
    /// The HTTP interface for managing a single node clickhouse server
    ClickhouseAdminSingleServer,
    /// The native TCP interface to a ClickHouse server.
    ///
    /// NOTE: This is used for a single-node ClickHouse installation.
    ClickhouseNative,
    /// The native TCP interface to a ClickHouse server.
    ///
    /// NOTE: This is used for a replicated cluster ClickHouse installation.
    ClickhouseClusterNative,
    /// The TCP interface to a ClickHouse Keeper server.
    ClickhouseKeeper,
    /// The HTTP interface to a replicated ClickHouse server.
    ClickhouseServer,
    Cockroach,
    InternalDns,
    ExternalDns,
    Nexus,
    NexusLockstep,
    /// The OTLP/HTTP interface to an OpenTelemetry collector.
    OtelCollector,
    Oximeter,
    /// Determines whether to read from a replicated cluster or single-node
    /// ClickHouse installation.
    OximeterReader,
    ManagementGatewayService,
    RepoDepot,
    Dendrite,
    CruciblePantry,
    SledAgent(SledUuid),
    Crucible(OmicronZoneUuid),
    BoundaryNtp,
    InternalNtp,
    Mgd,
    Ddm,
}

impl ServiceName {
    /// Returns an iterator over all service name variants.
    ///
    /// Service names with associated data, such as [`Self::SledAgent`] and
    /// [`Self::Crucible`], will have default values associated with them. When
    /// iterating over these service names, ensure that you provide the expected
    /// values associated with them.
    pub fn iter() -> impl Iterator<Item = Self> {
        <Self as IntoEnumIterator>::iter()
    }

    fn service_kind(&self) -> &'static str {
        match self {
            ServiceName::Clickhouse => "clickhouse",
            ServiceName::ClickhouseAdminKeeper => "clickhouse-admin-keeper",
            ServiceName::ClickhouseAdminServer => "clickhouse-admin-server",
            ServiceName::ClickhouseAdminSingleServer => {
                "clickhouse-admin-single-server"
            }
            ServiceName::ClickhouseNative => "clickhouse-native",
            ServiceName::ClickhouseClusterNative => "clickhouse-cluster-native",
            ServiceName::ClickhouseKeeper => "clickhouse-keeper",
            ServiceName::ClickhouseServer => "clickhouse-server",
            ServiceName::Cockroach => "cockroach",
            ServiceName::ExternalDns => "external-dns",
            ServiceName::InternalDns => "nameservice",
            ServiceName::Nexus => "nexus",
            ServiceName::NexusLockstep => "nexus-lockstep",
            ServiceName::OtelCollector => "otel-collector",
            ServiceName::Oximeter => "oximeter",
            ServiceName::OximeterReader => "oximeter-reader",
            ServiceName::ManagementGatewayService => "mgs",
            ServiceName::RepoDepot => "repo-depot",
            ServiceName::Dendrite => "dendrite",
            ServiceName::CruciblePantry => "crucible-pantry",
            ServiceName::SledAgent(_) => "sledagent",
            ServiceName::Crucible(_) => "crucible",
            ServiceName::BoundaryNtp => "boundary-ntp",
            ServiceName::InternalNtp => "internal-ntp",
            ServiceName::Mgd => "mgd",
            ServiceName::Ddm => "ddm",
        }
    }

    /// Returns the DNS name for this service, ignoring the zone part of the DNS
    /// name
    pub fn dns_name(&self) -> String {
        match self {
            ServiceName::Clickhouse
            | ServiceName::ClickhouseAdminKeeper
            | ServiceName::ClickhouseAdminServer
            | ServiceName::ClickhouseAdminSingleServer
            | ServiceName::ClickhouseNative
            | ServiceName::ClickhouseClusterNative
            | ServiceName::ClickhouseKeeper
            | ServiceName::ClickhouseServer
            | ServiceName::Cockroach
            | ServiceName::InternalDns
            | ServiceName::ExternalDns
            | ServiceName::Nexus
            | ServiceName::NexusLockstep
            | ServiceName::OtelCollector
            | ServiceName::Oximeter
            | ServiceName::OximeterReader
            | ServiceName::ManagementGatewayService
            | ServiceName::RepoDepot
            | ServiceName::Dendrite
            | ServiceName::CruciblePantry
            | ServiceName::BoundaryNtp
            | ServiceName::InternalNtp
            | ServiceName::Mgd
            | ServiceName::Ddm => {
                format!("_{}._tcp", self.service_kind())
            }
            ServiceName::SledAgent(id) => {
                format!("_{}._tcp.{}", self.service_kind(), id)
            }
            ServiceName::Crucible(id) => {
                format!("_{}._tcp.{}", self.service_kind(), id)
            }
        }
    }

    /// Returns the full DNS name of this service
    pub fn srv_name(&self) -> String {
        format!("{}.{DNS_ZONE}", self.dns_name())
    }
}
