// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use api_identity::ObjectIdentity;
use dpd_types::mcast::ExternalMulticastIp;
use omicron_common::address::IpVersion;
use omicron_common::api::external::{
    self, IdentityMetadata, Name, NameOrId, ObjectIdentity,
};
use parse_display::Display;
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::net::IpAddr;
use uuid::Uuid;

use crate::v2026_01_08_00;
use crate::v2026_03_14_00;
use crate::v2026_12_14_01;

/// Identifier for a multicast group: can be a Name, UUID, or IP address.
///
/// This type supports the join-by-IP pattern where users can specify
/// a multicast IP address directly, and the system will auto-discover
/// the pool and find or create the group.
#[derive(Debug, Display, Clone, PartialEq)]
#[display("{0}")]
pub enum MulticastGroupIdentifier {
    Id(Uuid),
    Name(Name),
    Ip(ExternalMulticastIp),
}

impl TryFrom<String> for MulticastGroupIdentifier {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if let Ok(id) = Uuid::parse_str(&value) {
            Ok(MulticastGroupIdentifier::Id(id))
        } else if let Ok(ip) = value.parse::<IpAddr>() {
            ExternalMulticastIp::new(ip)
                .map(MulticastGroupIdentifier::Ip)
                .map_err(|e| format!("invalid multicast group address: {e}"))
        } else {
            Name::try_from(value).map(MulticastGroupIdentifier::Name)
        }
    }
}

impl Serialize for MulticastGroupIdentifier {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for MulticastGroupIdentifier {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        MulticastGroupIdentifier::try_from(s).map_err(de::Error::custom)
    }
}

impl JsonSchema for MulticastGroupIdentifier {
    fn schema_name() -> String {
        "MulticastGroupIdentifier".to_string()
    }

    fn json_schema(
        _generator: &mut schemars::r#gen::SchemaGenerator,
    ) -> schemars::schema::Schema {
        schemars::schema::SchemaObject {
            instance_type: Some(schemars::schema::InstanceType::String.into()),
            metadata: Some(Box::new(schemars::schema::Metadata {
                title: Some("A multicast group identifier".to_string()),
                description: Some(
                    "Can be a UUID, a name, or an IP address".to_string(),
                ),
                ..Default::default()
            })),
            ..Default::default()
        }
        .into()
    }
}

#[derive(Deserialize, JsonSchema, Clone)]
pub struct MulticastGroupSelector {
    /// Name, ID, or IP address of the multicast group (fleet-scoped)
    pub multicast_group: MulticastGroupIdentifier,
}

/// Path parameters for multicast group operations.
#[derive(Serialize, Deserialize, JsonSchema)]
pub struct MulticastGroupPath {
    /// Name, ID, or IP address of the multicast group
    pub multicast_group: MulticastGroupIdentifier,
}

/// Path parameters for instance multicast group operations.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct InstanceMulticastGroupPath {
    /// Name or ID of the instance
    pub instance: NameOrId,
    /// Name, ID, or IP address of the multicast group
    pub multicast_group: MulticastGroupIdentifier,
}

impl TryFrom<v2026_01_08_00::multicast::MulticastGroupIdentifier>
    for MulticastGroupIdentifier
{
    type Error = external::Error;

    fn try_from(
        old: v2026_01_08_00::multicast::MulticastGroupIdentifier,
    ) -> Result<Self, Self::Error> {
        match old {
            v2026_01_08_00::multicast::MulticastGroupIdentifier::Id(id) => {
                Ok(MulticastGroupIdentifier::Id(id))
            }
            v2026_01_08_00::multicast::MulticastGroupIdentifier::Name(name) => {
                Ok(MulticastGroupIdentifier::Name(name))
            }
            v2026_01_08_00::multicast::MulticastGroupIdentifier::Ip(ip) => {
                ExternalMulticastIp::new(ip)
                    .map(MulticastGroupIdentifier::Ip)
                    .map_err(|e| {
                        external::Error::invalid_request(format!(
                            "invalid multicast group address: {e}"
                        ))
                    })
            }
        }
    }
}

impl TryFrom<v2026_01_08_00::multicast::MulticastGroupPath>
    for MulticastGroupPath
{
    type Error = external::Error;

    fn try_from(
        old: v2026_01_08_00::multicast::MulticastGroupPath,
    ) -> Result<Self, Self::Error> {
        Ok(Self { multicast_group: old.multicast_group.try_into()? })
    }
}

impl TryFrom<v2026_01_08_00::multicast::InstanceMulticastGroupPath>
    for InstanceMulticastGroupPath
{
    type Error = external::Error;

    fn try_from(
        old: v2026_01_08_00::multicast::InstanceMulticastGroupPath,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            instance: old.instance,
            multicast_group: old.multicast_group.try_into()?,
        })
    }
}

/// Specification for joining a multicast group with optional source filtering.
///
/// Used in `InstanceCreate` and `InstanceUpdate` to specify multicast group
/// membership along with per-member source IP configuration.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct MulticastGroupJoinSpec {
    /// The multicast group to join, specified by name, UUID, or IP address.
    pub group: MulticastGroupIdentifier,

    /// To join an SSM group (IPv4 `232.0.0.0/8`, IPv6 `ff3x` or `ffbx`
    /// with a zero prefix-length octet), specify at least one source IP.
    /// Source IPs are optional for ASM groups.
    #[serde(default)]
    pub source_ips: Option<Vec<IpAddr>>,

    /// IP version for pool selection when creating a group by name.
    /// If omitted, Nexus infers the IP version from the source IPs when
    /// all are of the same family. Without sources, specify `ip_version`
    /// if both IPv4 and IPv6 ASM pools are linked to the silo.
    #[serde(default)]
    pub ip_version: Option<IpVersion>,
}

impl TryFrom<v2026_01_08_00::multicast::MulticastGroupJoinSpec>
    for MulticastGroupJoinSpec
{
    type Error = external::Error;

    fn try_from(
        old: v2026_01_08_00::multicast::MulticastGroupJoinSpec,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            group: old.group.try_into()?,
            source_ips: old.source_ips,
            ip_version: old.ip_version,
        })
    }
}

/// Parameters for joining an instance to a multicast group.
///
/// When joining by IP address, the pool containing the multicast IP is
/// auto-discovered from all linked multicast pools.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, Default)]
pub struct InstanceMulticastGroupJoin {
    /// To join an SSM group (IPv4 `232.0.0.0/8`, IPv6 `ff3x` or `ffbx`
    /// with a zero prefix-length octet), specify at least one source IP.
    /// Source IPs are optional for ASM groups.
    #[serde(default)]
    pub source_ips: Option<Vec<IpAddr>>,

    /// IP version for pool selection when creating a group by name.
    /// If omitted, Nexus infers the IP version from the source IPs when
    /// all are of the same family. Without sources, specify `ip_version`
    /// if both IPv4 and IPv6 ASM pools are linked to the silo.
    #[serde(default)]
    pub ip_version: Option<IpVersion>,
}

impl From<v2026_01_08_00::multicast::InstanceMulticastGroupJoin>
    for InstanceMulticastGroupJoin
{
    fn from(
        old: v2026_01_08_00::multicast::InstanceMulticastGroupJoin,
    ) -> Self {
        Self { source_ips: old.source_ips, ip_version: old.ip_version }
    }
}

/// View of a Multicast Group
#[derive(
    ObjectIdentity, Debug, PartialEq, Clone, Deserialize, Serialize, JsonSchema,
)]
pub struct MulticastGroup {
    #[serde(flatten)]
    pub identity: IdentityMetadata,
    /// The multicast IP address held by this resource.
    pub multicast_ip: IpAddr,
    /// Deduplicated union of source IPs specified by members.
    ///
    /// Contains only sources from members that joined with explicit `source_ips`.
    /// Members using any-source multicast (empty `source_ips`) do not contribute,
    /// so a non-empty value does not imply all members use source filtering.
    /// For SSM addresses (IPv4 `232.0.0.0/8`, IPv6 `ff3x` or `ffbx` with a zero
    /// prefix-length octet), each member specifies at least one source.
    pub source_ips: Vec<IpAddr>,
    /// True if any member joined without specifying source IPs (any-source).
    ///
    /// When true, at least one member receives traffic from any source rather
    /// than filtering to specific sources.
    pub has_any_source_member: bool,
    /// The ID of the IP pool this resource belongs to.
    pub ip_pool_id: Uuid,
    /// Current state of the multicast group.
    pub state: String,
}

impl From<MulticastGroup> for v2026_03_14_00::multicast::MulticastGroup {
    fn from(new: MulticastGroup) -> Self {
        Self {
            identity: new.identity,
            multicast_ip: new.multicast_ip,
            source_ips: new.source_ips,
            has_any_source_member: new.has_any_source_member,
            ip_pool_id: new.ip_pool_id,
            state: new.state,
        }
    }
}

/// View of a multicast group member.
///
/// A member is either an instance or an instrumentation probe. The `kind`
/// field is `instance` or `probe` and determines whether the member has an
/// `instance_id` or a `probe_id`.
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MulticastGroupMember {
    /// Instance member.
    Instance(InstanceMulticastMember),
    /// Instrumentation probe member.
    Probe(ProbeMulticastMember),
}

/// View of an instance's membership in a multicast group.
#[derive(
    ObjectIdentity, Debug, PartialEq, Clone, Deserialize, Serialize, JsonSchema,
)]
pub struct InstanceMulticastMember {
    #[serde(flatten)]
    pub identity: IdentityMetadata,
    /// The ID of the multicast group this member belongs to.
    pub multicast_group_id: Uuid,
    /// The multicast IP address of the group this member belongs to.
    pub multicast_ip: IpAddr,
    /// The ID of the instance that is a member of this group.
    pub instance_id: Uuid,
    /// Source IP addresses for this member's multicast subscription.
    ///
    /// - **ASM**: Sources are optional. Empty array means any source is allowed.
    ///   Non-empty array enables source filtering (IGMPv3/MLDv2).
    /// - **SSM**: Sources are required for SSM addresses (IPv4 `232.0.0.0/8`,
    ///   IPv6 `ff3x` or `ffbx` with a zero prefix-length octet).
    pub source_ips: Vec<IpAddr>,
    /// Current state of the multicast group membership.
    pub state: String,
}

/// View of an instrumentation probe's membership in a multicast group.
#[derive(
    ObjectIdentity, Debug, PartialEq, Clone, Deserialize, Serialize, JsonSchema,
)]
pub struct ProbeMulticastMember {
    #[serde(flatten)]
    pub identity: IdentityMetadata,
    /// The ID of the multicast group this member belongs to.
    pub multicast_group_id: Uuid,
    /// The multicast IP address of the group this member belongs to.
    pub multicast_ip: IpAddr,
    /// The ID of the instrumentation probe that is a member of this group.
    pub probe_id: Uuid,
    /// Source IP addresses for this member's multicast subscription.
    ///
    /// - **ASM**: Sources are optional. Empty array means any source is allowed.
    ///   Non-empty array enables source filtering (IGMPv3/MLDv2).
    /// - **SSM**: Sources are required for SSM addresses (IPv4 `232.0.0.0/8`,
    ///   IPv6 `ff3x` or `ffbx` with a zero prefix-length octet).
    pub source_ips: Vec<IpAddr>,
    /// Current state of the multicast group membership.
    pub state: String,
}

impl From<MulticastGroupMember>
    for v2026_12_14_01::multicast::MulticastGroupMember
{
    fn from(new: MulticastGroupMember) -> Self {
        match new {
            MulticastGroupMember::Instance(m) => Self::Instance(m.into()),
            MulticastGroupMember::Probe(m) => Self::Probe(m.into()),
        }
    }
}

impl From<InstanceMulticastMember>
    for v2026_12_14_01::multicast::InstanceMulticastMember
{
    fn from(new: InstanceMulticastMember) -> Self {
        Self {
            identity: new.identity,
            multicast_group_id: new.multicast_group_id,
            multicast_ip: new.multicast_ip,
            instance_id: new.instance_id,
            source_ips: new.source_ips,
            state: new.state,
        }
    }
}

impl From<ProbeMulticastMember>
    for v2026_12_14_01::multicast::ProbeMulticastMember
{
    fn from(new: ProbeMulticastMember) -> Self {
        Self {
            identity: new.identity,
            multicast_group_id: new.multicast_group_id,
            multicast_ip: new.multicast_ip,
            probe_id: new.probe_id,
            source_ips: new.source_ips,
            state: new.state,
        }
    }
}
