// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Multicast group types for version `MULTICAST_MEMBER_PARENT_KIND`.

use api_identity::ObjectIdentity;
use omicron_common::api::external::{IdentityMetadata, ObjectIdentity};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use uuid::Uuid;

use crate::v2026_01_08_00;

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
    /// - **SSM**: Sources are required for SSM addresses (232/8, ff3x::/32).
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
    /// - **SSM**: Sources are required for SSM addresses (232/8, ff3x::/32).
    pub source_ips: Vec<IpAddr>,
    /// Current state of the multicast group membership.
    pub state: String,
}

impl From<InstanceMulticastMember>
    for v2026_01_08_00::multicast::MulticastGroupMember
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
