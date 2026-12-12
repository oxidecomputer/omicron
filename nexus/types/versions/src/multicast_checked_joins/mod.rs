// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `MULTICAST_CHECKED_JOINS` of the Nexus external API.
//!
//! Changes `MulticastGroupIdentifier` in multicast group paths and
//! `MulticastGroupJoinSpec` to make use of Dendrite's validated
//! `ExternalMulticastIp` instead of an `IpAddr`. The identifier's schema is
//! unchanged.
//!
//! Updates the multicast join docs for the SSM definition and for inferring
//! `ip_version` from source IPs, as well as the `multicast_groups` docs on
//! `InstanceCreate` and `InstanceUpdate` (which also hold the new
//! `MulticastGroupJoinSpec`). `MulticastGroup` and `MulticastGroupMember`
//! change for the same SSM definition.

pub mod instance;
pub mod multicast;
