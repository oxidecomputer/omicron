// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `MULTICAST_MEMBER_PARENT_KIND` of the Nexus external API.
//!
//! Changes `MulticastGroupMember` from a struct with an `instance_id` field to
//! an enum tagged by `kind`, with `InstanceMulticastMember` and
//! `ProbeMulticastMember` variants. The instance multicast group list and join
//! endpoints now return `InstanceMulticastMember`.

pub mod multicast;
