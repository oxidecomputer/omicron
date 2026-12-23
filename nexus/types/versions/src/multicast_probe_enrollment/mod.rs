// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `MULTICAST_PROBE_ENROLLMENT` of the Nexus external API.
//!
//! Adds `multicast_groups` to `ProbeCreate`. A probe created with entries in
//! this list becomes a member of each group, with a `probe` as the parent kind.

pub mod probe;
