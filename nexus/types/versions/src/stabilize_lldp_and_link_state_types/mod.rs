// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `STABILIZE_LLDP_AND_LINK_STATE_TYPES` of the nexus API.
//!
//! Nexus previously used similar types from the [`lldp_protocol`] crate.
//! Those definitions are copied here for better API control.
//!
//! Doing so duplicates some code, but these aren't strictly
//! "protocol" types with unambiguous definitions. It's reasonable
//! to assume lldpd and nexus may want to iterate them in the future.

pub mod networking;
