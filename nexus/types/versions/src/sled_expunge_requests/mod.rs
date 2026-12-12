// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `SLED_EXPUNGE_REQUESTS` of the Nexus external API.
//!
//! Adds the `/v1/system/hardware/sleds/{sled_id}/expunge` endpoint, which
//! expunges a sled asynchronously, and the `sled-expunge-requests` endpoints
//! for following those requests, as described in [RFD 747].
//!
//! [RFD 747]: https://rfd.shared.oxide.computer/rfd/0747

pub mod path_params;
pub mod sled;
