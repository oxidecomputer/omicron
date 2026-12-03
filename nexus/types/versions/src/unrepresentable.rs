// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The error for converting a value to an older API version that has no way
//! to express it.
//!
//! `nexus-external-api` handles turning this into an HttpError because
//! it knows the current API version and the system version.

/// Something in a newer API version that an older one cannot express
#[derive(Debug)]
pub struct Unrepresentable {
    /// Noun phrase, e.g. "an instance with the `amd_turin_v2` CPU platform".
    pub what: &'static str,
}
