// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `ADD_PROBLEM_RESOLUTIONS` of the Nexus external API.
//!
//! Replaces the `state` field of `Problem` with a `status` field, which also
//! includes the time at which a resolved problem's condition ended and a
//! description of why it was resolved.

pub mod problem;
