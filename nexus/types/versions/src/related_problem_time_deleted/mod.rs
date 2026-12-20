// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Version `RELATED_PROBLEM_TIME_DELETED` of the Nexus external API.
//!
//! Adds a `time_deleted` field to `RelatedProblem`, so that callers can
//! distinguish deleted causes and consequences from resolved-but-not-deleted
//! ones.

pub mod problem;
