// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Pure-function decision logic and operator-facing messages for the
//! `sled_expunge` background task (RFD 747).

mod messages;
mod trust_quorum;

pub use messages::InvariantViolationReason;
pub use messages::NeedsAttention;
pub use trust_quorum::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
pub use trust_quorum::TqDecision;
pub use trust_quorum::decide_tq;
