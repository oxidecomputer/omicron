// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Pure-function decision logic and operator-facing messages for the
//! `sled_expunge` background task (RFD 747).

mod messages;
mod power_off;
mod presence;
mod trust_quorum;

pub use messages::InvariantViolationReason;
pub use messages::NeedsAttention;
pub use power_off::PowerOffAttemptDecision;
pub use power_off::PowerOffRecordedCubbyDecision;
pub use power_off::RackCheckDecision;
pub use power_off::SpReadingDecision;
pub use presence::RackCubbyScan;
pub use presence::SledCubbyIdentity;
pub use presence::SledCubbyIdentityEntry;
pub use presence::SledExpungeCubbiesToScan;
pub use presence::SledExpungeInventoryPresence;
pub use presence::SledExpungeScanPresence;
pub use presence::SledPowerReading;
pub use trust_quorum::REMOVAL_PREPARING_ATTENTION_THRESHOLD;
pub use trust_quorum::TqDecision;
