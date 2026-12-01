// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use chrono::DateTime;
use chrono::Utc;
use omicron_generation_kinds::SledExpungeRequestGeneration;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use sled_hardware_types::BaseboardId;
use std::fmt;
use trust_quorum_types::types::Epoch;

/// A request to power off and expunge a sled (RFD 747).
///
/// Decoded from a row of the `sled_expunge_request` table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SledExpungeRequest {
    pub id: SledExpungeRequestUuid,
    pub rack_id: RackUuid,
    pub sled_id: SledUuid,
    /// The sled's baseboard, as a key into the `hw_baseboard_id` table.
    ///
    /// Why track this and not just use the sled ID? Because a baseboard can
    /// outlive the corresponding sled's control plane object. For example, if
    /// a sled is manually clean slated before its expunge is marked as
    /// completed, we want to ensure that the baseboard can't get re-adopted
    /// until the expunge state machine reaches completion.
    pub hw_baseboard_id: DbBaseboardUuid,
    /// The part and serial numbers of `hw_baseboard_id`.
    ///
    /// The background task uses these to match up this request with data
    /// returned from MGS. They also go into operator-facing messages.
    pub baseboard_id: BaseboardId,
    /// The version of the rack membership change that removes the sled.
    pub tq_epoch: Epoch,
    pub state: SledExpungeRequestState,
    pub time_created: DateTime<Utc>,
    pub time_modified: DateTime<Utc>,
    /// The time [`Self::state`] was last updated.
    ///
    /// Unlike `time_modified`, this isn't changed on writes that don't change
    /// the state, such as recording a cubby or error. Finished states are
    /// final, so in those cases this is the time at which it was completed.
    pub time_state_updated: DateTime<Utc>,
    /// The generation number of the request row.
    ///
    /// In general, generation numbers are needed if there are cycles in the
    /// state machine graph. The sled expunge state machine is mostly linear,
    /// but there are some potential cycles with powering off. We could either
    /// ignore those cases as theoretical or just use generation numbers
    /// consistently as a CAS guard. We choose the latter for simplicity.
    pub generation: SledExpungeRequestGeneration,
}

/// The state of a sled expunge request.
///
/// In the unfinished states, `last_error` describes a problem that the
/// background task is retrying, if there is one. It is cleared when the
/// request moves to its next state.
///
/// `last_error` and the `reason` of `InvariantViolation` are shown to
/// operators as is, so they must not contain raw MGS or SQL errors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeRequestState {
    /// We're waiting for trust quorum to complete.
    WaitingForTrustQuorum {
        /// The cubby recorded at creation, or `None` if the sled wasn't found
        /// at that time.
        cubby: Option<SledExpungeRecordedCubby>,
        last_error: Option<String>,
    },
    /// The sled is currently being powered off.
    PoweringOff {
        /// The cubby the sled was last known to be in, or `None` if it is
        /// unknown.
        cubby: Option<SledExpungeRecordedCubby>,
        last_error: Option<String>,
    },
    /// The sled is currently being expunged.
    Expunging { power_off: SledExpungePowerOff, last_error: Option<String> },
    /// The request is completed.
    Done { power_off: SledExpungePowerOff, time_completed: DateTime<Utc> },
    /// The request was aborted.
    ///
    /// Currently, this can only occur due to a trust quorum reconfiguration
    /// being cancelled at the Preparing state. Once trust quorum has moved past
    /// that state, sled expungement is irrevocable.
    Aborted {
        cubby: Option<SledExpungeRecordedCubby>,
        time_completed: DateTime<Utc>,
    },
    /// An invariant was broken while the request was being carried out.
    ///
    /// This can only occur due to:
    ///
    /// * A programming error in Nexus.
    /// * Poking at state with omdb.
    ///
    /// Sled expungement does not have a "failed" state representing
    /// operational errors; instead, the background task retries requests
    /// forever.
    InvariantViolation {
        power_off: SledExpungePowerOffProgress,
        reason: String,
        time_completed: DateTime<Utc>,
    },
}

impl SledExpungeRequestState {
    pub fn kind(&self) -> SledExpungeRequestStateKind {
        match self {
            Self::WaitingForTrustQuorum { .. } => {
                SledExpungeRequestStateKind::WaitingForTrustQuorum
            }
            Self::PoweringOff { .. } => {
                SledExpungeRequestStateKind::PoweringOff
            }
            Self::Expunging { .. } => SledExpungeRequestStateKind::Expunging,
            Self::Done { .. } => SledExpungeRequestStateKind::Done,
            Self::Aborted { .. } => SledExpungeRequestStateKind::Aborted,
            Self::InvariantViolation { .. } => {
                SledExpungeRequestStateKind::InvariantViolation
            }
        }
    }

    pub fn recorded_cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::WaitingForTrustQuorum { cubby, last_error: _ }
            | Self::PoweringOff { cubby, last_error: _ }
            | Self::Aborted { cubby, time_completed: _ } => *cubby,
            Self::Expunging { power_off, last_error: _ }
            | Self::Done { power_off, time_completed: _ } => power_off.cubby(),
            Self::InvariantViolation {
                power_off,
                reason: _,
                time_completed: _,
            } => power_off.cubby(),
        }
    }
}

/// The state of a sled expunge request without the data. This is what the
/// `state` column stores.
#[derive(
    Copy, Clone, Debug, PartialEq, Eq, strum::VariantArray, strum::IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum SledExpungeRequestStateKind {
    WaitingForTrustQuorum,
    PoweringOff,
    Expunging,
    Done,
    Aborted,
    InvariantViolation,
}

impl SledExpungeRequestStateKind {
    pub const ALL: &'static [Self] = <Self as strum::VariantArray>::VARIANTS;

    /// Returns true if the request is in a finished state.
    ///
    /// This is the canonical list of finished states.
    /// `DbSledExpungeRequestState::FINISHED` is computed from it, and the
    /// partial indexes and CHECK constraints in dbinit.sql must also list the
    /// same states.
    pub const fn is_finished(&self) -> bool {
        match self {
            Self::WaitingForTrustQuorum
            | Self::PoweringOff
            | Self::Expunging => false,
            Self::Done | Self::Aborted | Self::InvariantViolation => true,
        }
    }

    pub fn label(&self) -> &'static str {
        self.into()
    }
}

impl fmt::Display for SledExpungeRequestStateKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// The cubby that a request's sled was last known to be in, and the way in
/// which we learned that.
///
/// This is recorded at creation:
///
/// * From inventory, if present there.
/// * Otherwise, from a live scan of the powered sled cubbies.
///
/// This can also be populated or updated during the powering-off step if a
/// sled that wasn't found at creation is seen again, or if the sled is found
/// in a different cubby.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SledExpungeRecordedCubby {
    /// The slot number that MGS reports for the sled's service processor.
    ///
    /// This is between 0 and 31, inclusive. The `sp_slot_is_sled_cubby` CHECK
    /// constraint enforces that in the database, but this type doesn't.
    pub slot: u16,
    pub source: SledExpungeSpSlotSource,
}

/// How we learned which cubby a request's sled is in.
///
/// Only the most recent source is kept. For example, if a sled is found in a
/// different cubby after it was found in inventory, the source becomes
/// `Relocated`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeSpSlotSource {
    /// The sled's cubby was found at expunge request creation.
    AtCreation(SledExpungeCreationSpSlotSource),
    /// At creation, the sled wasn't found anywhere. The powering-off step
    /// found it later.
    FoundAfterAbsent,
    /// The powering-off step found the sled in a different cubby from the one
    /// recorded before.
    Relocated,
}

/// How a sled's cubby was found at expunge request creation.
///
/// Part of [`SledExpungeSpSlotSource::AtCreation`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeCreationSpSlotSource {
    /// The sled was in the latest inventory collection.
    Inventory,
    /// The sled wasn't in the latest inventory collection, but a scan of the
    /// powered sled cubbies found it.
    LiveScan,
}

/// How the powering-off step settled.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungePowerOff {
    /// The powering-off step operated on the value in `cubby`, with the result
    /// being `outcome`.
    Cubby {
        cubby: SledExpungeRecordedCubby,
        outcome: SledExpungeCubbyPowerOffOutcome,
    },
    /// The sled was never found, so no cubby was recorded.
    ///
    /// At creation, the sled wasn't in inventory or in any powered sled cubby.
    /// It was looked for again once the rack membership change that removes
    /// it began committing, and it still wasn't found.
    AbsentAtCreation,
}

impl SledExpungePowerOff {
    pub fn cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::Cubby { cubby, outcome: _ } => Some(*cubby),
            Self::AbsentAtCreation => None,
        }
    }
}

/// What the powering-off step found in a request's recorded cubby.
///
/// Only cubbies powered on by Ignition can be checked. So when an outcome says
/// the sled wasn't found in any powered sled cubby, it may still be unpowered
/// in one.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeCubbyPowerOffOutcome {
    /// The sled was found powered on in the cubby, and the cubby's Ignition
    /// power was cut.
    PoweredOff,
    /// The sled was found in the cubby already powered off, in A2, so nothing
    /// was done. (Notably, this sled was _not_ Ignition powered off because in
    /// that case the SP would be unresponsive).
    AlreadyOff,
    /// Another sled was in the cubby, and this sled wasn't found in any
    /// powered sled cubby, so nothing was done.
    OtherBoardPresent,
    /// The sled wasn't found in the cubby or in any powered sled cubby. The
    /// cubby's service processor couldn't be reached or identified.
    NotPresent,
}

/// For a request that hit an invariant violation, how far the power-off step
/// got.
///
/// An invariant violation can be found before the power-off step settles. For
/// example, the trust quorum configuration that removes the sled can be
/// missing while the request is still `waiting_for_trust_quorum`. That
/// request does not have an outcome, but it still has whatever cubby was
/// recorded for it by then (possibly none). The `Pending` variant contains
/// information about the cubby.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungePowerOffProgress {
    /// The power-off state was pending.
    Pending { cubby: Option<SledExpungeRecordedCubby> },
    /// Expungement got past the power-off step.
    Settled(SledExpungePowerOff),
}

impl SledExpungePowerOffProgress {
    pub fn cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::Pending { cubby } => *cubby,
            Self::Settled(power_off) => power_off.cubby(),
        }
    }
}
